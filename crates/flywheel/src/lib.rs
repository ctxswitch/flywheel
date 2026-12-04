pub mod agent;
pub mod artifact;
pub mod cache;
pub mod cli;
pub mod clock;
pub mod config;
pub mod proxy;
pub mod reference;
#[cfg(test)]
mod reference_test;
mod storage;
pub mod telemetry;
pub mod transport;

use cache::{
    CacheDependencies, CacheService, FreeSpace, SpaceLedger, SpacePolicy, StatvfsFreeSpace,
};
use clock::{Clock, SystemClock};
use config::Config;
use proxy::ProxyService;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use storage::{local::ArtifactFiles, metadata::RocksMetadata};
use telemetry::Metrics;
use tokio_util::sync::CancellationToken;
use transport::http::{AppState, router};

pub struct Flywheel {
    state: Arc<AppState>,
}

impl Flywheel {
    pub async fn open(config: Config) -> anyhow::Result<Self> {
        let space = default_free_space(&config);
        Self::open_internal(config, Arc::new(SystemClock), space).await
    }

    /// Opens Flywheel with an injected free-space source so tests can force the
    /// Normal/Reclaiming controller without a real filesystem.
    pub async fn open_with_space(
        config: Config,
        clock: Arc<dyn Clock>,
        free_space: Arc<dyn FreeSpace>,
    ) -> anyhow::Result<Self> {
        Self::open_internal(config, clock, free_space).await
    }

    async fn open_internal(
        config: Config,
        clock: Arc<dyn Clock>,
        free_space: Arc<dyn FreeSpace>,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        tokio::fs::create_dir_all(&config.data_dir).await?;
        let metadata = RocksMetadata::open(config.data_dir.join("metadata")).await?;
        let files = ArtifactFiles::open(
            config.data_dir.join("artifacts"),
            config.reservation_extent_bytes,
        )
        .await?;
        let metrics = Arc::new(Metrics::new(config.foreground_concurrency)?);
        let space = Arc::new(SpaceLedger::new(
            free_space,
            SpacePolicy {
                low_watermark: config.low_watermark_bytes,
                high_watermark: config.high_watermark_bytes,
                emergency_headroom: config.emergency_headroom_bytes,
            },
        ));
        let cache = Arc::new(CacheService::new(CacheDependencies {
            metadata,
            files,
            max_upload_bytes: config.max_upload_bytes,
            expiry_seconds: config.expiry_seconds,
            space,
            clock: Arc::clone(&clock),
            metrics: Arc::clone(&metrics),
            bloom_bits: config.bloom_bits,
            reclaim_candidate_limit: config.reclaim_candidate_limit,
            reclaim_byte_limit: config.reclaim_byte_limit,
            orphan_scan_limit: config.orphan_scan_limit,
        }));
        cache.reconcile().await?;
        let proxy = Arc::new(ProxyService::new(
            Arc::clone(&cache),
            Arc::clone(&clock),
            &config,
        )?);
        let foreground = Arc::new(tokio::sync::Semaphore::new(config.foreground_concurrency));
        Ok(Self {
            state: Arc::new(AppState {
                cache,
                proxy,
                metrics,
                foreground,
            }),
        })
    }

    pub fn router(&self) -> axum::Router {
        router(Arc::clone(&self.state))
    }

    /// Runs one bounded reclamation pass without rotating recency filters.
    pub async fn run_maintenance_pass(&self) -> Result<usize, cache::CacheError> {
        self.state.cache.run_maintenance_once().await
    }

    /// Rotates the approximate-recency filters once per scheduled maintenance interval.
    pub fn rotate_recency(&self) {
        self.state.cache.rotate_recency();
    }

    /// Runs one bounded maintenance pass and rotates recency once — a single
    /// scheduled maintenance tick.
    pub async fn run_maintenance_once(&self) -> Result<usize, cache::CacheError> {
        let reclaimed = self.run_maintenance_pass().await?;
        self.rotate_recency();
        Ok(reclaimed)
    }

    /// Runs one maintenance pass, then — while the controller stays in Reclaiming —
    /// keeps running bounded passes back-to-back with a cooperative yield between them
    /// until the high watermark is restored, so a backlog is not left in bypass for a
    /// full interval. Recency rotates once at the end of the tick rather than per
    /// pass so a multi-pass burst does not wipe warm heat from the previous window.
    pub async fn run_maintenance_burst(&self, cancellation: &CancellationToken) {
        loop {
            let reclaimed = match self.run_maintenance_pass().await {
                Ok(reclaimed) => reclaimed,
                Err(error) => {
                    tracing::warn!(%error, "maintenance pass failed");
                    return;
                }
            };
            if reclaimed > 0 {
                tracing::info!(reclaimed, "maintenance pass complete");
            }
            if !self.is_reclaiming() || cancellation.is_cancelled() {
                break;
            }
            if reclaimed == 0 {
                // Still under pressure but nothing was evictable this pass; wait a short
                // interval rather than spinning against an unchanging catalog.
                tokio::select! {
                    () = cancellation.cancelled() => return,
                    () = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            } else {
                tokio::task::yield_now().await;
            }
        }
        self.rotate_recency();
    }

    /// Whether the space controller is reclaiming.
    pub fn is_reclaiming(&self) -> bool {
        self.state.cache.is_reclaiming()
    }
}

/// Entry point for the `flywheel serve` subcommand.
pub async fn serve(arguments: cli::ServeArgs) -> anyhow::Result<()> {
    let startup = Instant::now();
    let listen = arguments.listen;
    let data_dir = arguments.data_dir.clone();
    let foreground_concurrency = arguments.foreground_concurrency;
    let flywheel = Arc::new(Flywheel::open(arguments.config()).await?);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let cancellation = CancellationToken::new();

    let maintenance = tokio::spawn(maintenance_worker(
        Arc::clone(&flywheel),
        cancellation.clone(),
    ));
    tracing::info!(
        component = "server",
        version = env!("CARGO_PKG_VERSION"),
        %listen,
        data_dir = %data_dir.display(),
        foreground_concurrency,
        startup_ms = startup.elapsed().as_millis() as u64,
        "Flywheel is ready"
    );
    axum::serve(listener, flywheel.router())
        .with_graceful_shutdown(transport::shutdown_signal("server", cancellation.clone()))
        .await?;
    cancellation.cancel();
    let _ = maintenance.await;
    tracing::info!(component = "server", "shutdown complete");
    Ok(())
}

async fn maintenance_worker(flywheel: Arc<Flywheel>, cancellation: CancellationToken) {
    loop {
        tokio::select! {
            () = cancellation.cancelled() => break,
            () = tokio::time::sleep(Duration::from_secs(30)) => {
                flywheel.run_maintenance_burst(&cancellation).await;
            }
        }
    }
}

fn default_free_space(config: &Config) -> Arc<dyn FreeSpace> {
    Arc::new(StatvfsFreeSpace::new(config.data_dir.clone()))
}
