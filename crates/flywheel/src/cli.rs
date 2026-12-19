use crate::{
    config::{
        Config, DEFAULT_BLOOM_BITS, DEFAULT_CARGO_CRATE_UPSTREAM, DEFAULT_CARGO_INDEX_UPSTREAM,
        DEFAULT_EMERGENCY_HEADROOM_BYTES, DEFAULT_EXPIRY_SECONDS, DEFAULT_FOREGROUND_CONCURRENCY,
        DEFAULT_GO_UPSTREAM, DEFAULT_HIGH_WATERMARK_BYTES, DEFAULT_LOW_WATERMARK_BYTES,
        DEFAULT_MAX_METADATA_BYTES, DEFAULT_MAX_UPLOAD_BYTES, DEFAULT_NPM_UPSTREAM,
        DEFAULT_ORPHAN_SCAN_LIMIT, DEFAULT_PROXY_CONCURRENCY, DEFAULT_PROXY_REVALIDATION_SECONDS,
        DEFAULT_PYTHON_UPSTREAM, DEFAULT_RECLAIM_BYTE_LIMIT, DEFAULT_RECLAIM_CANDIDATE_LIMIT,
        DEFAULT_RESERVATION_EXTENT_BYTES, DEFAULT_UPSTREAM_CONNECT_TIMEOUT_SECONDS,
        DEFAULT_UPSTREAM_READ_TIMEOUT_SECONDS,
    },
    router::RouterOptions,
};
use clap::{Args, Parser, Subcommand};
use std::{net::SocketAddr, path::PathBuf, time::Duration};

#[derive(Debug, Parser)]
#[command(
    name = "flywheel",
    version,
    about = "Durable local-first build and package cache"
)]
pub struct Cli {
    /// Enable Flywheel debug events and per-request completion logs.
    #[arg(long, global = true)]
    pub debug: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    Serve(Box<ServeArgs>),
    Router(RouterArgs),
}

#[derive(Clone, Debug, Args)]
pub struct ServeArgs {
    #[arg(long, env = "FLYWHEEL_LISTEN", default_value = "127.0.0.1:8080")]
    pub listen: SocketAddr,
    #[arg(long, env = "FLYWHEEL_DATA_DIR", default_value = "./flywheel-data")]
    pub data_dir: PathBuf,
    #[arg(long, env = "FLYWHEEL_MAX_UPLOAD_BYTES", default_value_t = DEFAULT_MAX_UPLOAD_BYTES)]
    pub max_upload_bytes: u64,
    #[arg(long, env = "FLYWHEEL_EXPIRY_SECONDS", default_value_t = DEFAULT_EXPIRY_SECONDS)]
    pub expiry_seconds: u64,
    #[arg(long, env = "FLYWHEEL_FOREGROUND_CONCURRENCY", default_value_t = DEFAULT_FOREGROUND_CONCURRENCY)]
    pub foreground_concurrency: usize,
    #[arg(long, env = "FLYWHEEL_RESERVATION_EXTENT_BYTES", default_value_t = DEFAULT_RESERVATION_EXTENT_BYTES)]
    pub reservation_extent_bytes: u64,
    #[arg(long, env = "FLYWHEEL_LOW_WATERMARK_BYTES", default_value_t = DEFAULT_LOW_WATERMARK_BYTES)]
    pub low_watermark_bytes: u64,
    #[arg(long, env = "FLYWHEEL_HIGH_WATERMARK_BYTES", default_value_t = DEFAULT_HIGH_WATERMARK_BYTES)]
    pub high_watermark_bytes: u64,
    #[arg(long, env = "FLYWHEEL_EMERGENCY_HEADROOM_BYTES", default_value_t = DEFAULT_EMERGENCY_HEADROOM_BYTES)]
    pub emergency_headroom_bytes: u64,
    #[arg(long, env = "FLYWHEEL_BLOOM_BITS", default_value_t = DEFAULT_BLOOM_BITS)]
    pub bloom_bits: usize,
    #[arg(long, env = "FLYWHEEL_RECLAIM_CANDIDATE_LIMIT", default_value_t = DEFAULT_RECLAIM_CANDIDATE_LIMIT)]
    pub reclaim_candidate_limit: usize,
    #[arg(long, env = "FLYWHEEL_RECLAIM_BYTE_LIMIT", default_value_t = DEFAULT_RECLAIM_BYTE_LIMIT)]
    pub reclaim_byte_limit: u64,
    #[arg(long, env = "FLYWHEEL_ORPHAN_SCAN_LIMIT", default_value_t = DEFAULT_ORPHAN_SCAN_LIMIT)]
    pub orphan_scan_limit: usize,
    #[arg(long, env = "FLYWHEEL_GO_UPSTREAM", default_value = DEFAULT_GO_UPSTREAM)]
    pub go_upstream: String,
    #[arg(
        long,
        env = "FLYWHEEL_PYTHON_UPSTREAM",
        default_value = DEFAULT_PYTHON_UPSTREAM
    )]
    pub python_upstream: String,
    #[arg(long, env = "FLYWHEEL_NPM_UPSTREAM", default_value = DEFAULT_NPM_UPSTREAM)]
    pub npm_upstream: String,
    #[arg(
        long,
        env = "FLYWHEEL_CARGO_INDEX_UPSTREAM",
        default_value = DEFAULT_CARGO_INDEX_UPSTREAM
    )]
    pub cargo_index_upstream: String,
    #[arg(
        long,
        env = "FLYWHEEL_CARGO_CRATE_UPSTREAM",
        default_value = DEFAULT_CARGO_CRATE_UPSTREAM
    )]
    pub cargo_crate_upstream: String,
    #[arg(
        long,
        env = "FLYWHEEL_PROXY_REVALIDATION_SECONDS",
        default_value_t = DEFAULT_PROXY_REVALIDATION_SECONDS
    )]
    pub proxy_revalidation_seconds: u64,
    #[arg(long, env = "FLYWHEEL_PROXY_CONCURRENCY", default_value_t = DEFAULT_PROXY_CONCURRENCY)]
    pub proxy_concurrency: usize,
    #[arg(
        long,
        env = "FLYWHEEL_UPSTREAM_CONNECT_TIMEOUT_SECONDS",
        default_value_t = DEFAULT_UPSTREAM_CONNECT_TIMEOUT_SECONDS
    )]
    pub upstream_connect_timeout_seconds: u64,
    #[arg(
        long,
        env = "FLYWHEEL_UPSTREAM_READ_TIMEOUT_SECONDS",
        default_value_t = DEFAULT_UPSTREAM_READ_TIMEOUT_SECONDS
    )]
    pub upstream_read_timeout_seconds: u64,
    #[arg(
        long,
        env = "FLYWHEEL_MAX_METADATA_BYTES",
        default_value_t = DEFAULT_MAX_METADATA_BYTES
    )]
    pub max_metadata_bytes: u64,
    /// Optional external base URL (e.g. `https://cache.example.com`) used when
    /// emitting absolute download URLs in Cargo `config.json` and npm metadata.
    #[arg(long, env = "FLYWHEEL_PUBLIC_URL")]
    pub public_url: Option<String>,
    /// Extra origin (scheme://host[:port]) every package protocol may fetch from;
    /// repeatable, or comma-separated via the environment variable.
    #[arg(
        long = "proxy-allowed-origin",
        env = "FLYWHEEL_PROXY_ALLOWED_ORIGINS",
        value_delimiter = ','
    )]
    pub proxy_allowed_origins: Vec<String>,
}

impl ServeArgs {
    /// Names every `Config` field rather than overwriting `Config::new`'s defaults, so
    /// a field added to `Config` is a compile error here instead of a silent default.
    pub fn config(self) -> Config {
        Config {
            data_dir: self.data_dir,
            max_upload_bytes: self.max_upload_bytes,
            expiry_seconds: self.expiry_seconds,
            go_upstream: self.go_upstream,
            python_upstream: self.python_upstream,
            npm_upstream: self.npm_upstream,
            cargo_index_upstream: self.cargo_index_upstream,
            cargo_crate_upstream: self.cargo_crate_upstream,
            proxy_revalidation_seconds: self.proxy_revalidation_seconds,
            proxy_concurrency: self.proxy_concurrency,
            upstream_connect_timeout_seconds: self.upstream_connect_timeout_seconds,
            upstream_read_timeout_seconds: self.upstream_read_timeout_seconds,
            max_metadata_bytes: self.max_metadata_bytes,
            public_url: self.public_url,
            proxy_allowed_origins: self.proxy_allowed_origins,
            foreground_concurrency: self.foreground_concurrency,
            reservation_extent_bytes: self.reservation_extent_bytes,
            low_watermark_bytes: self.low_watermark_bytes,
            high_watermark_bytes: self.high_watermark_bytes,
            emergency_headroom_bytes: self.emergency_headroom_bytes,
            bloom_bits: self.bloom_bits,
            reclaim_candidate_limit: self.reclaim_candidate_limit,
            reclaim_byte_limit: self.reclaim_byte_limit,
            orphan_scan_limit: self.orphan_scan_limit,
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct RouterArgs {
    #[arg(long, env = "FLYWHEEL_ROUTER_LISTEN", default_value = "127.0.0.1:9080")]
    pub listen: SocketAddr,
    /// SRV name publishing one record per ready shard, e.g.
    /// `_flywheel._tcp.flywheel-shards.cache.svc.cluster.local`.
    #[arg(long, env = "FLYWHEEL_ROUTER_SRV")]
    pub srv: String,
    /// Upper bound in seconds on the DNS refresh interval regardless of answer TTL.
    #[arg(long, env = "FLYWHEEL_ROUTER_REFRESH_MAX", default_value_t = 30)]
    pub refresh_max: u64,
    /// Consecutive transport failures that eject a backend from the continuum.
    #[arg(long, env = "FLYWHEEL_ROUTER_FAILURE_LIMIT", default_value_t = 1)]
    pub failure_limit: u32,
    /// Seconds an ejected backend stays out of the continuum before retry.
    #[arg(long, env = "FLYWHEEL_ROUTER_RETRY_TIMEOUT", default_value_t = 30)]
    pub retry_timeout: u64,
    /// Seconds to establish a backend connection before the attempt fails.
    #[arg(long, env = "FLYWHEEL_ROUTER_CONNECT_TIMEOUT", default_value_t = 5)]
    pub connect_timeout: u64,
    /// Seconds a response may stall (no bytes read) before the forward fails.
    /// This bounds inactivity, not total transfer time: large bodies stream for
    /// as long as they keep making progress.
    #[arg(long, env = "FLYWHEEL_ROUTER_IDLE_READ_TIMEOUT", default_value_t = 60)]
    pub idle_read_timeout: u64,
}

impl RouterArgs {
    /// Names every `RouterOptions` field explicitly so additions fail to compile here
    /// instead of silently inheriting a default.
    pub fn options(self) -> RouterOptions {
        RouterOptions {
            srv: self.srv,
            refresh_max: Duration::from_secs(self.refresh_max),
            failure_limit: self.failure_limit,
            retry_timeout: Duration::from_secs(self.retry_timeout),
            connect_timeout: Duration::from_secs(self.connect_timeout),
            idle_read_timeout: Duration::from_secs(self.idle_read_timeout),
        }
    }
}
