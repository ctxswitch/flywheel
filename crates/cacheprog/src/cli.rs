use clap::Parser;
use std::path::PathBuf;

#[derive(Clone, Debug, Parser)]
#[command(
    name = "cacheprog",
    version,
    about = "Go GOCACHEPROG helper for Flywheel"
)]
pub struct Cli {
    /// Enable cacheprog debug events.
    #[arg(long)]
    pub debug: bool,
    #[command(flatten)]
    pub options: Options,
}

#[derive(Clone, Debug, clap::Args)]
pub struct Options {
    #[arg(long, env = "FLYWHEEL_CACHEPROG_URL")]
    pub url: String,
    #[arg(long, env = "FLYWHEEL_CACHEPROG_DIR")]
    pub cache_dir: Option<PathBuf>,
    /// Use a fresh local cache for this process and attempt to delete it on exit.
    #[arg(long, env = "FLYWHEEL_CACHEPROG_EPHEMERAL_CACHE")]
    pub ephemeral_cache: bool,
    /// Label naming the prefetch manifest shared by consecutive builds; defaults to
    /// the Go module path plus GOOS/GOARCH, then the working directory.
    #[arg(long, env = "FLYWHEEL_SESSION")]
    pub session: Option<String>,
    /// Days a cached object may go untouched before close-time pruning removes it;
    /// 0 disables object pruning for deployments whose volume lifecycle already
    /// bounds growth. Defaults to the manifest retention window.
    #[arg(
        long,
        env = "FLYWHEEL_CACHEPROG_PRUNE_DAYS",
        default_value_t = crate::manifest::MANIFEST_MAX_AGE_SECONDS / (24 * 60 * 60)
    )]
    pub prune_days: u64,
    /// Bound on concurrent prefetch downloads; 0 disables the downloads while
    /// keeping the single manifest fetch that answers known actions locally.
    #[arg(
        long,
        env = "FLYWHEEL_CACHEPROG_PREFETCH_CONCURRENCY",
        default_value_t = 8
    )]
    pub prefetch_concurrency: usize,
}
