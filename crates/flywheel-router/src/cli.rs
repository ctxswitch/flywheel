use crate::RouterOptions;
use clap::{Args, Parser};
use std::{net::SocketAddr, time::Duration};

#[derive(Debug, Parser)]
#[command(
    name = "flywheel-router",
    version,
    about = "Stateless consistent-hashing router for Flywheel cache shards"
)]
pub struct Cli {
    /// Enable debug events and per-request completion logs.
    #[arg(long)]
    pub debug: bool,
    #[command(flatten)]
    pub args: RouterArgs,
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
