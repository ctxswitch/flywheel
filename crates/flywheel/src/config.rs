use crate::cache::{CachePolicy, SpacePolicy};
use std::path::{Path, PathBuf};

/// Single source of truth for replica configuration defaults, shared by both
/// `Config::new` (embedders and tests) and `ServeArgs` (`cli.rs`).
pub(crate) const DEFAULT_MAX_UPLOAD_BYTES: u64 = 10 * 1024 * 1024 * 1024;
pub(crate) const DEFAULT_EXPIRY_SECONDS: u64 = 7 * 24 * 60 * 60;
pub(crate) const DEFAULT_FOREGROUND_CONCURRENCY: usize = 256;
pub(crate) const DEFAULT_RESERVATION_EXTENT_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const DEFAULT_LOW_WATERMARK_BYTES: u64 = 2 * 1024 * 1024 * 1024;
pub(crate) const DEFAULT_HIGH_WATERMARK_BYTES: u64 = 8 * 1024 * 1024 * 1024;
pub(crate) const DEFAULT_EMERGENCY_HEADROOM_BYTES: u64 = 1024 * 1024 * 1024;
pub(crate) const DEFAULT_BLOOM_BITS: usize = 1 << 20;
pub(crate) const DEFAULT_RECLAIM_CANDIDATE_LIMIT: usize = 256;
pub(crate) const DEFAULT_RECLAIM_BYTE_LIMIT: u64 = 8 * 1024 * 1024 * 1024;
pub(crate) const DEFAULT_ORPHAN_SCAN_LIMIT: usize = 4096;
pub(crate) const DEFAULT_GO_UPSTREAM: &str = "https://proxy.golang.org/";
pub(crate) const DEFAULT_PYTHON_UPSTREAM: &str = "https://pypi.org/simple/";
pub(crate) const DEFAULT_NPM_UPSTREAM: &str = "https://registry.npmjs.org/";
pub(crate) const DEFAULT_CARGO_INDEX_UPSTREAM: &str = "https://index.crates.io/";
pub(crate) const DEFAULT_CARGO_CRATE_UPSTREAM: &str = "https://static.crates.io/crates/";
pub(crate) const DEFAULT_PROXY_REVALIDATION_SECONDS: u64 = 300;
pub(crate) const DEFAULT_PROXY_CONCURRENCY: usize = 64;
pub(crate) const DEFAULT_UPSTREAM_CONNECT_TIMEOUT_SECONDS: u64 = 10;
pub(crate) const DEFAULT_UPSTREAM_READ_TIMEOUT_SECONDS: u64 = 30;
pub(crate) const DEFAULT_MAX_METADATA_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: PathBuf,
    pub max_upload_bytes: u64,
    pub expiry_seconds: u64,
    pub go_upstream: String,
    pub python_upstream: String,
    pub npm_upstream: String,
    pub cargo_index_upstream: String,
    pub cargo_crate_upstream: String,
    pub proxy_revalidation_seconds: u64,
    pub proxy_concurrency: usize,
    pub upstream_connect_timeout_seconds: u64,
    pub upstream_read_timeout_seconds: u64,
    pub max_metadata_bytes: u64,
    /// Optional external base URL (e.g. `https://cache.example.com`) used when
    /// emitting absolute download URLs in Cargo `config.json` and npm metadata.
    /// When unset, derived from the incoming request's `Host` and `X-Forwarded-Proto`.
    pub public_url: Option<String>,
    /// Extra origins (scheme://host[:port]) every package protocol may fetch from,
    /// beyond each protocol's configured upstream origin and its known public
    /// download origins.
    pub proxy_allowed_origins: Vec<String>,
    pub foreground_concurrency: usize,
    pub reservation_extent_bytes: u64,
    pub low_watermark_bytes: u64,
    pub high_watermark_bytes: u64,
    pub emergency_headroom_bytes: u64,
    pub bloom_bits: usize,
    pub reclaim_candidate_limit: usize,
    pub reclaim_byte_limit: u64,
    pub orphan_scan_limit: usize,
}

impl Config {
    pub fn new(data_dir: impl AsRef<Path>) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
            max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
            expiry_seconds: DEFAULT_EXPIRY_SECONDS,
            go_upstream: DEFAULT_GO_UPSTREAM.to_owned(),
            python_upstream: DEFAULT_PYTHON_UPSTREAM.to_owned(),
            npm_upstream: DEFAULT_NPM_UPSTREAM.to_owned(),
            cargo_index_upstream: DEFAULT_CARGO_INDEX_UPSTREAM.to_owned(),
            cargo_crate_upstream: DEFAULT_CARGO_CRATE_UPSTREAM.to_owned(),
            proxy_revalidation_seconds: DEFAULT_PROXY_REVALIDATION_SECONDS,
            proxy_concurrency: DEFAULT_PROXY_CONCURRENCY,
            upstream_connect_timeout_seconds: DEFAULT_UPSTREAM_CONNECT_TIMEOUT_SECONDS,
            upstream_read_timeout_seconds: DEFAULT_UPSTREAM_READ_TIMEOUT_SECONDS,
            max_metadata_bytes: DEFAULT_MAX_METADATA_BYTES,
            public_url: None,
            proxy_allowed_origins: Vec::new(),
            foreground_concurrency: DEFAULT_FOREGROUND_CONCURRENCY,
            reservation_extent_bytes: DEFAULT_RESERVATION_EXTENT_BYTES,
            low_watermark_bytes: DEFAULT_LOW_WATERMARK_BYTES,
            high_watermark_bytes: DEFAULT_HIGH_WATERMARK_BYTES,
            emergency_headroom_bytes: DEFAULT_EMERGENCY_HEADROOM_BYTES,
            bloom_bits: DEFAULT_BLOOM_BITS,
            reclaim_candidate_limit: DEFAULT_RECLAIM_CANDIDATE_LIMIT,
            reclaim_byte_limit: DEFAULT_RECLAIM_BYTE_LIMIT,
            orphan_scan_limit: DEFAULT_ORPHAN_SCAN_LIMIT,
        }
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.max_upload_bytes > 0,
            "max upload bytes must be positive"
        );
        anyhow::ensure!(self.expiry_seconds > 0, "expiry seconds must be positive");
        anyhow::ensure!(
            self.proxy_concurrency > 0,
            "proxy concurrency must be positive"
        );
        anyhow::ensure!(
            self.upstream_connect_timeout_seconds > 0,
            "upstream connect timeout must be positive"
        );
        anyhow::ensure!(
            self.upstream_read_timeout_seconds > 0,
            "upstream read timeout must be positive"
        );
        anyhow::ensure!(
            self.max_metadata_bytes > 0,
            "max metadata bytes must be positive"
        );
        if let Some(public_url) = &self.public_url {
            let parsed = url::Url::parse(public_url).map_err(|error| {
                anyhow::anyhow!("public URL {public_url:?} is invalid: {error}")
            })?;
            anyhow::ensure!(
                matches!(parsed.scheme(), "http" | "https")
                    && parsed.has_host()
                    && parsed.username().is_empty()
                    && parsed.password().is_none()
                    && parsed.query().is_none()
                    && parsed.fragment().is_none(),
                "public URL {public_url:?} must be an http(s) URL with a host and no credentials, query, or fragment"
            );
        }
        anyhow::ensure!(
            self.foreground_concurrency > 0,
            "foreground concurrency must be positive"
        );
        anyhow::ensure!(
            self.reservation_extent_bytes > 0,
            "reservation extent must be positive"
        );
        anyhow::ensure!(
            self.high_watermark_bytes >= self.low_watermark_bytes,
            "high watermark must be at least the low watermark"
        );
        anyhow::ensure!(self.bloom_bits > 0, "bloom filter bits must be positive");
        anyhow::ensure!(
            self.reclaim_candidate_limit > 0,
            "reclaim candidate limit must be positive"
        );
        for (name, value) in [
            ("go upstream", &self.go_upstream),
            ("python upstream", &self.python_upstream),
            ("npm upstream", &self.npm_upstream),
            ("cargo index upstream", &self.cargo_index_upstream),
            ("cargo crate upstream", &self.cargo_crate_upstream),
        ] {
            let parsed = url::Url::parse(value)
                .map_err(|error| anyhow::anyhow!("{name} URL is invalid: {error}"))?;
            anyhow::ensure!(
                matches!(parsed.scheme(), "http" | "https") && parsed.has_host(),
                "{name} URL must be an http(s) URL with a host"
            );
        }
        for entry in &self.proxy_allowed_origins {
            let origin = url::Url::parse(entry)
                .map_err(|error| anyhow::anyhow!("allowed origin {entry:?} is invalid: {error}"))?;
            anyhow::ensure!(
                matches!(origin.scheme(), "http" | "https") && origin.has_host(),
                "allowed origin {entry:?} must be an http(s) URL with a host"
            );
        }
        Ok(())
    }

    pub(crate) fn space_policy(&self) -> SpacePolicy {
        SpacePolicy {
            low_watermark: self.low_watermark_bytes,
            high_watermark: self.high_watermark_bytes,
            emergency_headroom: self.emergency_headroom_bytes,
        }
    }

    pub(crate) fn cache_policy(&self) -> CachePolicy {
        CachePolicy {
            max_upload_bytes: self.max_upload_bytes,
            expiry_seconds: self.expiry_seconds,
            bloom_bits: self.bloom_bits,
            reclaim_candidate_limit: self.reclaim_candidate_limit,
            reclaim_byte_limit: self.reclaim_byte_limit,
            orphan_scan_limit: self.orphan_scan_limit,
        }
    }
}
