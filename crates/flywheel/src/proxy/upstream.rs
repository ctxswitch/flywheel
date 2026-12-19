//! Upstream HTTP client, origin allowlisting, and redirect validation for package proxies.

use super::{Protocol, ProxyError};
use crate::{config::Config, storage::metadata::ReferenceRecord};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http::{StatusCode, header};
use sha2::{Digest as _, Sha256};
use std::{collections::HashSet, time::Duration};
use url::{Origin, Url};

/// Redirect follows permitted per fetch, matching the limit the reqwest policy
/// enforced before hops were validated manually.
const REDIRECT_HOP_LIMIT: usize = 5;

/// Public download origins that trusted indexes point at even when the index
/// itself lives elsewhere. PyPI's simple index links files.pythonhosted.org.
const PYTHON_DOWNLOAD_ORIGINS: &[&str] = &["https://files.pythonhosted.org"];

pub(super) struct UpstreamClient {
    client: reqwest::Client,
    upstreams: ProtocolUpstreams,
}

/// Base URL and allowed-origin policy for one package protocol.
struct ProtocolUpstream {
    base: Url,
    policy: OriginPolicy,
}

impl ProtocolUpstream {
    fn new(base: &str, shared: &[Origin], defaults: &[&str]) -> anyhow::Result<Self> {
        let base = Url::parse(base)?;
        let policy = OriginPolicy::new(&base, shared, defaults)?;
        Ok(Self { base, policy })
    }
}

/// Per-protocol upstream configuration: base URL plus the origins that protocol may
/// fetch from (its own configured origin, protocol-specific public download origins,
/// and operator-supplied `proxy_allowed_origins`). Origins derived from configuration
/// are trusted even when they resolve to private addresses (internal mirrors are a
/// supported deployment); every other origin is denied.
struct ProtocolUpstreams {
    go: ProtocolUpstream,
    python: ProtocolUpstream,
    npm: ProtocolUpstream,
    cargo_index: ProtocolUpstream,
    cargo_crate: ProtocolUpstream,
}

struct OriginPolicy {
    origins: HashSet<Origin>,
    /// Deterministic fingerprint of `origins`, mixed into rewritten metadata cache keys
    /// so adding or removing `--proxy-allowed-origin` never serves stale rewrites.
    fingerprint: [u8; 32],
}

impl OriginPolicy {
    fn new(base: &Url, shared: &[Origin], defaults: &[&str]) -> anyhow::Result<Self> {
        let mut origins = HashSet::new();
        origins.insert(base.origin());
        origins.extend(shared.iter().cloned());
        for entry in defaults {
            origins.insert(Url::parse(entry)?.origin());
        }
        let mut serialized: Vec<String> = origins.iter().map(Origin::ascii_serialization).collect();
        serialized.sort();
        let mut hasher = Sha256::new();
        for origin in &serialized {
            hasher.update((origin.len() as u64).to_be_bytes());
            hasher.update(origin.as_bytes());
        }
        Ok(Self {
            origins,
            fingerprint: hasher.finalize().into(),
        })
    }
}

impl ProtocolUpstreams {
    fn for_protocol(&self, protocol: Protocol) -> &ProtocolUpstream {
        match protocol {
            Protocol::Go => &self.go,
            Protocol::Python => &self.python,
            Protocol::Npm => &self.npm,
            Protocol::CargoIndex => &self.cargo_index,
            Protocol::CargoCrate => &self.cargo_crate,
        }
    }
}

impl UpstreamClient {
    pub(super) fn new(config: &Config) -> anyhow::Result<Self> {
        // Redirects are never followed by the client itself: every hop must pass the
        // same origin validation as the initial URL, so `send_validated` follows them
        // manually. Connect and read timeouts bound stalls rather than total transfer
        // time so large packages can stream for as long as they make progress.
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(config.upstream_connect_timeout_seconds))
            .read_timeout(Duration::from_secs(config.upstream_read_timeout_seconds))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("flywheel/", env!("CARGO_PKG_VERSION")))
            .build()?;
        let shared = config
            .proxy_allowed_origins
            .iter()
            .map(|entry| Ok(Url::parse(entry)?.origin()))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let upstreams = ProtocolUpstreams {
            go: ProtocolUpstream::new(&config.go_upstream, &shared, &[])?,
            python: ProtocolUpstream::new(
                &config.python_upstream,
                &shared,
                PYTHON_DOWNLOAD_ORIGINS,
            )?,
            npm: ProtocolUpstream::new(&config.npm_upstream, &shared, &[])?,
            cargo_index: ProtocolUpstream::new(&config.cargo_index_upstream, &shared, &[])?,
            cargo_crate: ProtocolUpstream::new(&config.cargo_crate_upstream, &shared, &[])?,
        };
        Ok(Self { client, upstreams })
    }

    pub(super) fn allowed_origins(&self, protocol: Protocol) -> &HashSet<Origin> {
        &self.upstreams.for_protocol(protocol).policy.origins
    }

    pub(super) fn policy_fingerprint(&self, protocol: Protocol) -> &[u8; 32] {
        &self.upstreams.for_protocol(protocol).policy.fingerprint
    }

    /// Refuses any URL that uses a non-http(s) scheme, embeds credentials, or
    /// targets an origin outside the protocol's allowlist.
    fn check_target(&self, protocol: Protocol, url: &Url) -> Result<(), ProxyError> {
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(ProxyError::InvalidEncodedUrl);
        }
        if self.allowed_origins(protocol).contains(&url.origin()) {
            Ok(())
        } else {
            Err(ProxyError::DisallowedOrigin)
        }
    }

    pub(super) fn resolve(&self, protocol: Protocol, path: &str) -> Result<Url, ProxyError> {
        let base = &self.upstreams.for_protocol(protocol).base;
        // `join` replaces the base entirely when the path is itself an absolute URL
        // and normalizes `..` segments, so enforce both target validation and base
        // path-prefix containment on shared-origin registries.
        let url = base.join(path).map_err(ProxyError::Url)?;
        self.check_target(protocol, &url)?;
        if !within_base_path(base, &url) {
            return Err(ProxyError::DisallowedOrigin);
        }
        Ok(url)
    }

    /// Decodes a base64url-encoded upstream URL, optionally appending `suffix` to its
    /// path — how PyPI's `.metadata` and `.asc` sidecars are addressed — and validates
    /// its scheme, lack of embedded credentials, and origin allowlist.
    pub(super) fn decode_url(
        &self,
        protocol: Protocol,
        encoded: &str,
        suffix: &str,
    ) -> Result<Url, ProxyError> {
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| ProxyError::InvalidEncodedUrl)?;
        let value = std::str::from_utf8(&bytes).map_err(|_| ProxyError::InvalidEncodedUrl)?;
        let mut url = Url::parse(value).map_err(ProxyError::Url)?;
        if !suffix.is_empty() {
            let path = format!("{}{suffix}", url.path());
            url.set_path(&path);
        }
        self.check_target(protocol, &url)?;
        Ok(url)
    }

    /// Sends the request, following at most [`REDIRECT_HOP_LIMIT`] redirects manually
    /// so every hop passes [`Self::check_target`]. Each hop gets its own 3-attempt
    /// retry budget with jittered backoff for 5xx / connect / timeout failures, and
    /// carries the conditional validators so a revalidation can complete at any hop.
    pub(super) async fn send_validated(
        &self,
        protocol: Protocol,
        url: Url,
        current: Option<&ReferenceRecord>,
        accept: Option<&'static str>,
    ) -> Result<reqwest::Response, ProxyError> {
        let mut target = url;
        // One initial request plus up to REDIRECT_HOP_LIMIT follows.
        for _ in 0..=REDIRECT_HOP_LIMIT {
            let mut response = None;
            for attempt in 0..3 {
                if attempt > 0 {
                    tokio::time::sleep(retry_backoff(attempt)).await;
                }
                let mut request = self.client.get(target.clone());
                if let Some(accept) = accept {
                    request = request.header(header::ACCEPT, accept);
                }
                if let Some(record) = current {
                    if let Some(etag) = &record.etag {
                        request = request.header(header::IF_NONE_MATCH, etag);
                    }
                    if let Some(last_modified) = &record.last_modified {
                        request = request.header(header::IF_MODIFIED_SINCE, last_modified);
                    }
                }
                match request.send().await {
                    Ok(candidate) if candidate.status().is_server_error() && attempt < 2 => {
                        continue;
                    }
                    Ok(candidate) => {
                        response = Some(candidate);
                        break;
                    }
                    Err(error) if attempt < 2 && (error.is_connect() || error.is_timeout()) => {
                        continue;
                    }
                    Err(error) => return Err(ProxyError::Http(error)),
                }
            }
            let response = response.ok_or_else(|| {
                ProxyError::Unavailable("upstream retry budget exhausted".to_owned())
            })?;
            if !is_redirect(response.status()) {
                return Ok(response);
            }
            let location = response
                .headers()
                .get(header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| {
                    ProxyError::Unavailable("redirect without a Location header".to_owned())
                })?;
            let next = target.join(location).map_err(ProxyError::Url)?;
            self.check_target(protocol, &next)?;
            target = next;
        }
        Err(ProxyError::Unavailable(
            "upstream redirect limit exceeded".to_owned(),
        ))
    }
}

/// Ensures a resolved path cannot escape a non-root configured upstream prefix
/// (e.g., `/simple/` or `/repository/pypi/`) via `..` segments or absolute paths.
fn within_base_path(base: &Url, resolved: &Url) -> bool {
    if resolved.origin() != base.origin() {
        return false;
    }
    let base_trimmed = base.path().trim_end_matches('/');
    if base_trimmed.is_empty() {
        return true;
    }
    let path = resolved.path();
    path == base_trimmed
        || path
            .strip_prefix(base_trimmed)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn retry_backoff(attempt: usize) -> Duration {
    let base_ms = 50_u64.saturating_mul(1_u64 << attempt.min(4));
    let jitter = rand::Rng::random_range(&mut rand::rng(), 0.75..1.25);
    Duration::from_millis(base_ms).mul_f64(jitter)
}

/// The 3xx statuses that carry a `Location` to follow. Deliberately not
/// `StatusCode::is_redirection()`, which also matches 304 NOT_MODIFIED — a
/// revalidation hit the caller must see.
fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}
