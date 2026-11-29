//! Upstream HTTP client, origin allowlisting, and redirect validation for package proxies.

use super::{Protocol, ProxyError};
use crate::{config::Config, storage::metadata::ReferenceRecord};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use http::{HeaderMap, HeaderValue, StatusCode, header};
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
    bases: UpstreamBases,
    allowed: AllowedOrigins,
}

struct UpstreamBases {
    go: Url,
    python: Url,
    npm: Url,
    cargo_index: Url,
    cargo_crate: Url,
}

/// The origins each protocol may fetch from: the configured upstream's own origin,
/// any protocol-specific public download origins, and every operator-supplied entry
/// from `proxy_allowed_origins`. Origins derived from configuration are trusted even
/// when they resolve to private addresses (internal mirrors are a supported
/// deployment); every other origin is denied.
struct AllowedOrigins {
    go: OriginPolicy,
    python: OriginPolicy,
    npm: OriginPolicy,
    cargo_index: OriginPolicy,
    cargo_crate: OriginPolicy,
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

impl AllowedOrigins {
    fn for_protocol(&self, protocol: Protocol) -> &OriginPolicy {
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
        // manually.
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.upstream_timeout_seconds))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("flywheel/", env!("CARGO_PKG_VERSION")))
            .build()?;
        let bases = UpstreamBases {
            go: Url::parse(&config.go_upstream)?,
            python: Url::parse(&config.python_upstream)?,
            npm: Url::parse(&config.npm_upstream)?,
            cargo_index: Url::parse(&config.cargo_index_upstream)?,
            cargo_crate: Url::parse(&config.cargo_crate_upstream)?,
        };
        let shared = config
            .proxy_allowed_origins
            .iter()
            .map(|entry| Ok(Url::parse(entry)?.origin()))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let allowed = AllowedOrigins {
            go: OriginPolicy::new(&bases.go, &shared, &[])?,
            python: OriginPolicy::new(&bases.python, &shared, PYTHON_DOWNLOAD_ORIGINS)?,
            npm: OriginPolicy::new(&bases.npm, &shared, &[])?,
            cargo_index: OriginPolicy::new(&bases.cargo_index, &shared, &[])?,
            cargo_crate: OriginPolicy::new(&bases.cargo_crate, &shared, &[])?,
        };
        Ok(Self {
            client,
            bases,
            allowed,
        })
    }

    pub(super) fn allowed_origins(&self, protocol: Protocol) -> &HashSet<Origin> {
        &self.allowed.for_protocol(protocol).origins
    }

    pub(super) fn policy_fingerprint(&self, protocol: Protocol) -> &[u8; 32] {
        &self.allowed.for_protocol(protocol).fingerprint
    }

    /// Refuses any URL whose origin is not allowlisted for the protocol. Non-http(s)
    /// schemes produce opaque origins that can never match an allowlisted tuple, so
    /// they are rejected by the same check.
    fn check_origin(&self, protocol: Protocol, url: &Url) -> Result<(), ProxyError> {
        if self.allowed_origins(protocol).contains(&url.origin()) {
            Ok(())
        } else {
            Err(ProxyError::DisallowedOrigin)
        }
    }

    pub(super) fn resolve(&self, protocol: Protocol, path: &str) -> Result<Url, ProxyError> {
        let base = match protocol {
            Protocol::Go => &self.bases.go,
            Protocol::Python => &self.bases.python,
            Protocol::Npm => &self.bases.npm,
            Protocol::CargoIndex => &self.bases.cargo_index,
            Protocol::CargoCrate => &self.bases.cargo_crate,
        };
        // `join` replaces the base entirely when the path is itself an absolute URL,
        // so the joined result must pass the same origin check as any other target.
        let url = base.join(path).map_err(ProxyError::Url)?;
        self.check_origin(protocol, &url)?;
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
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(ProxyError::InvalidEncodedUrl);
        }
        if !suffix.is_empty() {
            let path = format!("{}{suffix}", url.path());
            url.set_path(&path);
        }
        self.check_origin(protocol, &url)?;
        Ok(url)
    }

    /// Sends the request, following at most [`REDIRECT_HOP_LIMIT`] redirects manually
    /// so every hop passes [`Self::check_origin`]. Each hop gets its own 3-attempt
    /// retry budget for 5xx / connect / timeout failures, and carries the conditional
    /// validators so a revalidation can complete at any hop.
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
            self.check_origin(protocol, &next)?;
            target = next;
        }
        Err(ProxyError::Unavailable(
            "upstream redirect limit exceeded".to_owned(),
        ))
    }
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

pub(super) fn header_string(value: Option<&HeaderValue>) -> Option<String> {
    value
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

pub(super) fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}
