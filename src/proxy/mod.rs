mod negotiate;
pub(crate) mod rewrite;

#[cfg(test)]
mod proxy_test;

use crate::{
    cache::{
        Admission, CacheError, CacheService, Durability, LocatedArtifact, PublicationTarget,
        PublishRequest, StoredEncoding,
    },
    clock::Clock,
    config::Config,
    storage::metadata::ReferenceRecord,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::{Stream, stream};
use http::{HeaderMap, HeaderValue, StatusCode, header};
use negotiate::{PythonRepresentation, negotiate_npm, negotiate_python};
use rewrite::{rewrite_npm, rewrite_python_html, rewrite_python_json};
use sha2::{Digest as _, Sha256};
use std::{collections::HashSet, convert::Infallible, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};
use url::{Origin, Url};

/// Redirect follows permitted per fetch, matching the limit the reqwest policy
/// enforced before hops were validated manually.
const REDIRECT_HOP_LIMIT: usize = 5;

/// Public download origins that trusted indexes point at even when the index
/// itself lives elsewhere. PyPI's simple index links files.pythonhosted.org.
const PYTHON_DOWNLOAD_ORIGINS: &[&str] = &["https://files.pythonhosted.org"];

/// A borrowed-through upstream body: the response stream handed straight to the client
/// when a download bypasses the cache under disk pressure.
pub type PassthroughStream = Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

#[derive(Clone, Copy, Debug)]
pub enum Protocol {
    Go,
    Python,
    Npm,
    CargoIndex,
    CargoCrate,
}

#[derive(Clone, Debug)]
pub enum Transform {
    None,
    PythonHtml { is_project_page: bool },
    PythonJson { is_project_page: bool },
    NpmMetadata { abbreviated: bool },
}

impl Transform {
    pub fn python_simple(path: &str, accept: Option<&str>) -> Option<Self> {
        let is_project_page = !path.trim_matches('/').is_empty();
        match negotiate_python(accept)? {
            PythonRepresentation::Html => Some(Self::PythonHtml { is_project_page }),
            PythonRepresentation::Json => Some(Self::PythonJson { is_project_page }),
        }
    }

    pub fn npm_metadata(accept: Option<&str>) -> Option<Self> {
        negotiate_npm(accept).map(|abbreviated| Self::NpmMetadata { abbreviated })
    }

    fn upstream_accept(&self) -> Option<&'static str> {
        match self {
            Self::PythonHtml { .. } => Some("application/vnd.pypi.simple.v1+html"),
            Self::PythonJson { .. } => Some("application/vnd.pypi.simple.v1+json"),
            Self::NpmMetadata {
                abbreviated: true, ..
            } => Some("application/vnd.npm.install-v1+json"),
            Self::NpmMetadata {
                abbreviated: false, ..
            } => Some("application/json"),
            Self::None => None,
        }
    }

    fn cache_variant(&self) -> &'static str {
        match self {
            Self::PythonHtml { .. } => "html",
            Self::PythonJson { .. } => "json",
            Self::NpmMetadata {
                abbreviated: true, ..
            } => "install-v1",
            Self::NpmMetadata {
                abbreviated: false, ..
            } => "full",
            Self::None => "",
        }
    }
}

pub enum ProxyOutcome {
    /// A cached artifact already located and opened for streaming.
    Artifact(LocatedArtifact),
    /// An already-materialized response body (error response, newly rewritten metadata,
    /// or metadata bypassed under disk pressure).
    Upstream {
        status: StatusCode,
        body: Bytes,
        content_type: Option<String>,
    },
    /// A cache-bypassed download streamed straight from the upstream response, used when
    /// admission is refused under disk pressure so large bodies are never buffered.
    UpstreamStream {
        status: StatusCode,
        body: PassthroughStream,
        content_type: Option<String>,
    },
}

pub struct ProxyService {
    cache: Arc<CacheService>,
    clock: Arc<dyn Clock>,
    client: reqwest::Client,
    bases: UpstreamBases,
    allowed: AllowedOrigins,
    ttl: u64,
    concurrency: Arc<Semaphore>,
    requests: DashMap<String, Arc<Mutex<()>>>,
}

struct UpstreamBases {
    go: Url,
    python: Url,
    npm: Url,
    cargo_index: Url,
    cargo_crate: Url,
}

struct MetadataPublication {
    reference: String,
    content_type: Option<String>,
    etag: Option<String>,
    last_modified: Option<String>,
    rewritten: Bytes,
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

impl ProxyService {
    pub fn new(
        cache: Arc<CacheService>,
        clock: Arc<dyn Clock>,
        config: &Config,
    ) -> anyhow::Result<Self> {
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
            cache,
            clock,
            client,
            bases,
            allowed,
            ttl: config.proxy_revalidation_seconds,
            concurrency: Arc::new(Semaphore::new(config.proxy_concurrency)),
            requests: DashMap::new(),
        })
    }

    /// Refuses any URL whose origin is not allowlisted for the protocol. Non-http(s)
    /// schemes produce opaque origins that can never match an allowlisted tuple, so
    /// they are rejected by the same check.
    fn check_origin(&self, protocol: Protocol, url: &Url) -> Result<(), ProxyError> {
        if self
            .allowed
            .for_protocol(protocol)
            .origins
            .contains(&url.origin())
        {
            Ok(())
        } else {
            Err(ProxyError::DisallowedOrigin)
        }
    }

    fn url(&self, protocol: Protocol, path: &str) -> Result<Url, ProxyError> {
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

    pub async fn fetch(
        &self,
        protocol: Protocol,
        path: &str,
        transform: Transform,
    ) -> Result<ProxyOutcome, ProxyError> {
        let url = self.url(protocol, path)?;
        self.fetch_url(protocol, url, transform).await
    }

    /// Fetches a base64url-encoded upstream URL, optionally with `suffix` appended to
    /// its path — how PyPI's `.metadata` and `.asc` sidecars are addressed.
    pub async fn fetch_encoded_url(
        &self,
        protocol: Protocol,
        encoded: &str,
        suffix: &str,
    ) -> Result<ProxyOutcome, ProxyError> {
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
        self.fetch_url(protocol, url, Transform::None).await
    }

    async fn fetch_url(
        &self,
        protocol: Protocol,
        url: Url,
        transform: Transform,
    ) -> Result<ProxyOutcome, ProxyError> {
        let policy_fingerprint = (!matches!(transform, Transform::None))
            .then_some(&self.allowed.for_protocol(protocol).fingerprint);
        let reference = proxy_reference(
            protocol,
            &url,
            transform.cache_variant(),
            policy_fingerprint,
        );
        let cached = self.cache.resolve_reference(&reference).await?;
        if let Some(outcome) = self.fresh_outcome(cached.as_ref()).await? {
            return Ok(outcome);
        }

        let key = reference.clone();
        let lock = Arc::clone(
            self.requests
                .entry(key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .value(),
        );
        let _flight = RequestFlight {
            requests: &self.requests,
            key,
        };
        let _coalesced = lock.lock().await;
        // Re-read behind the coalescing lock: whichever request held it may already have
        // refreshed this reference.
        let current = self.cache.resolve_reference(&reference).await?;
        if let Some(outcome) = self.fresh_outcome(current.as_ref()).await? {
            return Ok(outcome);
        }
        let _permit = self
            .concurrency
            .clone()
            .try_acquire_owned()
            .map_err(|_| ProxyError::Busy)?;

        let response = self
            .send_validated(protocol, url.clone(), &current, transform.upstream_accept())
            .await?;
        if response.status() == StatusCode::NOT_MODIFIED {
            return self.revalidated(reference, current).await;
        }

        let status = response.status();
        let content_type = header_string(response.headers().get(header::CONTENT_TYPE));
        let etag = header_string(response.headers().get(header::ETAG));
        let last_modified = header_string(response.headers().get(header::LAST_MODIFIED));
        if !status.is_success() {
            return Ok(ProxyOutcome::Upstream {
                status,
                body: response.bytes().await?,
                content_type,
            });
        }

        match transform {
            // The raw-file path streams the body straight into the cache so large
            // packages are never buffered. If admission is refused up-front (the common
            // near-full steady state), the body is handed back untouched and streamed
            // straight to the client — no buffering and no second upstream fetch.
            Transform::None => {
                let upstream_length = upstream_content_length(response.headers());
                let bypass_content_type = content_type.clone();
                match self
                    .cache
                    .publish_or_reject(PublishRequest {
                        target: PublicationTarget::ContentAddressed { reference: None },
                        content_type,
                        stream: response.bytes_stream(),
                        content_length: upstream_length,
                        durability: Durability::BestEffort,
                        encoding: StoredEncoding::Identity,
                    })
                    .await?
                {
                    Admission::Published(publication) => {
                        self.cache
                            .bind_reference_with_validators(
                                reference,
                                publication.artifact,
                                etag,
                                last_modified,
                                Durability::BestEffort,
                            )
                            .await?;
                        let located =
                            self.cache
                                .locate(publication.artifact)
                                .await?
                                .ok_or_else(|| {
                                    ProxyError::Unavailable(
                                        "published package body vanished before response"
                                            .to_owned(),
                                    )
                                })?;
                        Ok(ProxyOutcome::Artifact(located))
                    }
                    Admission::Rejected(stream) => {
                        tracing::warn!(%url, "package cache bypassed under disk pressure");
                        Ok(ProxyOutcome::UpstreamStream {
                            status,
                            content_type: bypass_content_type,
                            body: Box::pin(stream),
                        })
                    }
                }
            }
            // Metadata documents are rewritten once on fetch and stored in their
            // rewritten form, so subsequent cache hits stream straight from disk
            // without re-parsing HTML or JSON.
            transform @ (Transform::PythonHtml { .. }
            | Transform::PythonJson { .. }
            | Transform::NpmMetadata { .. }) => {
                let raw = response.bytes().await?;
                let rewritten = self.rewrite_metadata(&url, &transform, &raw)?;
                self.serve_metadata(MetadataPublication {
                    reference,
                    content_type,
                    etag,
                    last_modified,
                    rewritten,
                })
                .await
            }
        }
    }

    /// The cached outcome when a stored binding is still inside the revalidation TTL and
    /// its body is still on disk. `None` means the upstream has to be consulted.
    async fn fresh_outcome(
        &self,
        record: Option<&ReferenceRecord>,
    ) -> Result<Option<ProxyOutcome>, ProxyError> {
        let Some(record) =
            record.filter(|record| self.clock.now().saturating_sub(record.updated_at) < self.ttl)
        else {
            return Ok(None);
        };
        Ok(self
            .cache
            .locate(record.artifact)
            .await?
            .map(ProxyOutcome::Artifact))
    }

    /// Completes a revalidation: rebinds the reference so its TTL restarts, then serves
    /// the cached body. A 304 with nothing cached, or whose body has since been
    /// reclaimed, leaves nothing to answer with.
    async fn revalidated(
        &self,
        reference: String,
        current: Option<ReferenceRecord>,
    ) -> Result<ProxyOutcome, ProxyError> {
        let record = current.ok_or_else(|| {
            ProxyError::Unavailable("upstream returned 304 without a cached value".to_owned())
        })?;
        self.cache
            .bind_reference_with_validators(
                reference,
                record.artifact,
                record.etag,
                record.last_modified,
                Durability::BestEffort,
            )
            .await?;
        self.cache
            .locate(record.artifact)
            .await?
            .map(ProxyOutcome::Artifact)
            .ok_or_else(|| {
                ProxyError::Unavailable(
                    "upstream returned 304 for a missing cached body".to_owned(),
                )
            })
    }

    fn rewrite_metadata(
        &self,
        upstream: &Url,
        transform: &Transform,
        bytes: &[u8],
    ) -> Result<Bytes, ProxyError> {
        match transform {
            Transform::None => Ok(Bytes::copy_from_slice(bytes)),
            Transform::PythonHtml { is_project_page } => rewrite_python_html(
                upstream,
                *is_project_page,
                bytes,
                &self.allowed.python.origins,
            ),
            Transform::PythonJson { is_project_page } => rewrite_python_json(
                upstream,
                *is_project_page,
                bytes,
                &self.allowed.python.origins,
            ),
            Transform::NpmMetadata { .. } => {
                rewrite_npm(upstream, bytes, &self.allowed.npm.origins)
            }
        }
    }

    /// Sends the request, following at most [`REDIRECT_HOP_LIMIT`] redirects manually
    /// so every hop passes [`Self::check_origin`]. Each hop gets its own 3-attempt
    /// retry budget for 5xx / connect / timeout failures, and carries the conditional
    /// validators so a revalidation can complete at any hop.
    async fn send_validated(
        &self,
        protocol: Protocol,
        url: Url,
        current: &Option<ReferenceRecord>,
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

    async fn serve_metadata(
        &self,
        publication: MetadataPublication,
    ) -> Result<ProxyOutcome, ProxyError> {
        let MetadataPublication {
            reference,
            content_type,
            etag,
            last_modified,
            rewritten,
        } = publication;
        let length = rewritten.len() as u64;
        let body = stream::iter([Ok::<_, Infallible>(rewritten.clone())]);
        match self
            .cache
            .publish(PublishRequest {
                target: PublicationTarget::ContentAddressed { reference: None },
                content_type: content_type.clone(),
                stream: body,
                content_length: Some(length),
                durability: Durability::BestEffort,
                encoding: StoredEncoding::Identity,
            })
            .await
        {
            Ok(publication) => {
                self.cache
                    .bind_reference_with_validators(
                        reference,
                        publication.artifact,
                        etag,
                        last_modified,
                        Durability::BestEffort,
                    )
                    .await?;
                Ok(ProxyOutcome::Upstream {
                    status: StatusCode::OK,
                    body: rewritten,
                    content_type,
                })
            }
            Err(CacheError::OutOfSpace) => Ok(ProxyOutcome::Upstream {
                status: StatusCode::OK,
                body: rewritten,
                content_type,
            }),
            Err(error) => Err(error.into()),
        }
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

fn proxy_reference(
    protocol: Protocol,
    url: &Url,
    variant: &str,
    policy_fingerprint: Option<&[u8; 32]>,
) -> String {
    let protocol = match protocol {
        Protocol::Go => "go",
        Protocol::Python => "python",
        Protocol::Npm => "npm",
        Protocol::CargoIndex => "cargo-index",
        Protocol::CargoCrate => "cargo-crate",
    };
    let url = url.as_str().as_bytes();
    let mut digest = Sha256::new();
    digest.update((url.len() as u64).to_be_bytes());
    digest.update(url);
    digest.update(variant.as_bytes());
    if let Some(fingerprint) = policy_fingerprint {
        digest.update(fingerprint);
    }
    format!("proxy:{protocol}:{}", hex::encode(digest.finalize()))
}

fn header_string(value: Option<&HeaderValue>) -> Option<String> {
    value
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn upstream_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

/// Removes a proxy coalescing entry once this is the last request referencing it, keeping
/// the `requests` map bounded across the process lifetime.
///
/// Invariant: every request-owned `Arc<Mutex<()>>` clone is paired with one
/// `RequestFlight`. At the call site the clone is declared first, this flight second,
/// and the mutex guard last, so reverse drop order is mutex guard → flight → request
/// clone. A count of two therefore means only the map and this request still own the
/// lock; another paired waiter keeps the count higher and its later flight retries
/// removal. An unpaired clone can leave the entry behind: it may keep the count above
/// two when the last flight drops, and dropping that clone later performs no retry.
struct RequestFlight<'a> {
    requests: &'a DashMap<String, Arc<Mutex<()>>>,
    key: String,
}

impl Drop for RequestFlight<'_> {
    fn drop(&mut self) {
        self.requests
            .remove_if(&self.key, |_, lock| Arc::strong_count(lock) <= 2);
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProxyError {
    #[error("upstream resources are busy")]
    Busy,
    #[error("invalid encoded upstream URL")]
    InvalidEncodedUrl,
    #[error("upstream origin is not allowed")]
    DisallowedOrigin,
    #[error("invalid upstream URL: {0}")]
    Url(url::ParseError),
    #[error("upstream HTTP failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("upstream unavailable: {0}")]
    Unavailable(String),
    #[error("malformed upstream response: {0}")]
    Malformed(String),
    #[error(transparent)]
    Cache(#[from] CacheError),
}
