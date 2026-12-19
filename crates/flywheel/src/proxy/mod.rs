mod rewrite;
mod upstream;

#[cfg(test)]
mod proxy_test;

use crate::{
    cache::{
        Admission, CacheError, CacheService, Durability, LocatedArtifact, PublicationTarget,
        PublishRequest, ReferenceBinding, StoredEncoding,
    },
    clock::Clock,
    config::Config,
    reference::ReferenceKey,
    storage::metadata::ReferenceRecord,
    transport::{
        content_length, header_string,
        negotiate::{PythonRepresentation, negotiate_npm, negotiate_python},
    },
};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use futures_util::{Stream, StreamExt, stream};
use http::{HeaderMap, StatusCode, header};
use rewrite::{rewrite_npm, rewrite_python_html, rewrite_python_json};
use sha2::{Digest as _, Sha256};
use std::{convert::Infallible, hash::Hash, pin::Pin, sync::Arc};
use tokio::sync::{Mutex, OwnedMutexGuard, Semaphore};
use upstream::UpstreamClient;
use url::Url;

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
pub enum MetadataTransform {
    PythonHtml { is_project_page: bool },
    PythonJson { is_project_page: bool },
    Npm { abbreviated: bool },
}

#[derive(Clone, Debug)]
pub enum Transform {
    None,
    Metadata(MetadataTransform),
}

impl Transform {
    pub fn python_simple(path: &str, accept: Option<&str>) -> Option<Self> {
        let is_project_page = !path.trim_matches('/').is_empty();
        let metadata = match negotiate_python(accept)? {
            PythonRepresentation::Html => MetadataTransform::PythonHtml { is_project_page },
            PythonRepresentation::Json => MetadataTransform::PythonJson { is_project_page },
        };
        Some(Self::Metadata(metadata))
    }

    pub fn npm_metadata(accept: Option<&str>) -> Option<Self> {
        negotiate_npm(accept)
            .map(|abbreviated| Self::Metadata(MetadataTransform::Npm { abbreviated }))
    }

    fn upstream_accept(&self) -> Option<&'static str> {
        match self {
            Self::Metadata(MetadataTransform::PythonHtml { .. }) => {
                Some("application/vnd.pypi.simple.v1+html")
            }
            Self::Metadata(MetadataTransform::PythonJson { .. }) => {
                Some("application/vnd.pypi.simple.v1+json")
            }
            Self::Metadata(MetadataTransform::Npm { abbreviated: true }) => {
                Some("application/vnd.npm.install-v1+json")
            }
            Self::Metadata(MetadataTransform::Npm { abbreviated: false }) => {
                Some("application/json")
            }
            Self::None => None,
        }
    }

    fn cache_variant(&self) -> &'static str {
        match self {
            Self::Metadata(MetadataTransform::PythonHtml { .. }) => "html",
            Self::Metadata(MetadataTransform::PythonJson { .. }) => "json",
            Self::Metadata(MetadataTransform::Npm { abbreviated: true }) => "install-v1",
            Self::Metadata(MetadataTransform::Npm { abbreviated: false }) => "full",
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

/// Cap on buffered upstream non-2xx error bodies so an abusive or broken
/// upstream error response cannot exhaust shard memory.
const MAX_UPSTREAM_ERROR_BYTES: u64 = 64 * 1024;

pub struct ProxyService {
    cache: Arc<CacheService>,
    clock: Arc<dyn Clock>,
    upstream: UpstreamClient,
    ttl: u64,
    max_metadata_bytes: u64,
    public_url: Option<String>,
    concurrency: Arc<Semaphore>,
    requests: SingleFlight<ReferenceKey>,
}

struct MetadataPublication {
    reference: ReferenceKey,
    content_type: Option<String>,
    etag: Option<String>,
    last_modified: Option<String>,
    rewritten: Bytes,
}

impl ProxyService {
    pub fn new(
        cache: Arc<CacheService>,
        clock: Arc<dyn Clock>,
        config: &Config,
    ) -> anyhow::Result<Self> {
        let upstream = UpstreamClient::new(config)?;
        let public_url = config
            .public_url
            .as_deref()
            .map(|value| value.trim_end_matches('/').to_owned());
        Ok(Self {
            cache,
            clock,
            upstream,
            ttl: config.proxy_revalidation_seconds,
            max_metadata_bytes: config.max_metadata_bytes,
            public_url,
            concurrency: Arc::new(Semaphore::new(config.proxy_concurrency)),
            requests: SingleFlight::new(),
        })
    }

    /// Resolves the external base URL (without trailing slash) for emitting
    /// absolute download URLs (Cargo `config.json` `"dl"`, npm `dist.tarball`).
    /// Prefers configured `--public-url` / `FLYWHEEL_PUBLIC_URL`, falling back
    /// to the incoming request's `Host` and `X-Forwarded-Proto` headers.
    pub fn resolve_public_base(&self, headers: &HeaderMap) -> Option<String> {
        if let Some(configured) = &self.public_url {
            return Some(configured.clone());
        }
        let host = headers.get(header::HOST)?.to_str().ok()?.trim();
        if host.is_empty() {
            return None;
        }
        let scheme = headers
            .get("x-forwarded-proto")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(',').next())
            .map(str::trim)
            .filter(|scheme| {
                scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
            })
            .map(str::to_ascii_lowercase)
            .unwrap_or_else(|| "http".to_owned());
        let candidate = format!("{scheme}://{host}");
        let parsed = Url::parse(&candidate).ok()?;
        if !parsed.has_host()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.path() != "/"
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return None;
        }
        Some(candidate)
    }

    /// Configured public base prefix (or empty string when unset), used for
    /// Python Simple API links which may be root-relative unless mounted under
    /// an explicit `--public-url`.
    pub fn configured_public_prefix(&self) -> &str {
        self.public_url.as_deref().unwrap_or("")
    }

    pub async fn fetch(
        &self,
        protocol: Protocol,
        path: &str,
        transform: Transform,
        public_base: Option<&str>,
    ) -> Result<ProxyOutcome, ProxyError> {
        let url = self.upstream.resolve(protocol, path)?;
        self.fetch_url(protocol, url, transform, public_base).await
    }

    /// Fetches a base64url-encoded upstream URL, optionally with `suffix` appended to
    /// its path — how PyPI's `.metadata` and `.asc` sidecars are addressed.
    pub async fn fetch_encoded_url(
        &self,
        protocol: Protocol,
        encoded: &str,
        suffix: &str,
    ) -> Result<ProxyOutcome, ProxyError> {
        let url = self.upstream.decode_url(protocol, encoded, suffix)?;
        self.fetch_url(protocol, url, Transform::None, None).await
    }

    async fn fetch_url(
        &self,
        protocol: Protocol,
        url: Url,
        transform: Transform,
        public_base: Option<&str>,
    ) -> Result<ProxyOutcome, ProxyError> {
        let policy_fingerprint = (!matches!(transform, Transform::None))
            .then(|| self.upstream.policy_fingerprint(protocol));
        let public_prefix = public_base.unwrap_or_else(|| self.configured_public_prefix());
        let key_public_prefix = (!matches!(transform, Transform::None)).then_some(public_prefix);
        let reference = proxy_reference(
            protocol,
            &url,
            transform.cache_variant(),
            policy_fingerprint,
            key_public_prefix,
        );
        let cached = self.cache.resolve_reference(&reference).await?;
        if let Some(outcome) = self.fresh_outcome(cached.as_ref()).await? {
            return Ok(outcome);
        }

        let _coalesced = self.requests.lock(reference.clone()).await;
        // Re-read behind the coalescing lock: whichever request held it may already have
        // refreshed this reference.
        let current = self.cache.resolve_reference(&reference).await?;
        if let Some(outcome) = self.fresh_outcome(current.as_ref()).await? {
            return Ok(outcome);
        }
        let permit = self
            .concurrency
            .clone()
            .try_acquire_owned()
            .map_err(|_| ProxyError::Busy)?;

        // Only send conditional revalidation headers when the referenced artifact
        // body is actually still on disk; otherwise an evicted body would trigger
        // `304 Not Modified` with nothing to serve.
        let validators = match current.as_ref() {
            Some(record) if self.cache.has_artifact(record.artifact).await? => Some(record),
            _ => None,
        };
        let mut response = self
            .upstream
            .send_validated(
                protocol,
                url.clone(),
                validators,
                transform.upstream_accept(),
            )
            .await?;
        if response.status() == StatusCode::NOT_MODIFIED {
            if let Some(outcome) = self.try_revalidated(&reference, validators).await? {
                return Ok(outcome);
            }
            // The cached body was evicted concurrently while the 304 was in flight;
            // fall back to one unconditional fetch instead of failing with 502.
            response = self
                .upstream
                .send_validated(protocol, url.clone(), None, transform.upstream_accept())
                .await?;
            if response.status() == StatusCode::NOT_MODIFIED {
                return Err(ProxyError::Unavailable(
                    "upstream returned 304 to an unconditional request".to_owned(),
                ));
            }
        }

        let status = response.status();
        let final_url = response.url().clone();
        let content_type = header_string(response.headers(), header::CONTENT_TYPE);
        let etag = header_string(response.headers(), header::ETAG);
        let last_modified = header_string(response.headers(), header::LAST_MODIFIED);
        if !status.is_success() {
            return Ok(ProxyOutcome::Upstream {
                status,
                body: read_bounded_lossy(response, MAX_UPSTREAM_ERROR_BYTES).await?,
                content_type,
            });
        }

        match transform {
            // The raw-file path streams the body straight into the cache so large
            // packages are never buffered. If admission is refused up-front (the common
            // near-full steady state), the body is handed back untouched and streamed
            // straight to the client — no buffering and no second upstream fetch.
            Transform::None => {
                let upstream_length = content_length(response.headers());
                let bypass_content_type = content_type.clone();
                match self
                    .cache
                    .publish_or_reject(PublishRequest {
                        target: PublicationTarget::ContentAddressed {
                            reference: Some(ReferenceBinding {
                                key: reference,
                                etag,
                                last_modified,
                            }),
                        },
                        content_type,
                        stream: response.bytes_stream(),
                        content_length: upstream_length,
                        durability: Durability::BestEffort,
                        encoding: StoredEncoding::Identity,
                    })
                    .await?
                {
                    Admission::Published(publication) => {
                        let located = self
                            .cache
                            .open_artifact(publication.artifact)
                            .await?
                            .ok_or_else(|| {
                                ProxyError::Unavailable(
                                    "published package body vanished before response".to_owned(),
                                )
                            })?;
                        Ok(ProxyOutcome::Artifact(located))
                    }
                    Admission::Rejected(stream) => {
                        tracing::warn!(%url, "package cache bypassed under disk pressure");
                        // Carry the upstream concurrency permit on the passthrough stream
                        // so slow clients keep holding their upstream slot until done.
                        let passthrough = stream::unfold(
                            (Box::pin(stream), permit),
                            |(mut stream, permit)| async move {
                                stream.next().await.map(|item| (item, (stream, permit)))
                            },
                        );
                        Ok(ProxyOutcome::UpstreamStream {
                            status,
                            content_type: bypass_content_type,
                            body: Box::pin(passthrough),
                        })
                    }
                }
            }
            // Metadata documents are rewritten once on fetch and stored in their
            // rewritten form, so subsequent cache hits stream straight from disk
            // without re-parsing HTML or JSON.
            Transform::Metadata(metadata) => {
                let raw = read_bounded(response, self.max_metadata_bytes).await?;
                let rewritten =
                    self.rewrite_metadata(&final_url, &metadata, &raw, public_prefix)?;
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

    /// Completes a revalidation only if the cached body is still present on disk:
    /// locates the artifact *before* refreshing the reference TTL so a dangling
    /// binding is never refreshed into a permanent 502 loop.
    async fn try_revalidated(
        &self,
        reference: &ReferenceKey,
        current: Option<&ReferenceRecord>,
    ) -> Result<Option<ProxyOutcome>, ProxyError> {
        let Some(record) = current else {
            return Ok(None);
        };
        let Some(located) = self.cache.locate(record.artifact).await? else {
            return Ok(None);
        };
        self.cache
            .bind_reference_with_validators(
                reference.clone(),
                record.artifact,
                record.etag.clone(),
                record.last_modified.clone(),
                Durability::BestEffort,
            )
            .await?;
        Ok(Some(ProxyOutcome::Artifact(located)))
    }

    fn rewrite_metadata(
        &self,
        upstream: &Url,
        transform: &MetadataTransform,
        bytes: &[u8],
        public_prefix: &str,
    ) -> Result<Bytes, ProxyError> {
        match transform {
            MetadataTransform::PythonHtml { is_project_page } => rewrite_python_html(
                upstream,
                *is_project_page,
                bytes,
                self.upstream.allowed_origins(Protocol::Python),
                public_prefix,
            ),
            MetadataTransform::PythonJson { is_project_page } => rewrite_python_json(
                upstream,
                *is_project_page,
                bytes,
                self.upstream.allowed_origins(Protocol::Python),
                public_prefix,
            ),
            MetadataTransform::Npm { .. } => rewrite_npm(
                upstream,
                bytes,
                self.upstream.allowed_origins(Protocol::Npm),
                public_prefix,
            ),
        }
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
                target: PublicationTarget::ContentAddressed {
                    reference: Some(ReferenceBinding {
                        key: reference,
                        etag,
                        last_modified,
                    }),
                },
                content_type: content_type.clone(),
                stream: body,
                content_length: Some(length),
                durability: Durability::BestEffort,
                encoding: StoredEncoding::Identity,
            })
            .await
        {
            Ok(_) | Err(CacheError::OutOfSpace) => Ok(ProxyOutcome::Upstream {
                status: StatusCode::OK,
                body: rewritten,
                content_type,
            }),
            Err(error) => Err(error.into()),
        }
    }
}

async fn read_bounded(response: reqwest::Response, limit: u64) -> Result<Bytes, ProxyError> {
    if content_length(response.headers()).is_some_and(|length| length > limit) {
        return Err(ProxyError::ResponseTooLarge);
    }
    let mut buffer = BytesMut::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if (buffer.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Err(ProxyError::ResponseTooLarge);
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer.freeze())
}

async fn read_bounded_lossy(response: reqwest::Response, limit: u64) -> Result<Bytes, ProxyError> {
    let limit = limit as usize;
    let mut buffer = BytesMut::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let remaining = limit.saturating_sub(buffer.len());
        if remaining == 0 {
            break;
        }
        let take = chunk.len().min(remaining);
        buffer.extend_from_slice(&chunk[..take]);
        if buffer.len() >= limit {
            break;
        }
    }
    Ok(buffer.freeze())
}

fn proxy_reference(
    protocol: Protocol,
    url: &Url,
    variant: &str,
    policy_fingerprint: Option<&[u8; 32]>,
    public_prefix: Option<&str>,
) -> ReferenceKey {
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
    if let Some(prefix) = public_prefix {
        let bytes = prefix.as_bytes();
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(bytes);
    }
    ReferenceKey::Proxy {
        protocol,
        digest: hex::encode(digest.finalize()),
    }
}

/// Keyed async mutex table that removes a key's entry once the last holder or waiter
/// drops, keeping the map bounded across the process lifetime.
pub(super) struct SingleFlight<K: Eq + Hash> {
    locks: DashMap<K, Arc<Mutex<()>>>,
}

impl<K: Eq + Hash> SingleFlight<K> {
    pub(super) fn new() -> Self {
        Self {
            locks: DashMap::new(),
        }
    }

    pub(super) async fn lock(&self, key: K) -> FlightGuard<'_, K>
    where
        K: Clone,
    {
        let lock = Arc::clone(
            self.locks
                .entry(key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .value(),
        );
        // Arm map cleanup before awaiting so even a cancelled waiter drops its Arc
        // and removes the map entry if it was the last reference.
        let mut entry = EntryGuard {
            locks: &self.locks,
            key,
            lock: Some(lock),
        };
        let guard = Arc::clone(entry.lock.as_ref().expect("lock present"))
            .lock_owned()
            .await;
        // Transfer the sole request-side Arc to `OwnedMutexGuard` so dropping `guard`
        // before `_entry` leaves `strong_count == 1` whenever no other waiter exists.
        entry.lock = None;
        FlightGuard {
            _guard: guard,
            _entry: entry,
        }
    }

    #[cfg(test)]
    pub(super) fn contains(&self, key: &K) -> bool {
        self.locks.contains_key(key)
    }
}

struct EntryGuard<'a, K: Eq + Hash> {
    locks: &'a DashMap<K, Arc<Mutex<()>>>,
    key: K,
    lock: Option<Arc<Mutex<()>>>,
}

impl<K: Eq + Hash> Drop for EntryGuard<'_, K> {
    fn drop(&mut self) {
        drop(self.lock.take());
        self.locks
            .remove_if(&self.key, |_, lock| Arc::strong_count(lock) == 1);
    }
}

/// Active single-flight section. Rust drops struct fields in declaration order, so
/// `_guard` releases the mutex and its `Arc` before `_entry` checks `strong_count == 1`.
pub(super) struct FlightGuard<'a, K: Eq + Hash> {
    _guard: OwnedMutexGuard<()>,
    _entry: EntryGuard<'a, K>,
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
    #[error("upstream metadata response exceeds configured limit")]
    ResponseTooLarge,
    #[error(transparent)]
    Cache(#[from] CacheError),
}
