mod negotiate;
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
    transport::{content_length, header_string},
};
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::{Stream, StreamExt, stream};
use http::{StatusCode, header};
use negotiate::{PythonRepresentation, negotiate_npm, negotiate_python};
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

pub struct ProxyService {
    cache: Arc<CacheService>,
    clock: Arc<dyn Clock>,
    upstream: UpstreamClient,
    ttl: u64,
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
        Ok(Self {
            cache,
            clock,
            upstream,
            ttl: config.proxy_revalidation_seconds,
            concurrency: Arc::new(Semaphore::new(config.proxy_concurrency)),
            requests: SingleFlight::new(),
        })
    }

    pub async fn fetch(
        &self,
        protocol: Protocol,
        path: &str,
        transform: Transform,
    ) -> Result<ProxyOutcome, ProxyError> {
        let url = self.upstream.resolve(protocol, path)?;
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
        let url = self.upstream.decode_url(protocol, encoded, suffix)?;
        self.fetch_url(protocol, url, Transform::None).await
    }

    async fn fetch_url(
        &self,
        protocol: Protocol,
        url: Url,
        transform: Transform,
    ) -> Result<ProxyOutcome, ProxyError> {
        let policy_fingerprint = (!matches!(transform, Transform::None))
            .then(|| self.upstream.policy_fingerprint(protocol));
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

        let response = self
            .upstream
            .send_validated(
                protocol,
                url.clone(),
                current.as_ref(),
                transform.upstream_accept(),
            )
            .await?;
        if response.status() == StatusCode::NOT_MODIFIED {
            return self.revalidated(reference, current).await;
        }

        let status = response.status();
        let content_type = header_string(response.headers(), header::CONTENT_TYPE);
        let etag = header_string(response.headers(), header::ETAG);
        let last_modified = header_string(response.headers(), header::LAST_MODIFIED);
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
                let raw = response.bytes().await?;
                let rewritten = self.rewrite_metadata(&url, &metadata, &raw)?;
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
        reference: ReferenceKey,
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
        transform: &MetadataTransform,
        bytes: &[u8],
    ) -> Result<Bytes, ProxyError> {
        match transform {
            MetadataTransform::PythonHtml { is_project_page } => rewrite_python_html(
                upstream,
                *is_project_page,
                bytes,
                self.upstream.allowed_origins(Protocol::Python),
            ),
            MetadataTransform::PythonJson { is_project_page } => rewrite_python_json(
                upstream,
                *is_project_page,
                bytes,
                self.upstream.allowed_origins(Protocol::Python),
            ),
            MetadataTransform::Npm { .. } => rewrite_npm(
                upstream,
                bytes,
                self.upstream.allowed_origins(Protocol::Npm),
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

fn proxy_reference(
    protocol: Protocol,
    url: &Url,
    variant: &str,
    policy_fingerprint: Option<&[u8; 32]>,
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
    #[error(transparent)]
    Cache(#[from] CacheError),
}
