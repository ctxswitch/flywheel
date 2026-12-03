use crate::{
    artifact::{ArtifactId, ArtifactMetadata, StoredEncoding},
    cache::Mode,
    cache::recent_use::RecentUse,
    cache::space::SpaceLedger,
    cache::stripes::Stripes,
    clock::Clock,
    reference::ReferenceKey,
    storage::{
        local::{ArtifactFiles, FilePublication, LocalError, StageOutcome, StagedArtifact},
        metadata::{Durability, Evicted, MetadataError, ReferenceRecord, RocksMetadata},
    },
    telemetry::Metrics,
};
use bytes::Bytes;
use futures_util::Stream;
use std::sync::Arc;

pub struct CacheService {
    pub(super) metadata: RocksMetadata,
    pub(super) files: ArtifactFiles,
    max_upload_bytes: u64,
    expiry_seconds: u64,
    pub(super) space: Arc<SpaceLedger>,
    recent_use: RecentUse,
    pub(super) stripes: Stripes,
    reclaim_candidate_limit: usize,
    reclaim_byte_limit: u64,
    orphan_scan_limit: usize,
    clock: Arc<dyn Clock>,
    metrics: Arc<Metrics>,
}

pub(crate) struct CacheDependencies {
    pub metadata: RocksMetadata,
    pub files: ArtifactFiles,
    pub max_upload_bytes: u64,
    pub expiry_seconds: u64,
    pub space: Arc<SpaceLedger>,
    pub clock: Arc<dyn Clock>,
    pub metrics: Arc<Metrics>,
    pub bloom_bits: usize,
    pub reclaim_candidate_limit: usize,
    pub reclaim_byte_limit: u64,
    pub orphan_scan_limit: usize,
}

pub struct LocatedArtifact {
    pub artifact: ArtifactId,
    pub(crate) file: tokio::fs::File,
    pub metadata: ArtifactMetadata,
}

pub struct ReferenceBinding {
    pub key: ReferenceKey,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

impl ReferenceBinding {
    pub fn new(key: ReferenceKey) -> Self {
        Self {
            key,
            etag: None,
            last_modified: None,
        }
    }
}

pub enum PublicationTarget {
    ById(ArtifactId),
    ContentAddressed { reference: Option<ReferenceBinding> },
}

pub struct PublishRequest<S> {
    pub target: PublicationTarget,
    pub content_type: Option<String>,
    pub stream: S,
    pub content_length: Option<u64>,
    pub durability: Durability,
    pub encoding: StoredEncoding,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationOutcome {
    Created,
    Existing,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Publication {
    pub artifact: ArtifactId,
    pub outcome: PublicationOutcome,
}

/// The result of an admission-aware publication. `Rejected` returns the untouched body
/// stream so the caller can pass it through when the reservation is refused.
pub enum Admission<S> {
    Published(Publication),
    Rejected(S),
}

/// The metadata a staged body commits alongside its final rename.
struct Commit {
    content_type: Option<String>,
    reference: Option<(ReferenceKey, ReferenceRecord)>,
    durability: Durability,
}

impl CacheService {
    pub(crate) fn new(dependencies: CacheDependencies) -> Self {
        Self {
            metadata: dependencies.metadata,
            files: dependencies.files,
            max_upload_bytes: dependencies.max_upload_bytes,
            expiry_seconds: dependencies.expiry_seconds,
            space: dependencies.space,
            recent_use: RecentUse::new(dependencies.bloom_bits),
            stripes: Stripes::new(),
            reclaim_candidate_limit: dependencies.reclaim_candidate_limit,
            reclaim_byte_limit: dependencies.reclaim_byte_limit,
            orphan_scan_limit: dependencies.orphan_scan_limit,
            clock: dependencies.clock,
            metrics: dependencies.metrics,
        }
    }

    pub async fn publish<S, E>(&self, request: PublishRequest<S>) -> Result<Publication, CacheError>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        match self.publish_or_reject(request).await? {
            Admission::Published(publication) => Ok(publication),
            Admission::Rejected(_) => Err(CacheError::OutOfSpace),
        }
    }

    /// Publication that hands the body back instead of failing when the up-front
    /// reservation is rejected under disk pressure. The package proxy uses this so a
    /// bypassed download streams the untouched body straight to the client — never
    /// buffered, never re-fetched.
    pub async fn publish_or_reject<S, E>(
        &self,
        request: PublishRequest<S>,
    ) -> Result<Admission<S>, CacheError>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        let PublishRequest {
            target,
            content_type,
            stream,
            content_length,
            durability,
            encoding,
        } = request;
        let staged = match self
            .files
            .stage(
                stream,
                self.max_upload_bytes,
                content_length,
                self.space.clone(),
                durability,
                encoding,
            )
            .await?
        {
            StageOutcome::Ready(staged) => staged,
            StageOutcome::Rejected(stream) => return Ok(Admission::Rejected(stream)),
        };
        self.metrics.written(staged.len);
        let (artifact, reference) = match target {
            PublicationTarget::ById(artifact) => (artifact, None),
            PublicationTarget::ContentAddressed { reference } => {
                let artifact = ArtifactId::from_digest(staged.digest);
                let reference = reference.map(|binding| {
                    (
                        binding.key,
                        ReferenceRecord {
                            artifact,
                            updated_at: self.clock.now(),
                            etag: binding.etag,
                            last_modified: binding.last_modified,
                        },
                    )
                });
                (artifact, reference)
            }
        };
        let publication = self
            .commit_staged(
                artifact,
                staged,
                Commit {
                    content_type,
                    reference,
                    durability,
                },
            )
            .await?;
        Ok(Admission::Published(publication))
    }

    pub async fn locate(
        &self,
        artifact: ArtifactId,
    ) -> Result<Option<LocatedArtifact>, CacheError> {
        if let Some(located) = self.locate_local(artifact).await? {
            self.recent_use.mark(artifact);
            self.metrics.hit(located.metadata.content_len);
            return Ok(Some(located));
        }
        self.metrics.miss();
        Ok(None)
    }

    /// Opens a published artifact body without recording cache hit/miss metrics or
    /// recency. Used when streaming a body that was just published on a proxy miss.
    pub(crate) async fn open_artifact(
        &self,
        artifact: ArtifactId,
    ) -> Result<Option<LocatedArtifact>, CacheError> {
        self.locate_local(artifact).await
    }

    pub async fn bind_reference(
        &self,
        reference: ReferenceKey,
        artifact: ArtifactId,
    ) -> Result<(), CacheError> {
        self.bind_reference_with_validators(reference, artifact, None, None, Durability::Durable)
            .await
    }

    pub(crate) async fn bind_reference_with_validators(
        &self,
        reference: ReferenceKey,
        artifact: ArtifactId,
        etag: Option<String>,
        last_modified: Option<String>,
        durability: Durability,
    ) -> Result<(), CacheError> {
        self.metadata
            .bind_reference(
                reference,
                ReferenceRecord {
                    artifact,
                    updated_at: self.clock.now(),
                    etag,
                    last_modified,
                },
                durability,
            )
            .await?;
        Ok(())
    }

    pub async fn resolve_reference(
        &self,
        reference: &ReferenceKey,
    ) -> Result<Option<ReferenceRecord>, CacheError> {
        Ok(self.metadata.reference(reference).await?)
    }

    pub async fn delete_reference(&self, reference: &ReferenceKey) -> Result<(), CacheError> {
        self.metadata.delete_reference(reference).await?;
        Ok(())
    }

    /// Bounded startup recovery. It never walks the artifact catalog: it clears
    /// abandoned staging, then scans a bounded number of final files and
    /// removes any lacking a metadata record. Dangling metadata (a record whose body is
    /// missing) self-heals lazily on GET or eviction instead.
    pub async fn reconcile(&self) -> Result<(), CacheError> {
        self.files.remove_temporary_files().await?;
        for artifact in self.files.orphan_scan(self.orphan_scan_limit).await? {
            if self.metadata.artifact(artifact).await?.is_some() {
                continue;
            }
            let _stripe = self.stripes.artifact(artifact).await;
            // Re-check under the stripe so we never race a concurrent publication of the
            // same identity.
            if self.metadata.artifact(artifact).await?.is_none() {
                self.files.remove(artifact).await?;
            }
        }
        Ok(())
    }

    pub async fn ready(&self) -> Result<(), CacheError> {
        self.metadata.health().await?;
        self.files.health().await?;
        // A node that cannot observe free space cannot admit writes safely; report it
        // as not ready so traffic drains to healthier peers until the sensor recovers.
        if self.space.degraded() {
            return Err(CacheError::SpaceUnavailable);
        }
        Ok(())
    }

    /// Bounded, scan-free reclamation over the ordered eviction-queue heads.
    ///
    /// The space ledger's Normal/Reclaiming mode (low/high watermark hysteresis) drives
    /// the pass: in Normal only past-deadline artifacts are candidates and a recently
    /// used one is requeued instead of evicted; in Reclaiming the recency filter is
    /// ignored and queue heads are evicted toward the high watermark.
    pub async fn run_maintenance_once(&self) -> Result<usize, CacheError> {
        self.space.refresh();
        self.metrics.record_space(self.space.snapshot());
        let mode = self.space.mode();
        let now = self.clock.now();
        let mut remaining_bytes = self.reclaim_byte_limit;
        let mut reclaimed = 0;
        let candidates = self
            .metadata
            .reclaim_candidates(self.reclaim_candidate_limit)
            .await?;
        for candidate in candidates {
            if remaining_bytes == 0 {
                break;
            }
            let due = candidate.eligible_at <= now;
            if mode == Mode::Normal && !due {
                // The queue is ordered by deadline; nothing beyond here is due.
                break;
            }
            let _stripe = self.stripes.artifact(candidate.artifact).await;
            if mode == Mode::Normal && self.recent_use.seen(candidate.artifact) {
                // Recently used: extend the soft deadline instead of evicting.
                let new_deadline = now.saturating_add(self.expiry_seconds);
                self.metadata
                    .requeue(candidate.artifact, candidate.eligible_at, new_deadline)
                    .await?;
                self.metrics.requeued();
                continue;
            }
            // Unlink the body BEFORE deleting metadata, so a crash between the two
            // leaves stale metadata — which the read path and the next pass both
            // self-heal — instead of an invisible final-path orphan only the
            // bounded startup scan could ever reclaim. The pre-read confirms the
            // candidate row is not stale before anything is unlinked; under the
            // stripe nothing can requeue or republish in between (`commit_staged`
            // takes the same stripe), so `evict` then removes the row it just saw.
            // Requeued or already gone: let `evict` drop the stale queue row.
            if let Some(metadata) = self.metadata.artifact(candidate.artifact).await?
                && metadata.eligible_at == candidate.eligible_at
            {
                self.files.remove(candidate.artifact).await?;
            }
            match self
                .metadata
                .evict(candidate.artifact, candidate.eligible_at)
                .await?
            {
                Evicted::Removed { stored_len } => {
                    remaining_bytes = remaining_bytes.saturating_sub(stored_len);
                    reclaimed += 1;
                }
                Evicted::Stale => {}
            }
        }
        self.metrics.reclaimed(reclaimed as u64);
        Ok(reclaimed)
    }

    /// Whether the space controller is currently reclaiming. The maintenance worker
    /// polls this to run continuous bounded passes under pressure instead of sleeping.
    pub fn is_reclaiming(&self) -> bool {
        matches!(self.space.mode(), Mode::Reclaiming)
    }

    /// Rotates the approximate-recency filters. Called from the maintenance tick so a
    /// GET's heat mark survives exactly one rotation window.
    pub fn rotate_recency(&self) {
        self.recent_use.rotate();
    }

    async fn locate_local(
        &self,
        artifact: ArtifactId,
    ) -> Result<Option<LocatedArtifact>, CacheError> {
        let Some(metadata) = self.metadata.artifact(artifact).await? else {
            return Ok(None);
        };
        // Open the published file directly rather than stat-ing first: a cache hit is
        // the hottest path, and the open both proves existence and yields the handle the
        // response streams, so we spend one filesystem syscall instead of two.
        if let Some(file) = self.files.open_body(artifact).await? {
            return Ok(Some(LocatedArtifact {
                artifact,
                file,
                metadata,
            }));
        }
        // Serialize under the transition stripe and re-check before deleting metadata so
        // a concurrent republish cannot have its freshly committed metadata wiped.
        let _stripe = self.stripes.artifact(artifact).await;
        if let Some(file) = self.files.open_body(artifact).await? {
            return Ok(self
                .metadata
                .artifact(artifact)
                .await?
                .map(|metadata| LocatedArtifact {
                    artifact,
                    file,
                    metadata,
                }));
        }
        self.metadata.remove_artifact(artifact).await?;
        Ok(None)
    }

    async fn commit_staged(
        &self,
        artifact: ArtifactId,
        staged: StagedArtifact,
        commit: Commit,
    ) -> Result<Publication, CacheError> {
        let len = staged.len;
        let stored_len = staged.stored_len;
        let encoding = staged.encoding;
        // Staging and hashing are already complete; take the transition stripe only for
        // the final rename-and-commit so a slow publish blocks only this one identity.
        let _stripe = self.stripes.artifact(artifact).await;
        let file_publication = self
            .files
            .publish(artifact, staged, commit.durability)
            .await?;
        let (reservation, committed_len) = match file_publication {
            FilePublication::Created(reservation) => (reservation, stored_len),
            FilePublication::Existing(reservation) => (reservation, 0),
        };
        let now = self.clock.now();
        let created = match self
            .metadata
            .commit_publication(
                artifact,
                ArtifactMetadata {
                    content_len: len,
                    content_type: commit.content_type,
                    created_at: now,
                    eligible_at: now.saturating_add(self.expiry_seconds),
                    stored_len,
                    encoding,
                },
                commit.reference,
                commit.durability,
            )
            .await
        {
            Ok(created) => created,
            Err(error) => {
                reservation.discard().await;
                return Err(error.into());
            }
        };
        // Commit only blocks installed by this publication. A duplicate used staging
        // capacity but allocated no new final file, so committing zero releases it all.
        reservation.commit(committed_len);
        let outcome = if created {
            PublicationOutcome::Created
        } else {
            PublicationOutcome::Existing
        };
        Ok(Publication { artifact, outcome })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CacheError {
    #[error("artifact exceeds the configured upload limit")]
    TooLarge,
    #[error("insufficient reserved disk capacity for this artifact")]
    OutOfSpace,
    #[error("artifact body does not match its sha256 digest")]
    DigestMismatch,
    #[error("local artifact I/O failed: {0}")]
    Io(std::io::Error),
    #[error("request body failed: {0}")]
    Stream(String),
    #[error("blocking local I/O task failed: {0}")]
    Task(tokio::task::JoinError),
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    #[error("free-space observation is unavailable")]
    SpaceUnavailable,
}

impl From<LocalError> for CacheError {
    fn from(error: LocalError) -> Self {
        match error {
            LocalError::TooLarge => Self::TooLarge,
            LocalError::OutOfSpace => Self::OutOfSpace,
            LocalError::DigestMismatch => Self::DigestMismatch,
            LocalError::Io(error) => Self::Io(error),
            LocalError::Stream(error) => Self::Stream(error),
            LocalError::Task(error) => Self::Task(error),
        }
    }
}
