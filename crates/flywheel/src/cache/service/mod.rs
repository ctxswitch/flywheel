mod lookup;
mod maintenance;
mod publish;

use crate::{
    artifact::{ArtifactId, ArtifactMetadata, StoredEncoding},
    cache::{recent_use::RecentUse, space::SpaceLedger, stripes::Stripes},
    clock::Clock,
    reference::ReferenceKey,
    storage::{
        local::{ArtifactFiles, LocalError},
        metadata::{Durability, MetadataError, RocksMetadata},
    },
    telemetry::Metrics,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
pub(crate) struct CachePolicy {
    pub max_upload_bytes: u64,
    pub expiry_seconds: u64,
    pub bloom_bits: usize,
    pub reclaim_candidate_limit: usize,
    pub reclaim_byte_limit: u64,
    pub orphan_scan_limit: usize,
}

pub struct CacheService {
    pub(in crate::cache) metadata: RocksMetadata,
    pub(in crate::cache) files: ArtifactFiles,
    policy: CachePolicy,
    pub(in crate::cache) space: Arc<SpaceLedger>,
    recent_use: RecentUse,
    pub(in crate::cache) stripes: Stripes,
    clock: Arc<dyn Clock>,
    metrics: Arc<Metrics>,
}

pub(crate) struct CacheDependencies {
    pub metadata: RocksMetadata,
    pub files: ArtifactFiles,
    pub policy: CachePolicy,
    pub space: Arc<SpaceLedger>,
    pub clock: Arc<dyn Clock>,
    pub metrics: Arc<Metrics>,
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

impl CacheService {
    pub(crate) fn new(dependencies: CacheDependencies) -> Self {
        Self {
            metadata: dependencies.metadata,
            files: dependencies.files,
            recent_use: RecentUse::new(dependencies.policy.bloom_bits),
            policy: dependencies.policy,
            space: dependencies.space,
            stripes: Stripes::new(),
            clock: dependencies.clock,
            metrics: dependencies.metrics,
        }
    }

    pub(crate) fn space_snapshot(&self) -> crate::cache::SpaceSnapshot {
        self.space.snapshot()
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
