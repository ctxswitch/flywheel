use super::{
    Admission, CacheError, CacheService, Publication, PublicationOutcome, PublicationTarget,
    PublishRequest,
};
use crate::{
    artifact::{ArtifactId, ArtifactMetadata, StoredEncoding},
    reference::ReferenceKey,
    storage::{
        local::{FilePublication, StageOutcome, StagedArtifact},
        metadata::{Durability, ReferenceRecord},
    },
};
use bytes::Bytes;
use futures_util::Stream;

/// The metadata a staged body commits alongside its final rename.
struct Commit {
    content_type: Option<String>,
    reference: Option<(ReferenceKey, ReferenceRecord)>,
    durability: Durability,
}

impl CacheService {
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
                self.policy.max_upload_bytes,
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

    async fn commit_staged(
        &self,
        artifact: ArtifactId,
        staged: StagedArtifact,
        commit: Commit,
    ) -> Result<Publication, CacheError> {
        if staged.digest != artifact.digest() {
            staged.discard().await;
            return Err(CacheError::DigestMismatch);
        }
        let len = staged.len;
        let stored_len = staged.stored_len;
        let encoding = staged.encoding;
        // Staging and hashing are already complete; take the transition stripe only for
        // the final rename-and-commit so a slow publish blocks only this one identity.
        let _stripe = self.stripes.artifact(artifact).await;

        let existing = self.metadata.artifact(artifact).await?;
        let existing_intact = match existing.as_ref() {
            Some(meta) => self.files.exists(artifact, meta.encoding).await?,
            None => false,
        };
        let needs_promotion = existing.as_ref().is_some_and(|meta| {
            // Never downgrade Identity -> Zstd; only promote Zstd -> Identity or
            // BestEffort -> Durable so raw artifact / Bazel CAS guarantees hold.
            (matches!(encoding, StoredEncoding::Identity)
                && matches!(meta.encoding, StoredEncoding::Zstd))
                || (matches!(commit.durability, Durability::Durable) && !meta.durable)
        });
        if existing_intact && !needs_promotion {
            staged.discard().await;
            if let Some((reference, record)) = commit.reference {
                self.metadata
                    .bind_reference(reference, record, commit.durability)
                    .await?;
            }
            return Ok(Publication {
                artifact,
                outcome: PublicationOutcome::Existing,
            });
        }

        // Metadata is absent (any file on disk is an orphan), the recorded body is
        // missing, or we are promoting encoding/durability: atomically replace any
        // file at the encoding-scoped target path.
        let file_publication = self
            .files
            .publish(artifact, staged, commit.durability, true)
            .await?;
        let reservation = match file_publication {
            FilePublication::Created(reservation) | FilePublication::Existing(reservation) => {
                reservation
            }
        };
        let replace_metadata = existing.is_some();
        let superseded_encoding = existing
            .as_ref()
            .filter(|meta| meta.encoding != encoding)
            .map(|meta| meta.encoding);

        let now = self.clock.now();
        let created = match self
            .metadata
            .commit_publication(
                artifact,
                ArtifactMetadata {
                    content_len: len,
                    content_type: commit.content_type,
                    created_at: now,
                    eligible_at: now.saturating_add(self.policy.expiry_seconds),
                    stored_len,
                    encoding,
                    durable: matches!(commit.durability, Durability::Durable),
                },
                commit.reference,
                commit.durability,
                replace_metadata,
            )
            .await
        {
            Ok(created) => created,
            Err(error) => {
                reservation.discard().await;
                return Err(error.into());
            }
        };
        if let Some(old_encoding) = superseded_encoding {
            // Best-effort removal of the superseded encoding file after metadata
            // commits; if unlink fails, startup reconciliation reclaims it.
            let _ = self.files.remove(artifact, old_encoding).await;
        }
        reservation.commit(stored_len);
        let outcome = if created {
            PublicationOutcome::Created
        } else {
            PublicationOutcome::Existing
        };
        Ok(Publication { artifact, outcome })
    }
}
