use super::{CacheError, CacheService, LocatedArtifact};
use crate::artifact::ArtifactId;

impl CacheService {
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

    /// Checks whether an artifact has both metadata and its backing file on disk
    /// without recording cache hit/miss metrics. Used by the package proxy before
    /// attaching conditional revalidation headers so an evicted body does not
    /// trigger a `304 Not Modified` for missing bytes.
    pub(crate) async fn has_artifact(&self, artifact: ArtifactId) -> Result<bool, CacheError> {
        let Some(metadata) = self.metadata.artifact(artifact).await? else {
            return Ok(false);
        };
        Ok(self.files.exists(artifact, metadata.encoding).await?)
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
        if let Some(file) = self.files.open_body(artifact, metadata.encoding).await? {
            return Ok(Some(LocatedArtifact {
                artifact,
                file,
                metadata,
            }));
        }
        // Serialize under the transition stripe and re-check before deleting metadata so
        // a concurrent republish or encoding promotion cannot have its freshly committed
        // metadata wiped.
        let _stripe = self.stripes.artifact(artifact).await;
        let Some(metadata) = self.metadata.artifact(artifact).await? else {
            return Ok(None);
        };
        if let Some(file) = self.files.open_body(artifact, metadata.encoding).await? {
            return Ok(Some(LocatedArtifact {
                artifact,
                file,
                metadata,
            }));
        }
        self.metadata.remove_artifact(artifact).await?;
        Ok(None)
    }
}
