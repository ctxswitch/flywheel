use super::{CacheError, CacheService};
use crate::{cache::Mode, storage::metadata::Evicted};

impl CacheService {
    /// Bounded startup recovery. It never walks the artifact catalog: it clears
    /// abandoned staging, then scans a bounded number of final files and
    /// removes any lacking a matching metadata record. Dangling metadata (a record
    /// whose body is missing) self-heals lazily on GET or eviction instead.
    pub async fn reconcile(&self) -> Result<(), CacheError> {
        self.files.remove_temporary_files().await?;
        for (artifact, encoding) in self
            .files
            .orphan_scan(self.policy.orphan_scan_limit)
            .await?
        {
            if self
                .metadata
                .artifact(artifact)
                .await?
                .is_some_and(|meta| meta.encoding == encoding)
            {
                continue;
            }
            let _stripe = self.stripes.artifact(artifact).await;
            // Re-check under the stripe so we never race a concurrent publication of the
            // same identity.
            if !self
                .metadata
                .artifact(artifact)
                .await?
                .is_some_and(|meta| meta.encoding == encoding)
            {
                self.files.remove(artifact, encoding).await?;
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

    /// Exports the current ledger snapshot into Prometheus gauges so scrapes
    /// reflect live state even between maintenance ticks and immediately after startup.
    pub fn record_space_metrics(&self) {
        let snapshot = self.space.snapshot();
        self.metrics.record_space(
            snapshot.free_observed,
            snapshot.reserved,
            snapshot.committed_since,
        );
    }

    /// Bounded, scan-free reclamation over the ordered eviction-queue heads.
    ///
    /// The space ledger's Normal/Reclaiming mode (low/high watermark hysteresis) drives
    /// the pass: in Normal only past-deadline artifacts are candidates and a recently
    /// used one is requeued instead of evicted; in Reclaiming the recency filter is
    /// ignored and queue heads are evicted toward the high watermark.
    pub async fn run_maintenance_once(&self) -> Result<usize, CacheError> {
        self.run_maintenance_pass(true).await
    }

    /// Runs one bounded maintenance pass, optionally skipping the initial `statvfs`
    /// refresh when the caller's previous burst pass already refreshed after
    /// reclaiming.
    pub(crate) async fn run_maintenance_pass(
        &self,
        refresh_before: bool,
    ) -> Result<usize, CacheError> {
        if refresh_before {
            self.space.refresh_async().await;
            self.record_space_metrics();
        }
        // Never evict artifacts while free-space observation is failing: unknown
        // capacity must fail writes closed, not wipe out the cache.
        if self.space.degraded() {
            return Ok(0);
        }
        let mode = self.space.mode();
        let now = self.clock.now();
        let mut remaining_bytes = self.policy.reclaim_byte_limit;
        let mut reclaimed = 0;
        let candidates = self
            .metadata
            .reclaim_candidates(self.policy.reclaim_candidate_limit)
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
                let new_deadline = now.saturating_add(self.policy.expiry_seconds);
                if self
                    .metadata
                    .requeue(candidate.artifact, candidate.eligible_at, new_deadline)
                    .await?
                {
                    self.metrics.requeued();
                }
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
                self.files
                    .remove(candidate.artifact, metadata.encoding)
                    .await?;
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
        if reclaimed > 0 {
            self.space.refresh_async().await;
            self.record_space_metrics();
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
}
