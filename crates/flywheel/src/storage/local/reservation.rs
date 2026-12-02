use super::Reserver;
use std::{path::PathBuf, sync::Arc};

/// An outstanding reservation of disk capacity held across staging and publication.
/// Committing converts part of it to durable usage; ordinary failures explicitly await
/// cleanup, while cancellation schedules best-effort asynchronous cleanup from `Drop`.
pub struct Reservation {
    reserver: Arc<dyn Reserver>,
    outstanding: u64,
    state: ReservationState,
}

/// Filesystem state associated with an outstanding reservation. Keeping the states
/// explicit prevents a cleared cleanup path from ambiguously meaning either "no file
/// was created" or "the body was published".
enum ReservationState {
    Vacant,
    Temporary(PathBuf),
    Published,
}

/// Accounting captured by asynchronous cancellation cleanup. Its conservative default
/// is commit: if the task is cancelled before confirming deletion, capacity cannot be
/// handed out twice. A later free-space refresh reconciles the temporary overcount.
struct PendingSettlement {
    reserver: Arc<dyn Reserver>,
    outstanding: u64,
}

impl PendingSettlement {
    fn release(mut self) {
        self.reserver.release(self.outstanding);
        self.outstanding = 0;
    }

    fn commit(mut self) {
        self.reserver.commit(self.outstanding);
        self.outstanding = 0;
    }
}

impl Drop for PendingSettlement {
    fn drop(&mut self) {
        if self.outstanding > 0 {
            self.reserver.commit(self.outstanding);
        }
    }
}

fn settle_removal(result: std::io::Result<()>, settlement: PendingSettlement) {
    match result {
        Ok(()) => settlement.release(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => settlement.release(),
        Err(_) => settlement.commit(),
    }
}

fn schedule_removal(path: PathBuf, settlement: PendingSettlement) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        settlement.commit();
        return;
    };
    runtime.spawn(async move {
        let result = tokio::fs::remove_file(path).await;
        // `PendingSettlement::drop` commits if shutdown cancels this task before the
        // removal result can settle the accounting.
        settle_removal(result, settlement);
    });
}

impl Reservation {
    pub(super) fn new(reserver: Arc<dyn Reserver>) -> Self {
        Self {
            reserver,
            outstanding: 0,
            state: ReservationState::Vacant,
        }
    }

    pub(super) fn outstanding(&self) -> u64 {
        self.outstanding
    }

    pub(super) fn reserve(&mut self, bytes: u64) -> bool {
        if bytes == 0 || self.reserver.try_reserve(bytes) {
            self.outstanding = self.outstanding.saturating_add(bytes);
            true
        } else {
            false
        }
    }

    /// Marks `bytes` of the reservation as committed on-disk usage and releases any
    /// over-reserved remainder (staging rounds unknown lengths up to whole extents).
    /// Setting `outstanding` to zero disarms the failure-cleanup path in `drop`.
    pub fn commit(mut self, bytes: u64) {
        let committed = bytes.min(self.outstanding);
        self.reserver.commit(committed);
        let slack = self.outstanding - committed;
        if slack > 0 {
            self.reserver.release(slack);
        }
        self.outstanding = 0;
    }

    fn settlement(&mut self) -> PendingSettlement {
        let outstanding = std::mem::take(&mut self.outstanding);
        PendingSettlement {
            reserver: Arc::clone(&self.reserver),
            outstanding,
        }
    }

    pub(super) fn mark_temporary(&mut self, path: PathBuf) {
        self.state = ReservationState::Temporary(path);
    }

    pub(super) fn mark_vacant(&mut self) {
        self.state = ReservationState::Vacant;
    }

    pub(super) fn mark_published(&mut self) {
        self.state = ReservationState::Published;
    }

    /// Settles a failed operation before returning to its caller. Successful deletion
    /// of the temporary file and `NotFound` release the capacity, while deletion
    /// failure or a published file commits it until refresh.
    pub(crate) async fn discard(self) {
        self.discard_with(tokio::fs::remove_file).await;
    }

    pub(super) async fn discard_with<F, Fut>(mut self, remove: F)
    where
        F: FnOnce(PathBuf) -> Fut,
        Fut: std::future::Future<Output = std::io::Result<()>>,
    {
        let state = std::mem::replace(&mut self.state, ReservationState::Vacant);
        let settlement = self.settlement();
        match state {
            ReservationState::Vacant => settlement.release(),
            ReservationState::Temporary(path) => {
                settle_removal(remove(path).await, settlement);
            }
            ReservationState::Published => settlement.commit(),
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        // A zero-length body reserves nothing yet still stages a file, so the
        // shortcut has to clear the filesystem state as well as the accounting.
        if self.outstanding == 0 && !matches!(self.state, ReservationState::Temporary(_)) {
            return;
        }
        let state = std::mem::replace(&mut self.state, ReservationState::Vacant);
        let settlement = self.settlement();
        match state {
            ReservationState::Vacant => settlement.release(),
            ReservationState::Published => settlement.commit(),
            ReservationState::Temporary(path) => schedule_removal(path, settlement),
        }
    }
}
