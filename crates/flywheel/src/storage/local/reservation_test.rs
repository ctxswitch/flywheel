use super::{Reserver, reservation::Reservation};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

struct Accounting {
    capacity: u64,
    reserved: AtomicU64,
    committed: AtomicU64,
}

impl Accounting {
    fn new(capacity: u64) -> Self {
        Self {
            capacity,
            reserved: AtomicU64::new(0),
            committed: AtomicU64::new(0),
        }
    }

    fn reserved(&self) -> u64 {
        self.reserved.load(Ordering::SeqCst)
    }

    fn committed(&self) -> u64 {
        self.committed.load(Ordering::SeqCst)
    }
}

impl Reserver for Accounting {
    fn try_reserve(&self, bytes: u64) -> bool {
        let mut reserved = self.reserved.load(Ordering::SeqCst);
        loop {
            let committed = self.committed.load(Ordering::SeqCst);
            if self.capacity.saturating_sub(reserved + committed) < bytes {
                return false;
            }
            match self.reserved.compare_exchange(
                reserved,
                reserved + bytes,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => reserved = actual,
            }
        }
    }

    fn release(&self, bytes: u64) {
        self.reserved.fetch_sub(bytes, Ordering::SeqCst);
    }

    fn commit(&self, bytes: u64) {
        self.reserved.fetch_sub(bytes, Ordering::SeqCst);
        self.committed.fetch_add(bytes, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn discard_releases_capacity_when_removal_succeeds() {
    let accounting = Arc::new(Accounting::new(4));
    let mut reservation = Reservation::new(accounting.clone());
    assert!(reservation.reserve(4));
    let expected = PathBuf::from("tmp/staged.part");
    reservation.mark_temporary(expected.clone());

    let mut removed = None;
    reservation
        .discard_with(|path| {
            removed = Some(path);
            async { Ok(()) }
        })
        .await;

    assert_eq!(removed, Some(expected));
    assert_eq!(accounting.reserved(), 0);
    assert_eq!(accounting.committed(), 0);
}

#[tokio::test]
async fn discard_releases_capacity_when_temporary_file_is_already_missing() {
    let accounting = Arc::new(Accounting::new(4));
    let mut reservation = Reservation::new(accounting.clone());
    assert!(reservation.reserve(4));
    reservation.mark_temporary(PathBuf::from("tmp/missing.part"));

    reservation
        .discard_with(|_| async {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "already deleted",
            ))
        })
        .await;

    assert_eq!(accounting.reserved(), 0);
    assert_eq!(accounting.committed(), 0);
}

#[tokio::test]
async fn discard_conservatively_commits_capacity_when_removal_fails() {
    let accounting = Arc::new(Accounting::new(4));
    let mut reservation = Reservation::new(accounting.clone());
    assert!(reservation.reserve(4));
    reservation.mark_temporary(PathBuf::from("tmp/locked.part"));

    reservation
        .discard_with(|_| async {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "cannot unlink",
            ))
        })
        .await;

    assert_eq!(accounting.reserved(), 0);
    assert_eq!(accounting.committed(), 4);
}

#[tokio::test]
async fn discard_commits_capacity_once_published() {
    let accounting = Arc::new(Accounting::new(4));
    let mut reservation = Reservation::new(accounting.clone());
    assert!(reservation.reserve(4));
    reservation.mark_published();

    let mut called = false;
    reservation
        .discard_with(|_| {
            called = true;
            async { Ok(()) }
        })
        .await;

    assert!(!called);
    assert_eq!(accounting.reserved(), 0);
    assert_eq!(accounting.committed(), 4);
}
