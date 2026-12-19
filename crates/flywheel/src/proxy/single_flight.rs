//! Keyed async single-flight lock table with automatic entry cleanup when the
//! last holder or waiter drops.

use dashmap::DashMap;
use std::{hash::Hash, sync::Arc};
use tokio::sync::{Mutex, OwnedMutexGuard};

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
