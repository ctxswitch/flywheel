use crate::artifact::ArtifactId;
use std::hash::{Hash, Hasher};
use tokio::sync::{Mutex, MutexGuard};

/// Number of stripes per lock array. Fixed and independent of artifact cardinality
/// so mutation-serialization memory is bounded.
const STRIPES: usize = 512;

/// A fixed array of asynchronous mutexes that serializes metadata and final-path
/// transitions (publish, eviction unlink+delete, self-healing removal, and orphan
/// cleanup) for one artifact digest. Staging, hashing, and hot-path reads run outside
/// these locks.
pub(crate) struct Stripes {
    artifacts: Box<[Mutex<()>]>,
}

impl Stripes {
    pub(crate) fn new() -> Self {
        Self {
            artifacts: (0..STRIPES).map(|_| Mutex::new(())).collect(),
        }
    }

    pub(crate) async fn artifact(&self, artifact: ArtifactId) -> MutexGuard<'_, ()> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        artifact.digest().as_bytes().hash(&mut hasher);
        self.artifacts[(hasher.finish() as usize) % self.artifacts.len()]
            .lock()
            .await
    }
}
