use super::{Candidate, Durability, Evicted, MetadataError, ReferenceRecord};
use crate::{
    artifact::{ArtifactId, ArtifactMetadata, Digest},
    reference::ReferenceKey,
    storage::records::{decode_record, encode_record},
};
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamilyDescriptor, DB, IteratorMode, Options, WriteBatch,
    WriteOptions,
};
use std::{path::Path, sync::Arc};

const META: &str = "meta";
const ARTIFACTS: &str = "artifacts";
const REFERENCES: &str = "references";
const EVICTION: &str = "eviction";
/// Fixed key in the `meta` column family recording the durable store format. A
/// point read on open rejects an incompatible store without scanning it.
const STORE_FORMAT_KEY: &[u8] = b"store-format";
const STORE_FORMAT: &[u8] = b"flywheel-cache-v1";

pub(crate) struct RocksMetadata {
    database: Arc<DB>,
}

impl RocksMetadata {
    pub(crate) async fn open(path: impl AsRef<Path>) -> Result<Self, MetadataError> {
        let path = path.as_ref().to_path_buf();
        tokio::task::spawn_blocking(move || {
            let mut options = Options::default();
            options.create_if_missing(true);
            options.create_missing_column_families(true);
            options.set_max_open_files(512);
            options.set_keep_log_file_num(5);
            options.set_max_total_wal_size(64 * 1024 * 1024);
            let block_cache = Cache::new_lru_cache(64 * 1024 * 1024);
            let cf_options = |write_buffer_bytes: usize, max_write_buffers: i32| {
                let mut cf = Options::default();
                let mut table = BlockBasedOptions::default();
                table.set_block_cache(&block_cache);
                cf.set_block_based_table_factory(&table);
                cf.set_write_buffer_size(write_buffer_bytes);
                cf.set_max_write_buffer_number(max_write_buffers);
                cf
            };
            let families = [
                ColumnFamilyDescriptor::new(META, cf_options(1024 * 1024, 2)),
                ColumnFamilyDescriptor::new(ARTIFACTS, cf_options(16 * 1024 * 1024, 2)),
                ColumnFamilyDescriptor::new(REFERENCES, cf_options(16 * 1024 * 1024, 2)),
                ColumnFamilyDescriptor::new(EVICTION, cf_options(4 * 1024 * 1024, 2)),
            ];
            let database = DB::open_cf_descriptors(&options, path, families)
                .map(Arc::new)
                .map_err(store_error)?;
            verify_store_format(&database)?;
            Ok(Self { database })
        })
        .await?
    }
}

/// Rejects a store whose recorded format differs from the one this build writes. A
/// fresh store records the marker; a matching store is accepted without a scan.
fn verify_store_format(database: &DB) -> Result<(), MetadataError> {
    let meta = database.cf_handle(META).ok_or_else(missing_cf)?;
    match database
        .get_cf(&meta, STORE_FORMAT_KEY)
        .map_err(store_error)?
    {
        Some(recorded) if recorded == STORE_FORMAT => Ok(()),
        Some(recorded) => Err(MetadataError::IncompatibleStore(
            String::from_utf8_lossy(&recorded).into_owned(),
        )),
        None => {
            let mut batch = WriteBatch::default();
            batch.put_cf(&meta, STORE_FORMAT_KEY, STORE_FORMAT);
            write_sync(database, batch)
        }
    }
}

impl RocksMetadata {
    pub(crate) async fn health(&self) -> Result<(), MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            database
                .property_int_value("rocksdb.estimate-num-keys")
                .map_err(store_error)?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn commit_publication(
        &self,
        artifact: ArtifactId,
        metadata: ArtifactMetadata,
        reference: Option<(ReferenceKey, ReferenceRecord)>,
        durability: Durability,
        replace_existing: bool,
    ) -> Result<bool, MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            let artifacts = database.cf_handle(ARTIFACTS).ok_or_else(missing_cf)?;
            let eviction = database.cf_handle(EVICTION).ok_or_else(missing_cf)?;
            let references = database.cf_handle(REFERENCES).ok_or_else(missing_cf)?;
            let key = artifact_key(artifact);
            let existing = database
                .get_cf(&artifacts, key)
                .map_err(store_error)?
                .map(|bytes| decode_record::<ArtifactMetadata>(&bytes))
                .transpose()?;
            let mut batch = WriteBatch::default();
            let created = match existing {
                None => {
                    batch.put_cf(&artifacts, key, encode_record(&metadata)?);
                    batch.put_cf(
                        &eviction,
                        eviction_key(metadata.eligible_at, artifact),
                        // The queue row is its key: deadline and artifact are both encoded
                        // there and the artifact record holds everything else.
                        b"",
                    );
                    true
                }
                Some(previous) if replace_existing => {
                    if previous.eligible_at != metadata.eligible_at {
                        batch.delete_cf(&eviction, eviction_key(previous.eligible_at, artifact));
                        batch.put_cf(&eviction, eviction_key(metadata.eligible_at, artifact), b"");
                    }
                    batch.put_cf(&artifacts, key, encode_record(&metadata)?);
                    false
                }
                Some(_) => false,
            };
            if let Some((reference, record)) = reference {
                batch.put_cf(
                    &references,
                    reference.encode().as_bytes(),
                    encode_record(&record)?,
                );
            }
            write(&database, batch, durability)?;
            Ok(created)
        })
        .await
    }

    pub(crate) async fn artifact(
        &self,
        artifact: ArtifactId,
    ) -> Result<Option<ArtifactMetadata>, MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            let family = database.cf_handle(ARTIFACTS).ok_or_else(missing_cf)?;
            database
                .get_cf(&family, artifact_key(artifact))
                .map_err(store_error)?
                .map(|bytes| decode_record(&bytes).map_err(MetadataError::from))
                .transpose()
        })
        .await
    }

    pub(crate) async fn remove_artifact(&self, artifact: ArtifactId) -> Result<(), MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            let artifacts = database.cf_handle(ARTIFACTS).ok_or_else(missing_cf)?;
            let eviction = database.cf_handle(EVICTION).ok_or_else(missing_cf)?;
            let key = artifact_key(artifact);
            let mut batch = WriteBatch::default();
            if let Some(bytes) = database.get_cf(&artifacts, key).map_err(store_error)? {
                let metadata: ArtifactMetadata = decode_record(&bytes)?;
                batch.delete_cf(&eviction, eviction_key(metadata.eligible_at, artifact));
            }
            batch.delete_cf(&artifacts, key);
            // The same delete `evict` performs, and for the same reason it needs no
            // fsync: losing the removal leaves a metadata row whose body is already
            // gone, which the read path self-heals into a miss.
            database.write(batch).map_err(store_error)
        })
        .await
    }

    pub(crate) async fn bind_reference(
        &self,
        reference: ReferenceKey,
        record: ReferenceRecord,
        durability: Durability,
    ) -> Result<(), MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            let references = database.cf_handle(REFERENCES).ok_or_else(missing_cf)?;
            // No artifact-existence check: a reference is a non-pinning alias that
            // may dangle (its target can be evicted after binding, or live on a
            // different shard behind the router). Resolving a dangling
            // reference is an ordinary cache miss.
            let mut batch = WriteBatch::default();
            batch.put_cf(
                &references,
                reference.encode().as_bytes(),
                encode_record(&record)?,
            );
            write(&database, batch, durability)
        })
        .await
    }

    pub(crate) async fn reference(
        &self,
        reference: &ReferenceKey,
    ) -> Result<Option<ReferenceRecord>, MetadataError> {
        let database = Arc::clone(&self.database);
        let key = reference.encode().into_bytes();
        blocking(move || {
            let family = database.cf_handle(REFERENCES).ok_or_else(missing_cf)?;
            database
                .get_cf(&family, key)
                .map_err(store_error)?
                .map(|bytes| decode_record(&bytes).map_err(MetadataError::from))
                .transpose()
        })
        .await
    }

    pub(crate) async fn delete_reference(
        &self,
        reference: &ReferenceKey,
    ) -> Result<(), MetadataError> {
        let database = Arc::clone(&self.database);
        let key = reference.encode().into_bytes();
        blocking(move || {
            let references = database.cf_handle(REFERENCES).ok_or_else(missing_cf)?;
            let mut batch = WriteBatch::default();
            batch.delete_cf(&references, key);
            write_sync(&database, batch)
        })
        .await
    }

    /// Reads up to `limit` ordered heads of the eviction queue.
    pub(crate) async fn reclaim_candidates(
        &self,
        limit: usize,
    ) -> Result<Vec<Candidate>, MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            let eviction = database.cf_handle(EVICTION).ok_or_else(missing_cf)?;
            let mut candidates = Vec::new();
            for item in database.iterator_cf(&eviction, IteratorMode::Start) {
                if candidates.len() >= limit {
                    break;
                }
                let (key, _) = item.map_err(store_error)?;
                let (eligible_at, artifact) = decode_eviction_key(&key)?;
                candidates.push(Candidate {
                    eligible_at,
                    artifact,
                });
            }
            Ok(candidates)
        })
        .await
    }

    /// Atomically moves an artifact's eviction-queue row to a new soft deadline and
    /// updates its `eligible_at`. Drops stale queue rows when the artifact is missing
    /// or no longer matches `old_eligible_at`, returning whether the artifact was
    /// actually requeued.
    pub(crate) async fn requeue(
        &self,
        artifact: ArtifactId,
        old_eligible_at: u64,
        new_eligible_at: u64,
    ) -> Result<bool, MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            let artifacts = database.cf_handle(ARTIFACTS).ok_or_else(missing_cf)?;
            let eviction = database.cf_handle(EVICTION).ok_or_else(missing_cf)?;
            let key = artifact_key(artifact);
            let mut batch = WriteBatch::default();
            let Some(bytes) = database.get_cf(&artifacts, key).map_err(store_error)? else {
                batch.delete_cf(&eviction, eviction_key(old_eligible_at, artifact));
                database.write(batch).map_err(store_error)?;
                return Ok(false);
            };
            let mut metadata: ArtifactMetadata = decode_record(&bytes)?;
            if metadata.eligible_at != old_eligible_at {
                batch.delete_cf(&eviction, eviction_key(old_eligible_at, artifact));
                database.write(batch).map_err(store_error)?;
                return Ok(false);
            }
            batch.delete_cf(&eviction, eviction_key(old_eligible_at, artifact));
            metadata.eligible_at = new_eligible_at;
            batch.put_cf(&eviction, eviction_key(new_eligible_at, artifact), b"");
            batch.put_cf(&artifacts, key, encode_record(&metadata)?);
            database.write(batch).map_err(store_error)?;
            Ok(true)
        })
        .await
    }

    /// Removes artifact visibility and its queue row in one non-sync batch. Detects and
    /// drops a stale queue row without removing a live artifact.
    pub(crate) async fn evict(
        &self,
        artifact: ArtifactId,
        eligible_at: u64,
    ) -> Result<Evicted, MetadataError> {
        let database = Arc::clone(&self.database);
        blocking(move || {
            let artifacts = database.cf_handle(ARTIFACTS).ok_or_else(missing_cf)?;
            let eviction = database.cf_handle(EVICTION).ok_or_else(missing_cf)?;
            let key = artifact_key(artifact);
            let mut batch = WriteBatch::default();
            let outcome = match database.get_cf(&artifacts, key).map_err(store_error)? {
                Some(bytes) => {
                    let metadata: ArtifactMetadata = decode_record(&bytes)?;
                    if metadata.eligible_at != eligible_at {
                        // The artifact was requeued; this queue row is stale.
                        batch.delete_cf(&eviction, eviction_key(eligible_at, artifact));
                        Evicted::Stale
                    } else {
                        batch.delete_cf(&artifacts, key);
                        batch.delete_cf(&eviction, eviction_key(eligible_at, artifact));
                        Evicted::Removed {
                            stored_len: metadata.stored_len,
                        }
                    }
                }
                None => {
                    batch.delete_cf(&eviction, eviction_key(eligible_at, artifact));
                    Evicted::Stale
                }
            };
            database.write(batch).map_err(store_error)?;
            Ok(outcome)
        })
        .await
    }
}

async fn blocking<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, MetadataError> + Send + 'static,
) -> Result<T, MetadataError> {
    tokio::task::spawn_blocking(operation).await?
}

fn write(database: &DB, batch: WriteBatch, durability: Durability) -> Result<(), MetadataError> {
    match durability {
        Durability::Durable => write_sync(database, batch),
        Durability::BestEffort => database.write(batch).map_err(store_error),
    }
}

fn write_sync(database: &DB, batch: WriteBatch) -> Result<(), MetadataError> {
    let mut options = WriteOptions::default();
    options.set_sync(true);
    database.write_opt(batch, &options).map_err(store_error)
}

fn artifact_key(artifact: ArtifactId) -> [u8; 32] {
    *artifact.digest().as_bytes()
}

fn eviction_key(eligible_at: u64, artifact: ArtifactId) -> [u8; 8 + 32] {
    let mut key = [0_u8; 8 + 32];
    key[..8].copy_from_slice(&eligible_at.to_be_bytes());
    key[8..].copy_from_slice(artifact.digest().as_bytes());
    key
}

fn decode_eviction_key(key: &[u8]) -> Result<(u64, ArtifactId), MetadataError> {
    let key: &[u8; 8 + 32] = key
        .try_into()
        .map_err(|_| MetadataError::Store("invalid eviction key".to_owned()))?;
    let mut deadline = [0_u8; 8];
    deadline.copy_from_slice(&key[..8]);
    let mut digest = [0_u8; 32];
    digest.copy_from_slice(&key[8..]);
    Ok((
        u64::from_be_bytes(deadline),
        ArtifactId::from_digest(Digest::from_bytes(digest)),
    ))
}

fn missing_cf() -> MetadataError {
    MetadataError::Store("missing RocksDB column family".to_owned())
}

fn store_error(error: impl std::fmt::Display) -> MetadataError {
    MetadataError::Store(error.to_string())
}
