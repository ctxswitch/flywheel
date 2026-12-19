use super::{
    CacheDependencies, CachePolicy, CacheService, Durability, FreeSpace, PublicationTarget,
    PublishRequest, SpaceLedger, SpacePolicy, StoredEncoding,
};
use crate::{
    artifact::{ArtifactId, Digest},
    clock::SystemClock,
    storage::{local::ArtifactFiles, metadata::RocksMetadata},
    telemetry::Metrics,
};
use bytes::Bytes;
use futures_util::stream;
use sha2::{Digest as _, Sha256};
use std::{convert::Infallible, sync::Arc};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;

struct UnlimitedSpace;

impl FreeSpace for UnlimitedSpace {
    fn free_bytes(&self) -> Option<u64> {
        Some(1 << 40)
    }
}

async fn open_service(directory: &TempDir) -> CacheService {
    let metadata = RocksMetadata::open(directory.path().join("metadata"))
        .await
        .unwrap();
    let files = ArtifactFiles::open(directory.path().join("artifacts"), 64)
        .await
        .unwrap();
    let space = Arc::new(SpaceLedger::new(
        Arc::new(UnlimitedSpace),
        SpacePolicy {
            low_watermark: 1024,
            high_watermark: 2048,
            emergency_headroom: 0,
        },
    ));
    CacheService::new(CacheDependencies {
        metadata,
        files,
        policy: CachePolicy {
            max_upload_bytes: 1024 * 1024,
            expiry_seconds: 3600,
            bloom_bits: 1024,
            reclaim_candidate_limit: 64,
            reclaim_byte_limit: 1024 * 1024,
            orphan_scan_limit: 64,
        },
        space,
        clock: Arc::new(SystemClock),
        metrics: Arc::new(Metrics::new(16).unwrap()),
    })
}

async fn publish_bytes(service: &CacheService, body: &'static [u8]) -> ArtifactId {
    let artifact = ArtifactId::from_digest(Digest::from_bytes(Sha256::digest(body).into()));
    service
        .publish(PublishRequest {
            target: PublicationTarget::ById(artifact),
            content_type: Some("application/octet-stream".to_owned()),
            stream: stream::iter([Ok::<_, Infallible>(Bytes::from_static(body))]),
            content_length: Some(body.len() as u64),
            durability: Durability::Durable,
            encoding: StoredEncoding::Identity,
        })
        .await
        .unwrap();
    artifact
}

#[tokio::test]
async fn locate_rechecks_body_under_stripe_so_concurrent_republish_is_not_wiped() {
    let directory = TempDir::new().unwrap();
    let service = Arc::new(open_service(&directory).await);
    let body = b"republished body";
    let artifact = publish_bytes(&service, body).await;

    // Remove the body on disk while metadata remains, then hold the stripe so a
    // concurrent `locate` pauses right after its fast-path open sees `NotFound`.
    service
        .files
        .remove(artifact, StoredEncoding::Identity)
        .await
        .unwrap();
    let stripe = service.stripes.artifact(artifact).await;

    let reader = tokio::spawn({
        let service = Arc::clone(&service);
        async move { service.locate(artifact).await.unwrap() }
    });
    // Give the reader time to complete its metadata read + missing fast-path open
    // and queue on the transition stripe.
    tokio::task::yield_now().await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Restore the published body before releasing the stripe, simulating a
    // publisher that ran after the reader's fast-path miss.
    let staged = match service
        .files
        .stage(
            stream::iter([Ok::<_, Infallible>(Bytes::from_static(body))]),
            1024,
            Some(body.len() as u64),
            service.space.clone(),
            Durability::Durable,
            StoredEncoding::Identity,
        )
        .await
        .unwrap()
    {
        crate::storage::local::StageOutcome::Ready(staged) => staged,
        crate::storage::local::StageOutcome::Rejected(_) => panic!("expected admission"),
    };
    let publication = service
        .files
        .publish(artifact, staged, Durability::Durable, true)
        .await
        .unwrap();
    match publication {
        crate::storage::local::FilePublication::Created(reservation)
        | crate::storage::local::FilePublication::Existing(reservation) => {
            reservation.commit(body.len() as u64);
        }
    }
    drop(stripe);

    // The reader must recover the republished artifact and leave metadata intact.
    let mut located = reader
        .await
        .unwrap()
        .expect("republished artifact should be found under stripe");
    let mut read = Vec::new();
    located.file.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, body);
    assert!(service.metadata.artifact(artifact).await.unwrap().is_some());
}

#[tokio::test]
async fn durable_identity_publish_promotes_best_effort_zstd_and_removes_superseded_file() {
    let directory = TempDir::new().unwrap();
    let service = open_service(&directory).await;
    let body = b"compressible repeated build output ".repeat(32);
    let artifact = ArtifactId::from_digest(Digest::from_bytes(Sha256::digest(&body).into()));

    service
        .publish(PublishRequest {
            target: PublicationTarget::ContentAddressed { reference: None },
            content_type: None,
            stream: stream::iter([Ok::<_, Infallible>(Bytes::from(body.clone()))]),
            content_length: Some(body.len() as u64),
            durability: Durability::BestEffort,
            encoding: StoredEncoding::Zstd,
        })
        .await
        .unwrap();
    let before = service.metadata.artifact(artifact).await.unwrap().unwrap();
    assert_eq!(before.encoding, StoredEncoding::Zstd);
    assert!(!before.durable);
    assert!(
        service
            .files
            .exists(artifact, StoredEncoding::Zstd)
            .await
            .unwrap()
    );

    // A durable raw-artifact upload of the same digest must promote to Identity +
    // durable and remove the superseded `.zst` file.
    service
        .publish(PublishRequest {
            target: PublicationTarget::ById(artifact),
            content_type: Some("application/octet-stream".to_owned()),
            stream: stream::iter([Ok::<_, Infallible>(Bytes::from(body.clone()))]),
            content_length: Some(body.len() as u64),
            durability: Durability::Durable,
            encoding: StoredEncoding::Identity,
        })
        .await
        .unwrap();
    let after = service.metadata.artifact(artifact).await.unwrap().unwrap();
    assert_eq!(after.encoding, StoredEncoding::Identity);
    assert!(after.durable);
    assert!(
        service
            .files
            .exists(artifact, StoredEncoding::Identity)
            .await
            .unwrap()
    );
    assert!(
        !service
            .files
            .exists(artifact, StoredEncoding::Zstd)
            .await
            .unwrap()
    );

    let mut located = service.locate(artifact).await.unwrap().unwrap();
    let mut read = Vec::new();
    located.file.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, body);
}

#[tokio::test]
async fn orphan_file_on_disk_is_overwritten_when_metadata_is_absent() {
    let directory = TempDir::new().unwrap();
    let service = open_service(&directory).await;
    let body = b"valid raw artifact bytes";
    let artifact = ArtifactId::from_digest(Digest::from_bytes(Sha256::digest(body).into()));

    // Plant corrupt orphan bytes at the Identity path with no RocksDB metadata.
    let digest = artifact.digest().to_string();
    let orphan_path = directory
        .path()
        .join("artifacts")
        .join("sha256")
        .join(&digest[0..2])
        .join(&digest[2..4])
        .join(&digest);
    std::fs::create_dir_all(orphan_path.parent().unwrap()).unwrap();
    std::fs::write(&orphan_path, b"corrupt zstd garbage").unwrap();

    service
        .publish(PublishRequest {
            target: PublicationTarget::ById(artifact),
            content_type: None,
            stream: stream::iter([Ok::<_, Infallible>(Bytes::from_static(body))]),
            content_length: Some(body.len() as u64),
            durability: Durability::Durable,
            encoding: StoredEncoding::Identity,
        })
        .await
        .unwrap();

    let mut located = service.locate(artifact).await.unwrap().unwrap();
    let mut read = Vec::new();
    located.file.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, body);
}

#[tokio::test]
async fn degraded_space_ledger_does_not_evict_cached_artifacts() {
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ToggleSpace(AtomicBool);
    impl FreeSpace for ToggleSpace {
        fn free_bytes(&self) -> Option<u64> {
            if self.0.load(Ordering::SeqCst) {
                None
            } else {
                Some(1 << 40)
            }
        }
    }

    let directory = TempDir::new().unwrap();
    let metadata = RocksMetadata::open(directory.path().join("metadata"))
        .await
        .unwrap();
    let files = ArtifactFiles::open(directory.path().join("artifacts"), 64)
        .await
        .unwrap();
    let free = Arc::new(ToggleSpace(AtomicBool::new(false)));
    let space = SpaceLedger::open(
        Arc::clone(&free) as Arc<dyn FreeSpace>,
        SpacePolicy {
            low_watermark: 1024,
            high_watermark: 2048,
            emergency_headroom: 0,
        },
    )
    .await;
    let service = CacheService::new(CacheDependencies {
        metadata,
        files,
        policy: CachePolicy {
            max_upload_bytes: 1024 * 1024,
            expiry_seconds: 3600,
            bloom_bits: 1024,
            reclaim_candidate_limit: 64,
            reclaim_byte_limit: 1024 * 1024,
            orphan_scan_limit: 64,
        },
        space,
        clock: Arc::new(SystemClock),
        metrics: Arc::new(Metrics::new(16).unwrap()),
    });

    let artifact = publish_bytes(&service, b"keep me when statvfs fails").await;
    free.0.store(true, Ordering::SeqCst);

    let reclaimed = service.run_maintenance_once().await.unwrap();
    assert_eq!(reclaimed, 0);
    assert!(!service.is_reclaiming());
    assert!(service.locate(artifact).await.unwrap().is_some());
}
