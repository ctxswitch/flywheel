//! Concurrent stress tests exercising high-contention cache writes/reads,
//! cross-encoding promotion races, disk-pressure reclamation under active load,
//! package-proxy `SingleFlight` thundering herds, and router ring churn.
//!
//! Heavy scenarios are `#[ignore]`d so default `cargo test --workspace` stays
//! fast; run them with `make stress` or:
//! `cargo test --workspace --test stress -- --ignored --nocapture`.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode, header},
    routing::get,
};
use flywheel::{
    Flywheel,
    cache::FreeSpace,
    clock::{Clock, SystemClock},
    config::Config,
    testing::flywheel_space_snapshot,
};
use flywheel_router::{
    RouterOptions, ShardRouter,
    discovery::{Resolver, SrvRecord, SrvSnapshot},
};
use sha2::{Digest as _, Sha256};
use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;

struct AtomicClock(AtomicU64);

impl AtomicClock {
    fn new(start: u64) -> Self {
        Self(AtomicU64::new(start))
    }

    fn advance(&self, delta: u64) {
        self.0.fetch_add(delta, Ordering::SeqCst);
    }
}

impl Clock for AtomicClock {
    fn now(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

struct AtomicFreeSpace(AtomicU64);

impl AtomicFreeSpace {
    fn new(bytes: u64) -> Self {
        Self(AtomicU64::new(bytes))
    }

    fn set(&self, bytes: u64) {
        self.0.store(bytes, Ordering::SeqCst);
    }
}

impl FreeSpace for AtomicFreeSpace {
    fn free_bytes(&self) -> Option<u64> {
        Some(self.0.load(Ordering::SeqCst))
    }
}

fn make_payload(seed: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| {
            let mixed = (i.wrapping_mul(31) ^ seed.wrapping_mul(131)) >> 3;
            (mixed & 0xff) as u8
        })
        .collect()
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

async fn call_app(app: Router, request: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, body)
}

/// Fast concurrency smoke test that runs in default `cargo test --workspace`.
#[tokio::test]
async fn smoke_concurrent_cache_integrity_and_no_reservation_leak() {
    let dir = TempDir::new().unwrap();
    let flywheel = Arc::new(Flywheel::open(Config::new(dir.path())).await.unwrap());
    let app = flywheel.router();

    let payloads: Arc<Vec<(String, Vec<u8>)>> = Arc::new(
        (0..12)
            .map(|i| {
                let bytes = make_payload(i, 1024 + i * 512);
                (sha256_hex(&bytes), bytes)
            })
            .collect(),
    );

    let mut handles = Vec::new();
    for worker in 0..8usize {
        let app = app.clone();
        let payloads = Arc::clone(&payloads);
        handles.push(tokio::spawn(async move {
            for round in 0..16usize {
                let idx = (worker * 5 + round) % payloads.len();
                let (digest, expected) = &payloads[idx];
                let raw_path = format!("/artifacts/sha256/{digest}");
                let cache_path = format!("/build-cache/http/smoke-{idx}");

                let (st, _, _) = call_app(
                    app.clone(),
                    Request::put(&cache_path)
                        .body(Body::from(expected.clone()))
                        .unwrap(),
                )
                .await;
                assert_eq!(st, StatusCode::OK);

                let (st, _, _) = call_app(
                    app.clone(),
                    Request::put(&raw_path)
                        .body(Body::from(expected.clone()))
                        .unwrap(),
                )
                .await;
                assert!(
                    st == StatusCode::CREATED || st == StatusCode::NO_CONTENT,
                    "unexpected raw PUT status {st}"
                );

                let (st, _, body) = call_app(
                    app.clone(),
                    Request::get(&raw_path).body(Body::empty()).unwrap(),
                )
                .await;
                assert_eq!(st, StatusCode::OK);
                assert_eq!(&body, expected);

                let (st, _, body) = call_app(
                    app.clone(),
                    Request::get(&cache_path).body(Body::empty()).unwrap(),
                )
                .await;
                assert_eq!(st, StatusCode::OK);
                assert_eq!(&body, expected);
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    let (_, reserved, _) = flywheel_space_snapshot(&flywheel);
    assert_eq!(reserved, 0, "disk reservation leaked after concurrent load");
}

/// High-contention multi-task storm mixing raw durable artifacts, Zstd build-cache
/// entries, `Range` reads, `Accept-Encoding: zstd` reads, and reference rebindings.
#[tokio::test]
#[ignore]
async fn stress_concurrent_artifact_and_build_cache_storm() {
    let dir = TempDir::new().unwrap();
    let flywheel = Arc::new(Flywheel::open(Config::new(dir.path())).await.unwrap());
    let app = flywheel.router();

    let payloads: Arc<Vec<(String, Vec<u8>)>> = Arc::new(
        (0..48)
            .map(|i| {
                let bytes = make_payload(i + 100, 512 + (i % 16) * 2048);
                (sha256_hex(&bytes), bytes)
            })
            .collect(),
    );

    let mut handles = Vec::new();
    for worker in 0..32usize {
        let app = app.clone();
        let payloads = Arc::clone(&payloads);
        handles.push(tokio::spawn(async move {
            for step in 0..64usize {
                let idx = (worker * 17 + step * 7) % payloads.len();
                let (digest, expected) = &payloads[idx];
                let raw_path = format!("/artifacts/sha256/{digest}");
                let cache_path = format!("/build-cache/http/storm-key-{idx}");

                match (worker + step) % 5 {
                    0 => {
                        let (st, _, _) = call_app(
                            app.clone(),
                            Request::put(&raw_path)
                                .body(Body::from(expected.clone()))
                                .unwrap(),
                        )
                        .await;
                        assert!(
                            st == StatusCode::CREATED || st == StatusCode::NO_CONTENT,
                            "unexpected raw PUT status: {st}"
                        );
                    }
                    1 => {
                        let (st, _, _) = call_app(
                            app.clone(),
                            Request::put(&cache_path)
                                .body(Body::from(expected.clone()))
                                .unwrap(),
                        )
                        .await;
                        assert_eq!(st, StatusCode::OK);
                    }
                    2 => {
                        let (st, _, body) = call_app(
                            app.clone(),
                            Request::get(&raw_path).body(Body::empty()).unwrap(),
                        )
                        .await;
                        if st == StatusCode::OK {
                            assert_eq!(&body, expected, "raw artifact corruption");
                        } else {
                            assert_eq!(st, StatusCode::NOT_FOUND);
                        }
                    }
                    3 => {
                        let (st, headers, body) = call_app(
                            app.clone(),
                            Request::get(&cache_path)
                                .header(header::ACCEPT_ENCODING, "zstd")
                                .body(Body::empty())
                                .unwrap(),
                        )
                        .await;
                        if st == StatusCode::OK {
                            let is_zstd = headers
                                .get(header::CONTENT_ENCODING)
                                .and_then(|v| v.to_str().ok())
                                == Some("zstd");
                            if !is_zstd {
                                assert_eq!(&body, expected, "identity cache body mismatch");
                            } else {
                                assert!(!body.is_empty(), "empty zstd payload");
                            }
                        } else {
                            assert_eq!(st, StatusCode::NOT_FOUND);
                        }
                    }
                    _ => {
                        let binding =
                            serde_json::json!({ "algorithm": "sha256", "digest": digest })
                                .to_string();
                        let ref_path = format!("/references/storm-ref-{}", idx % 8);
                        let (st, _, _) = call_app(
                            app.clone(),
                            Request::put(&ref_path)
                                .header(header::CONTENT_TYPE, "application/json")
                                .body(Body::from(binding))
                                .unwrap(),
                        )
                        .await;
                        assert_eq!(st, StatusCode::NO_CONTENT);
                        let (st, _, body) = call_app(
                            app.clone(),
                            Request::get(&ref_path).body(Body::empty()).unwrap(),
                        )
                        .await;
                        assert_eq!(st, StatusCode::OK);
                        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        assert_eq!(parsed["algorithm"], "sha256");
                    }
                }
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    let (_, reserved, _) = flywheel_space_snapshot(&flywheel);
    assert_eq!(reserved, 0, "disk reservation leaked after storm");
}

/// Concurrent Zstd/BestEffort vs Identity/Durable promotion races on a small hot
/// set of shared digests, paired with identity, zstd, and `Range` readers.
#[tokio::test]
#[ignore]
async fn stress_cross_encoding_promotion_and_range_races() {
    let dir = TempDir::new().unwrap();
    let flywheel = Arc::new(Flywheel::open(Config::new(dir.path())).await.unwrap());
    let app = flywheel.router();

    let payloads: Arc<Vec<(String, Vec<u8>)>> = Arc::new(
        (0..8)
            .map(|i| {
                let bytes = make_payload(i + 500, 8192 + i * 1024);
                (sha256_hex(&bytes), bytes)
            })
            .collect(),
    );

    let mut handles = Vec::new();
    for worker in 0..24usize {
        let app = app.clone();
        let payloads = Arc::clone(&payloads);
        handles.push(tokio::spawn(async move {
            for round in 0..48usize {
                let idx = (worker + round) % payloads.len();
                let (digest, expected) = &payloads[idx];
                let raw_path = format!("/artifacts/sha256/{digest}");
                let cache_path = format!("/build-cache/http/promo-{idx}");

                match worker % 4 {
                    0 => {
                        let (st, _, _) = call_app(
                            app.clone(),
                            Request::put(&cache_path)
                                .body(Body::from(expected.clone()))
                                .unwrap(),
                        )
                        .await;
                        assert_eq!(st, StatusCode::OK);
                    }
                    1 => {
                        let (st, _, _) = call_app(
                            app.clone(),
                            Request::put(&raw_path)
                                .body(Body::from(expected.clone()))
                                .unwrap(),
                        )
                        .await;
                        assert!(
                            st == StatusCode::CREATED || st == StatusCode::NO_CONTENT,
                            "promotion PUT failed with {st}"
                        );
                    }
                    2 => {
                        let (st, _, body) = call_app(
                            app.clone(),
                            Request::get(&raw_path)
                                .header(header::RANGE, "bytes=100-600")
                                .body(Body::empty())
                                .unwrap(),
                        )
                        .await;
                        match st {
                            StatusCode::PARTIAL_CONTENT => {
                                assert_eq!(&body[..], &expected[100..=600]);
                            }
                            StatusCode::OK => {
                                // Still Zstd before promotion completes; full identity served.
                                assert_eq!(&body, expected);
                            }
                            StatusCode::NOT_FOUND => {}
                            other => panic!("unexpected range status {other}"),
                        }
                    }
                    _ => {
                        let (st, _, body) = call_app(
                            app.clone(),
                            Request::get(&raw_path).body(Body::empty()).unwrap(),
                        )
                        .await;
                        if st == StatusCode::OK {
                            assert_eq!(&body, expected);
                        } else {
                            assert_eq!(st, StatusCode::NOT_FOUND);
                        }
                    }
                }
            }
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    // After all promotion races settle, every digest must be Identity and serve 206.
    for (digest, expected) in payloads.iter() {
        let raw_path = format!("/artifacts/sha256/{digest}");
        let (st, _, body) = call_app(
            app.clone(),
            Request::get(&raw_path)
                .header(header::RANGE, "bytes=256-511")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::PARTIAL_CONTENT);
        assert_eq!(&body[..], &expected[256..=511]);
    }

    let (_, reserved, _) = flywheel_space_snapshot(&flywheel);
    assert_eq!(reserved, 0, "disk reservation leaked after promotion races");
}

/// Oscillating disk pressure + live `run_maintenance_burst` reclamation while
/// concurrent writers and readers hammer the cache.
#[tokio::test]
#[ignore]
async fn stress_disk_pressure_and_maintenance_burst_under_load() {
    let dir = TempDir::new().unwrap();
    let clock = Arc::new(AtomicClock::new(10_000));
    let free_space = Arc::new(AtomicFreeSpace::new(256 * 1024));

    let mut config = Config::new(dir.path());
    config.eviction.expiry_seconds = 5;
    config.storage.low_watermark_bytes = 64 * 1024;
    config.storage.high_watermark_bytes = 128 * 1024;
    config.storage.emergency_headroom_bytes = 8 * 1024;
    config.storage.reservation_extent_bytes = 4 * 1024;
    config.eviction.reclaim_byte_limit = 64 * 1024;

    let flywheel = Arc::new(
        Flywheel::open_with_space(config, clock.clone(), free_space.clone())
            .await
            .unwrap(),
    );
    let app = flywheel.router();

    let payloads: Arc<Vec<(String, Vec<u8>)>> = Arc::new(
        (0..40)
            .map(|i| {
                let bytes = make_payload(i + 900, 4096 + (i % 5) * 4096);
                (sha256_hex(&bytes), bytes)
            })
            .collect(),
    );

    let stop = Arc::new(AtomicBool::new(false));
    let cancel = CancellationToken::new();

    // Maintenance & oscillating free-space driver.
    let maint_task = {
        let flywheel = Arc::clone(&flywheel);
        let clock = Arc::clone(&clock);
        let free_space = Arc::clone(&free_space);
        let stop = Arc::clone(&stop);
        let cancel = cancel.clone();
        tokio::spawn(async move {
            let mut cycle = 0u64;
            while !stop.load(Ordering::Relaxed) {
                clock.advance(2);
                // Alternate between tight pressure and recovered headroom.
                let space = match cycle % 4 {
                    0 => 24 * 1024,  // tight: triggers 507/bypass + Reclaiming
                    1 => 48 * 1024,  // below low watermark
                    2 => 192 * 1024, // above high watermark
                    _ => 512 * 1024, // spacious
                };
                free_space.set(space);
                flywheel.run_maintenance_burst(&cancel).await;
                cycle += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };

    let raw_507s = Arc::new(AtomicUsize::new(0));
    let mut workers = Vec::new();
    for worker in 0..16usize {
        let app = app.clone();
        let payloads = Arc::clone(&payloads);
        let raw_507s = Arc::clone(&raw_507s);
        workers.push(tokio::spawn(async move {
            for step in 0..50usize {
                let idx = (worker * 11 + step * 3) % payloads.len();
                let (digest, expected) = &payloads[idx];
                let raw_path = format!("/artifacts/sha256/{digest}");
                let cache_path = format!("/build-cache/http/pressure-{idx}");

                if worker % 3 == 0 {
                    let (st, _, _) = call_app(
                        app.clone(),
                        Request::put(&raw_path)
                            .body(Body::from(expected.clone()))
                            .unwrap(),
                    )
                    .await;
                    if st == StatusCode::INSUFFICIENT_STORAGE {
                        raw_507s.fetch_add(1, Ordering::Relaxed);
                    } else {
                        assert!(
                            st == StatusCode::CREATED || st == StatusCode::NO_CONTENT,
                            "unexpected raw PUT under pressure: {st}"
                        );
                    }
                } else if worker % 3 == 1 {
                    let (st, _, _) = call_app(
                        app.clone(),
                        Request::put(&cache_path)
                            .body(Body::from(expected.clone()))
                            .unwrap(),
                    )
                    .await;
                    assert_eq!(st, StatusCode::OK, "build cache must bypass with 200");
                } else {
                    let (st, _, body) = call_app(
                        app.clone(),
                        Request::get(&raw_path).body(Body::empty()).unwrap(),
                    )
                    .await;
                    match st {
                        StatusCode::OK => {
                            assert_eq!(&body, expected, "corrupt body under eviction")
                        }
                        StatusCode::NOT_FOUND => {}
                        other => panic!("unexpected GET status under pressure: {other}"),
                    }
                }
            }
        }));
    }

    for worker in workers {
        worker.await.unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    cancel.cancel();
    maint_task.await.unwrap();

    // Restore space and verify the ledger is completely balanced.
    free_space.set(1 << 30);
    let _ = flywheel.run_maintenance_once().await.unwrap();
    let (_, reserved, _) = flywheel_space_snapshot(&flywheel);
    assert_eq!(
        reserved, 0,
        "disk reservation leaked under oscillating pressure"
    );
}

/// 64-way `SingleFlight` thundering herd against a slow upstream for both Go
/// immutable downloads and Python PEP 503/691 metadata negotiation.
#[tokio::test]
#[ignore]
async fn stress_proxy_single_flight_thundering_herd() {
    let go_hits = Arc::new(AtomicUsize::new(0));
    let py_hits = Arc::new(AtomicUsize::new(0));
    let go_payload: Arc<Vec<u8>> = Arc::new(make_payload(777, 16 * 1024));
    let py_html = Arc::new(
        "<!DOCTYPE html><html><body><a href=\"https://files.pythonhosted.org/packages/demo-1.0.0.whl\">demo</a></body></html>"
            .to_owned(),
    );
    let py_json = Arc::new(
        serde_json::json!({
            "meta": { "api-version": "1.1" },
            "name": "demo",
            "files": [{
                "filename": "demo-1.0.0.whl",
                "url": "https://files.pythonhosted.org/packages/demo-1.0.0.whl"
            }]
        })
        .to_string(),
    );

    let upstream = Router::new()
        .route(
            "/go/example.com/mod/@v/v1.0.0.zip",
            get({
                let hits = Arc::clone(&go_hits);
                let body = Arc::clone(&go_payload);
                move || {
                    let hits = Arc::clone(&hits);
                    let body = Arc::clone(&body);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/zip")],
                            (*body).clone(),
                        )
                    }
                }
            }),
        )
        .route(
            "/pypi/simple/demo/",
            get({
                let hits = Arc::clone(&py_hits);
                let py_html = Arc::clone(&py_html);
                let py_json = Arc::clone(&py_json);
                move |headers: HeaderMap| {
                    let hits = Arc::clone(&hits);
                    let py_html = Arc::clone(&py_html);
                    let py_json = Arc::clone(&py_json);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        let accept = headers
                            .get(header::ACCEPT)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if accept.contains("json") {
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "application/vnd.pypi.simple.v1+json")],
                                (*py_json).clone(),
                            )
                        } else {
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                                (*py_html).clone(),
                            )
                        }
                    }
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = listener.local_addr().unwrap();
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });

    let dir = TempDir::new().unwrap();
    let mut config = Config::new(dir.path());
    config.proxy.upstreams.go = format!("http://{upstream_addr}/go/");
    config.proxy.upstreams.python = format!("http://{upstream_addr}/pypi/simple/");
    config.proxy.public_url = Some("http://flywheel.test".to_owned());

    let flywheel = Arc::new(Flywheel::open(config).await.unwrap());
    let app = flywheel.router();

    // 64 concurrent cold Go module zip requests must coalesce into 1 upstream fetch.
    let mut go_tasks = Vec::new();
    for _ in 0..64 {
        let app = app.clone();
        let expected = Arc::clone(&go_payload);
        go_tasks.push(tokio::spawn(async move {
            let (st, _, body) = call_app(
                app,
                Request::get("/proxy/go/example.com/mod/@v/v1.0.0.zip")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
            assert_eq!(st, StatusCode::OK);
            assert_eq!(&body, expected.as_ref());
        }));
    }
    for task in go_tasks {
        task.await.unwrap();
    }
    assert_eq!(
        go_hits.load(Ordering::SeqCst),
        1,
        "SingleFlight failed to coalesce 64 concurrent Go requests"
    );

    // 64 concurrent Python requests (32 HTML + 32 JSON) must coalesce into 2 upstream fetches.
    let mut py_tasks = Vec::new();
    for i in 0..64 {
        let app = app.clone();
        py_tasks.push(tokio::spawn(async move {
            let want_json = i % 2 == 0;
            let accept = if want_json {
                "application/vnd.pypi.simple.v1+json"
            } else {
                "text/html"
            };
            let (st, _, body) = call_app(
                app,
                Request::get("/proxy/python/simple/demo/")
                    .header(header::ACCEPT, accept)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
            assert_eq!(st, StatusCode::OK);
            let text = String::from_utf8(body).unwrap();
            assert!(
                text.contains("http://flywheel.test/proxy/python/files/"),
                "rewritten download link missing"
            );
        }));
    }
    for task in py_tasks {
        task.await.unwrap();
    }
    assert_eq!(
        py_hits.load(Ordering::SeqCst),
        2,
        "SingleFlight failed to coalesce HTML/JSON Python variants"
    );

    let (_, reserved, _) = flywheel_space_snapshot(&flywheel);
    assert_eq!(reserved, 0);
    upstream_task.abort();
}

struct ChaosBackend {
    address: SocketAddr,
    task: tokio::task::JoinHandle<()>,
    _dir: TempDir,
}

impl ChaosBackend {
    async fn spawn() -> Self {
        let dir = TempDir::new().unwrap();
        let flywheel = Flywheel::open(Config::new(dir.path())).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = flywheel.router();
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            address,
            task,
            _dir: dir,
        }
    }

    async fn kill(&self) {
        self.task.abort();
        while tokio::net::TcpStream::connect(self.address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

#[derive(Default)]
struct ChaosResolver {
    members: Mutex<Vec<(String, SocketAddr)>>,
}

impl ChaosResolver {
    fn set(&self, members: Vec<(String, SocketAddr)>) {
        *self.members.lock().unwrap() = members;
    }
}

#[async_trait::async_trait]
impl Resolver for ChaosResolver {
    async fn srv(&self, _name: &str) -> anyhow::Result<SrvSnapshot> {
        Ok(SrvSnapshot {
            records: self
                .members
                .lock()
                .unwrap()
                .iter()
                .map(|(id, addr)| SrvRecord {
                    target: id.clone(),
                    port: addr.port(),
                })
                .collect(),
            ttl: Duration::from_secs(5),
        })
    }

    async fn ips(&self, target: &str) -> anyhow::Result<Vec<IpAddr>> {
        self.members
            .lock()
            .unwrap()
            .iter()
            .find(|(id, _)| id == target)
            .map(|(_, addr)| vec![addr.ip()])
            .ok_or_else(|| anyhow::anyhow!("unknown target {target}"))
    }
}

/// Real-TCP router forwarding storm under live ring membership churn, shard
/// death, twemproxy ejection, and shard recovery.
#[tokio::test]
#[ignore]
async fn stress_router_ring_churn_and_ejection_storm() {
    let b0 = ChaosBackend::spawn().await;
    let b1 = ChaosBackend::spawn().await;
    let b2 = ChaosBackend::spawn().await;
    let b3 = ChaosBackend::spawn().await;
    let b0_replacement = ChaosBackend::spawn().await;

    let initial = vec![
        ("flywheel-0.shards.stress.svc".to_owned(), b0.address),
        ("flywheel-1.shards.stress.svc".to_owned(), b1.address),
        ("flywheel-2.shards.stress.svc".to_owned(), b2.address),
        ("flywheel-3.shards.stress.svc".to_owned(), b3.address),
    ];
    let resolver = Arc::new(ChaosResolver::default());
    resolver.set(initial.clone());

    let shard_router = ShardRouter::new(
        RouterOptions {
            srv: "_flywheel._tcp.stress.svc".to_owned(),
            refresh_max: Duration::from_secs(5),
            failure_limit: 2,
            retry_timeout: Duration::from_secs(1),
            connect_timeout: Duration::from_secs(1),
            idle_read_timeout: Duration::from_secs(5),
        },
        Arc::clone(&resolver) as Arc<dyn Resolver>,
        Arc::new(SystemClock),
    )
    .unwrap();
    shard_router.refresh_once().await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_addr = listener.local_addr().unwrap();
    let app = shard_router.router();
    let router_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let base = format!("http://{router_addr}");

    let stop = Arc::new(AtomicBool::new(false));

    // Chaos driver: churns ring membership, kills shard 0 to trigger ejection,
    // then swaps in replacement shard 0.
    let chaos_task = {
        let resolver = Arc::clone(&resolver);
        let shard_router = shard_router.clone();
        let stop = Arc::clone(&stop);
        let addrs = [
            b0.address,
            b1.address,
            b2.address,
            b3.address,
            b0_replacement.address,
        ];
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            b0.kill().await;
            // Let workers hit dead b0 and eject it.
            tokio::time::sleep(Duration::from_millis(80)).await;
            let mut step = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let snapshot = match step % 3 {
                    0 => vec![
                        ("flywheel-1.shards.stress.svc".to_owned(), addrs[1]),
                        ("flywheel-2.shards.stress.svc".to_owned(), addrs[2]),
                        ("flywheel-3.shards.stress.svc".to_owned(), addrs[3]),
                    ],
                    1 => vec![
                        ("flywheel-0.shards.stress.svc".to_owned(), addrs[4]),
                        ("flywheel-1.shards.stress.svc".to_owned(), addrs[1]),
                        ("flywheel-2.shards.stress.svc".to_owned(), addrs[2]),
                        ("flywheel-3.shards.stress.svc".to_owned(), addrs[3]),
                    ],
                    _ => vec![
                        ("flywheel-0.shards.stress.svc".to_owned(), addrs[4]),
                        ("flywheel-2.shards.stress.svc".to_owned(), addrs[2]),
                    ],
                };
                resolver.set(snapshot);
                shard_router.refresh_once().await.unwrap();
                step += 1;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            // Converge on 4 healthy shards at the end.
            resolver.set(vec![
                ("flywheel-0.shards.stress.svc".to_owned(), addrs[4]),
                ("flywheel-1.shards.stress.svc".to_owned(), addrs[1]),
                ("flywheel-2.shards.stress.svc".to_owned(), addrs[2]),
                ("flywheel-3.shards.stress.svc".to_owned(), addrs[3]),
            ]);
            shard_router.refresh_once().await.unwrap();
        })
    };

    let client = reqwest::Client::builder().no_zstd().build().unwrap();
    let mut workers = Vec::new();
    for worker in 0..16usize {
        let client = client.clone();
        let base = base.clone();
        workers.push(tokio::spawn(async move {
            for step in 0..32usize {
                let key = format!("churn-w{worker}-k{}", step % 8);
                let payload = make_payload(worker * 100 + (step % 8), 2048);
                let put = client
                    .put(format!("{base}/build-cache/http/{key}"))
                    .body(payload.clone())
                    .send()
                    .await
                    .unwrap();
                assert_eq!(
                    put.status(),
                    reqwest::StatusCode::OK,
                    "build-cache PUT must always fail open with 200"
                );

                let get = client
                    .get(format!("{base}/build-cache/http/{key}"))
                    .send()
                    .await
                    .unwrap();
                match get.status() {
                    reqwest::StatusCode::OK => {
                        let body = get.bytes().await.unwrap();
                        assert_eq!(body.as_ref(), payload.as_slice(), "corrupt routed payload");
                    }
                    reqwest::StatusCode::NOT_FOUND => {}
                    other => panic!("unexpected build-cache GET status during churn: {other}"),
                }

                let digest = sha256_hex(&payload);
                let art_put = client
                    .put(format!("{base}/artifacts/sha256/{digest}"))
                    .body(payload.clone())
                    .send()
                    .await
                    .unwrap();
                assert!(
                    matches!(
                        art_put.status(),
                        reqwest::StatusCode::CREATED
                            | reqwest::StatusCode::NO_CONTENT
                            | reqwest::StatusCode::BAD_GATEWAY
                            | reqwest::StatusCode::SERVICE_UNAVAILABLE
                    ),
                    "unexpected raw PUT status during churn: {}",
                    art_put.status()
                );
            }
        }));
    }

    for worker in workers {
        worker.await.unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    chaos_task.await.unwrap();

    // After convergence on 4 healthy shards, fresh traffic succeeds deterministically.
    for i in 0..16 {
        let body = make_payload(9000 + i, 1024);
        let key = format!("post-churn-{i}");
        let put = client
            .put(format!("{base}/build-cache/http/{key}"))
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), reqwest::StatusCode::OK);
        let get = client
            .get(format!("{base}/build-cache/http/{key}"))
            .send()
            .await
            .unwrap();
        assert_eq!(get.status(), reqwest::StatusCode::OK);
        assert_eq!(get.bytes().await.unwrap().as_ref(), body.as_slice());
    }

    router_task.abort();
    b1.task.abort();
    b2.task.abort();
    b3.task.abort();
    b0_replacement.task.abort();
}
