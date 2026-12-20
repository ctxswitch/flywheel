//! Concurrency, mixed read/write, upstream-latency, and router-hop tail-latency
//! benchmark harness (`p50`, `p95`, `p99`, `max`, `req/s`, upstream coalescing).
//!
//! Run directly with:
//!   cargo bench -p flywheel --bench latency_load -- --json target/latency_load.json
//!
//! Supports `--test` for fast smoke verification under `cargo test --workspace --all-targets`.

use axum::{
    Router,
    extract::Path,
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use flywheel::{
    Flywheel,
    cache::FreeSpace,
    clock::{Clock, SystemClock},
    config::Config,
};
use flywheel_router::{
    RouterOptions, ShardRouter,
    discovery::{Resolver, SrvRecord, SrvSnapshot},
};
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::net::TcpListener;

const PAYLOAD_BYTES: usize = 65_536;

#[derive(Clone, Debug, Serialize)]
struct LatencyRecord {
    name: String,
    category: String,
    concurrency: usize,
    injected_latency_ms: u64,
    requests: usize,
    upstream_hits: Option<usize>,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    throughput_rps: f64,
    throughput_mib_s: Option<f64>,
}

struct BenchClock(AtomicU64);

impl BenchClock {
    fn new(start: u64) -> Self {
        Self(AtomicU64::new(start))
    }

    fn advance(&self, delta: u64) {
        self.0.fetch_add(delta, Ordering::SeqCst);
    }
}

impl Clock for BenchClock {
    fn now(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

struct PlentySpace;

impl FreeSpace for PlentySpace {
    fn free_bytes(&self) -> Option<u64> {
        Some(1 << 40)
    }
}

struct StaticResolver {
    members: Vec<(String, SocketAddr)>,
}

#[async_trait::async_trait]
impl Resolver for StaticResolver {
    async fn srv(&self, _name: &str) -> anyhow::Result<SrvSnapshot> {
        Ok(SrvSnapshot {
            records: self
                .members
                .iter()
                .map(|(id, addr)| SrvRecord {
                    target: id.clone(),
                    port: addr.port(),
                })
                .collect(),
            ttl: Duration::from_secs(60),
        })
    }

    async fn ips(&self, target: &str) -> anyhow::Result<Vec<IpAddr>> {
        self.members
            .iter()
            .find(|(id, _)| id == target)
            .map(|(_, addr)| vec![addr.ip()])
            .ok_or_else(|| anyhow::anyhow!("unknown target {target}"))
    }
}

fn make_payload(seed: u64) -> Vec<u8> {
    let mut buf: Vec<u8> = (0..PAYLOAD_BYTES)
        .map(|i| ((i / 16) ^ (i % 7)) as u8)
        .collect();
    buf[..8].copy_from_slice(&seed.to_le_bytes());
    buf
}

fn percentile_ms(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = ((pct / 100.0) * (sorted_ns.len() - 1) as f64).round() as usize;
    let ns = sorted_ns[idx.min(sorted_ns.len() - 1)];
    round3(ns as f64 / 1_000_000.0)
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

struct ScenarioMeta<'a> {
    name: String,
    category: &'a str,
    concurrency: usize,
    injected_latency_ms: u64,
    upstream_hits: Option<usize>,
    bytes_per_req: Option<usize>,
}

fn summarize(meta: ScenarioMeta<'_>, mut samples_ns: Vec<u64>, elapsed: Duration) -> LatencyRecord {
    samples_ns.sort_unstable();
    let count = samples_ns.len();
    let secs = elapsed.as_secs_f64().max(1e-9);
    let rps = count as f64 / secs;
    let mib_s = meta
        .bytes_per_req
        .map(|b| round1((count as f64 * b as f64) / (1024.0 * 1024.0) / secs));
    LatencyRecord {
        name: meta.name,
        category: meta.category.to_owned(),
        concurrency: meta.concurrency,
        injected_latency_ms: meta.injected_latency_ms,
        requests: count,
        upstream_hits: meta.upstream_hits,
        p50_ms: percentile_ms(&samples_ns, 50.0),
        p95_ms: percentile_ms(&samples_ns, 95.0),
        p99_ms: percentile_ms(&samples_ns, 99.0),
        max_ms: percentile_ms(&samples_ns, 100.0),
        throughput_rps: round1(rps),
        throughput_mib_s: mib_s,
    }
}

async fn spawn_flywheel_server(
    config: Config,
    clock: Arc<dyn Clock>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let flywheel = Flywheel::open_with_space(config, clock, Arc::new(PlentySpace))
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = flywheel.router();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, task)
}

/// Mixed read/write concurrency scaling (70% read / 30% write across raw
/// durable artifacts and Zstd build-cache entries).
async fn run_mixed_rw_suite(smoke: bool) -> Vec<LatencyRecord> {
    let dir = TempDir::new().unwrap();
    let (addr, server_task) =
        spawn_flywheel_server(Config::new(dir.path()), Arc::new(SystemClock)).await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::builder().no_zstd().build().unwrap();

    // Seed 16 durable raw artifacts and 16 Zstd build-cache keys.
    let mut seeded_raw = Vec::new();
    for i in 0..16u64 {
        let body = make_payload(10_000 + i);
        let digest = hex::encode(Sha256::digest(&body));
        let put_raw = client
            .put(format!("{base}/artifacts/sha256/{digest}"))
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put_raw.status(), reqwest::StatusCode::CREATED);
        seeded_raw.push(digest);

        let put_cache = client
            .put(format!("{base}/build-cache/http/seed-{i}"))
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(put_cache.status(), reqwest::StatusCode::OK);
    }
    let seeded_raw = Arc::new(seeded_raw);
    let write_seq = Arc::new(AtomicU64::new(100_000));

    let levels: &[(usize, usize)] = if smoke {
        &[(4, 4)]
    } else {
        &[(1, 80), (8, 25), (32, 10)]
    };

    let mut records = Vec::new();
    for &(concurrency, per_worker) in levels {
        let read_samples = Arc::new(Mutex::new(Vec::<u64>::new()));
        let write_samples = Arc::new(Mutex::new(Vec::<u64>::new()));
        let all_samples = Arc::new(Mutex::new(Vec::<u64>::new()));

        let started = Instant::now();
        let mut handles = Vec::with_capacity(concurrency);
        for worker in 0..concurrency {
            let client = client.clone();
            let base = base.clone();
            let seeded_raw = Arc::clone(&seeded_raw);
            let write_seq = Arc::clone(&write_seq);
            let read_samples = Arc::clone(&read_samples);
            let write_samples = Arc::clone(&write_samples);
            let all_samples = Arc::clone(&all_samples);
            handles.push(tokio::spawn(async move {
                let mut local_reads = Vec::new();
                let mut local_writes = Vec::new();
                for step in 0..per_worker {
                    let slot = (worker * 7 + step) % 10;
                    if slot < 7 {
                        // 70% reads (alternating Identity raw and Zstd build-cache).
                        let url = if slot % 2 == 0 {
                            let digest = &seeded_raw[(worker + step) % seeded_raw.len()];
                            format!("{base}/artifacts/sha256/{digest}")
                        } else {
                            format!("{base}/build-cache/http/seed-{}", (worker + step) % 16)
                        };
                        let t0 = Instant::now();
                        let resp = client.get(&url).send().await.unwrap();
                        assert_eq!(resp.status(), reqwest::StatusCode::OK);
                        let bytes = resp.bytes().await.unwrap();
                        assert_eq!(bytes.len(), PAYLOAD_BYTES);
                        local_reads.push(t0.elapsed().as_nanos() as u64);
                    } else {
                        // 30% writes (alternating durable raw PUT and Zstd build-cache PUT).
                        let seq = write_seq.fetch_add(1, Ordering::Relaxed);
                        let body = make_payload(seq);
                        if slot == 7 {
                            let digest = hex::encode(Sha256::digest(&body));
                            let url = format!("{base}/artifacts/sha256/{digest}");
                            let t0 = Instant::now();
                            let resp = client.put(&url).body(body).send().await.unwrap();
                            assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
                            local_writes.push(t0.elapsed().as_nanos() as u64);
                        } else {
                            let url = format!("{base}/build-cache/http/w-{seq}");
                            let t0 = Instant::now();
                            let resp = client.put(&url).body(body).send().await.unwrap();
                            assert_eq!(resp.status(), reqwest::StatusCode::OK);
                            local_writes.push(t0.elapsed().as_nanos() as u64);
                        }
                    }
                }
                all_samples.lock().unwrap().extend_from_slice(&local_reads);
                all_samples.lock().unwrap().extend_from_slice(&local_writes);
                read_samples.lock().unwrap().extend_from_slice(&local_reads);
                write_samples
                    .lock()
                    .unwrap()
                    .extend_from_slice(&local_writes);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        let elapsed = started.elapsed();

        let all = std::mem::take(&mut *all_samples.lock().unwrap());
        let reads = std::mem::take(&mut *read_samples.lock().unwrap());
        let writes = std::mem::take(&mut *write_samples.lock().unwrap());

        records.push(summarize(
            ScenarioMeta {
                name: format!("mixed_rw/c{concurrency}_all"),
                category: "mixed_rw",
                concurrency,
                injected_latency_ms: 0,
                upstream_hits: None,
                bytes_per_req: Some(PAYLOAD_BYTES),
            },
            all,
            elapsed,
        ));
        records.push(summarize(
            ScenarioMeta {
                name: format!("mixed_rw/c{concurrency}_read"),
                category: "mixed_rw",
                concurrency,
                injected_latency_ms: 0,
                upstream_hits: None,
                bytes_per_req: Some(PAYLOAD_BYTES),
            },
            reads,
            elapsed,
        ));
        records.push(summarize(
            ScenarioMeta {
                name: format!("mixed_rw/c{concurrency}_write"),
                category: "mixed_rw",
                concurrency,
                injected_latency_ms: 0,
                upstream_hits: None,
                bytes_per_req: Some(PAYLOAD_BYTES),
            },
            writes,
            elapsed,
        ));
    }

    server_task.abort();
    records
}

/// Injected upstream latency matrix (0 ms, 25 ms, 100 ms RTT):
/// cold miss vs warm hit vs 32-way SingleFlight herd vs conditional 304 revalidation.
async fn run_upstream_latency_suite(smoke: bool) -> Vec<LatencyRecord> {
    let delay_ms = Arc::new(AtomicU64::new(0));
    let hits = Arc::new(AtomicUsize::new(0));
    let base_zip = Arc::new(make_payload(42));
    let html_body = Arc::new(
        "<!DOCTYPE html><html><body><a href=\"https://files.pythonhosted.org/packages/demo-1.0.0.whl\">demo</a></body></html>"
            .to_owned(),
    );

    let upstream = Router::new()
        .route(
            "/go/example.com/lat/@v/{ver}",
            get({
                let delay_ms = Arc::clone(&delay_ms);
                let hits = Arc::clone(&hits);
                let base_zip = Arc::clone(&base_zip);
                move |Path(ver): Path<String>| {
                    let delay_ms = Arc::clone(&delay_ms);
                    let hits = Arc::clone(&hits);
                    let base_zip = Arc::clone(&base_zip);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let ms = delay_ms.load(Ordering::SeqCst);
                        if ms > 0 {
                            tokio::time::sleep(Duration::from_millis(ms)).await;
                        }
                        let mut body = (*base_zip).clone();
                        let tag = ver.as_bytes();
                        let n = tag.len().min(64);
                        body[..n].copy_from_slice(&tag[..n]);
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/zip")],
                            body,
                        )
                    }
                }
            }),
        )
        .route(
            "/pypi/simple/{pkg}/",
            get({
                let delay_ms = Arc::clone(&delay_ms);
                let hits = Arc::clone(&hits);
                let html_body = Arc::clone(&html_body);
                move |headers: HeaderMap| {
                    let delay_ms = Arc::clone(&delay_ms);
                    let hits = Arc::clone(&hits);
                    let html_body = Arc::clone(&html_body);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let ms = delay_ms.load(Ordering::SeqCst);
                        if ms > 0 {
                            tokio::time::sleep(Duration::from_millis(ms)).await;
                        }
                        if headers
                            .get(header::IF_NONE_MATCH)
                            .and_then(|v| v.to_str().ok())
                            == Some("\"lat-v1\"")
                        {
                            return (StatusCode::NOT_MODIFIED, [(header::ETAG, "\"lat-v1\"")])
                                .into_response();
                        }
                        (
                            StatusCode::OK,
                            [
                                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                                (header::ETAG, "\"lat-v1\""),
                            ],
                            (*html_body).clone(),
                        )
                            .into_response()
                    }
                }
            }),
        );

    let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let up_task = tokio::spawn(async move {
        let _ = axum::serve(up_listener, upstream).await;
    });

    let dir = TempDir::new().unwrap();
    let clock = Arc::new(BenchClock::new(10_000));
    let mut config = Config::new(dir.path());
    config.proxy.upstreams.go = format!("http://{up_addr}/go/");
    config.proxy.upstreams.python = format!("http://{up_addr}/pypi/simple/");
    config.proxy.public_url = Some("http://flywheel.bench".to_owned());
    config.proxy.revalidation_seconds = 10;

    let (fw_addr, fw_task) =
        spawn_flywheel_server(config, Arc::clone(&clock) as Arc<dyn Clock>).await;
    let base = format!("http://{fw_addr}");
    let client = reqwest::Client::builder().no_zstd().build().unwrap();

    // Prime one warm Python project page for conditional 304 revalidation.
    let resp = client
        .get(format!("{base}/proxy/python/simple/reval/"))
        .header(header::ACCEPT, "text/html")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let _ = resp.bytes().await.unwrap();

    let rtts: &[u64] = if smoke { &[0] } else { &[0, 25, 100] };
    let cold_iters = if smoke { 2 } else { 10 };
    let warm_iters = if smoke { 4 } else { 40 };
    let herd_size = if smoke { 8 } else { 32 };
    let reval_iters = if smoke { 2 } else { 10 };

    let mut records = Vec::new();
    for &rtt in rtts {
        delay_ms.store(rtt, Ordering::SeqCst);

        // Cold miss: unique Go 64 KiB zip -> upstream fetch + store + serve.
        hits.store(0, Ordering::SeqCst);
        let mut samples = Vec::with_capacity(cold_iters);
        let started = Instant::now();
        for i in 0..cold_iters {
            let t0 = Instant::now();
            let resp = client
                .get(format!(
                    "{base}/proxy/go/example.com/lat/@v/cold-{rtt}-{i}.zip"
                ))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let body = resp.bytes().await.unwrap();
            assert_eq!(body.len(), PAYLOAD_BYTES);
            samples.push(t0.elapsed().as_nanos() as u64);
        }
        records.push(summarize(
            ScenarioMeta {
                name: format!("upstream_latency/{rtt}ms_cold_miss_64k"),
                category: "upstream_latency",
                concurrency: 1,
                injected_latency_ms: rtt,
                upstream_hits: Some(hits.load(Ordering::SeqCst)),
                bytes_per_req: Some(PAYLOAD_BYTES),
            },
            samples,
            started.elapsed(),
        ));

        // Warm hit: prime once for this RTT, then verify repeated hits never contact upstream.
        let warm_url = format!("{base}/proxy/go/example.com/lat/@v/warm-{rtt}.zip");
        let prime = client.get(&warm_url).send().await.unwrap();
        assert_eq!(prime.status(), reqwest::StatusCode::OK);
        let _ = prime.bytes().await.unwrap();

        hits.store(0, Ordering::SeqCst);
        let mut samples = Vec::with_capacity(warm_iters);
        let started = Instant::now();
        for _ in 0..warm_iters {
            let t0 = Instant::now();
            let resp = client.get(&warm_url).send().await.unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let body = resp.bytes().await.unwrap();
            assert_eq!(body.len(), PAYLOAD_BYTES);
            samples.push(t0.elapsed().as_nanos() as u64);
        }
        let warm_hits = hits.load(Ordering::SeqCst);
        assert_eq!(warm_hits, 0, "warm cache hit must not contact upstream");
        records.push(summarize(
            ScenarioMeta {
                name: format!("upstream_latency/{rtt}ms_warm_hit_64k"),
                category: "upstream_latency",
                concurrency: 1,
                injected_latency_ms: rtt,
                upstream_hits: Some(warm_hits),
                bytes_per_req: Some(PAYLOAD_BYTES),
            },
            samples,
            started.elapsed(),
        ));

        // SingleFlight thundering herd: 32 concurrent clients on one cold key -> 1 upstream hit.
        hits.store(0, Ordering::SeqCst);
        let started = Instant::now();
        let mut tasks = Vec::with_capacity(herd_size);
        for _ in 0..herd_size {
            let client = client.clone();
            let url = format!("{base}/proxy/go/example.com/lat/@v/herd-{rtt}.zip");
            tasks.push(tokio::spawn(async move {
                let t0 = Instant::now();
                let resp = client.get(&url).send().await.unwrap();
                assert_eq!(resp.status(), reqwest::StatusCode::OK);
                let body = resp.bytes().await.unwrap();
                assert_eq!(body.len(), PAYLOAD_BYTES);
                t0.elapsed().as_nanos() as u64
            }));
        }
        let mut samples = Vec::with_capacity(herd_size);
        for t in tasks {
            samples.push(t.await.unwrap());
        }
        let herd_hits = hits.load(Ordering::SeqCst);
        assert_eq!(herd_hits, 1, "SingleFlight must coalesce herd to 1 hit");
        records.push(summarize(
            ScenarioMeta {
                name: format!("upstream_latency/{rtt}ms_singleflight_herd_{herd_size}"),
                category: "upstream_latency",
                concurrency: herd_size,
                injected_latency_ms: rtt,
                upstream_hits: Some(herd_hits),
                bytes_per_req: Some(PAYLOAD_BYTES),
            },
            samples,
            started.elapsed(),
        ));

        // Conditional 304 revalidation under upstream RTT.
        hits.store(0, Ordering::SeqCst);
        let mut samples = Vec::with_capacity(reval_iters);
        let started = Instant::now();
        for _ in 0..reval_iters {
            clock.advance(20);
            let t0 = Instant::now();
            let resp = client
                .get(format!("{base}/proxy/python/simple/reval/"))
                .header(header::ACCEPT, "text/html")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let _ = resp.bytes().await.unwrap();
            samples.push(t0.elapsed().as_nanos() as u64);
        }
        records.push(summarize(
            ScenarioMeta {
                name: format!("upstream_latency/{rtt}ms_revalidate_304"),
                category: "upstream_latency",
                concurrency: 1,
                injected_latency_ms: rtt,
                upstream_hits: Some(hits.load(Ordering::SeqCst)),
                bytes_per_req: None,
            },
            samples,
            started.elapsed(),
        ));
    }

    fw_task.abort();
    up_task.abort();
    records
}

/// Real-TCP router forwarding overhead: direct shard vs ShardRouter -> 3 shards.
async fn run_router_hop_suite(smoke: bool) -> Vec<LatencyRecord> {
    let mut dirs = Vec::new();
    let mut tasks = Vec::new();
    let mut members = Vec::new();
    for i in 0..3usize {
        let dir = TempDir::new().unwrap();
        let (addr, task) =
            spawn_flywheel_server(Config::new(dir.path()), Arc::new(SystemClock)).await;
        dirs.push(dir);
        tasks.push(task);
        members.push((format!("flywheel-{i}.shards.bench.svc"), addr));
    }
    let direct_addr = members[0].1;

    let resolver = Arc::new(StaticResolver { members });
    let shard_router = ShardRouter::new(
        RouterOptions {
            srv: "_flywheel._tcp.bench.svc".to_owned(),
            refresh_max: Duration::from_secs(60),
            failure_limit: 3,
            retry_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(2),
            idle_read_timeout: Duration::from_secs(10),
        },
        resolver,
        Arc::new(SystemClock),
    )
    .unwrap();
    shard_router.refresh_once().await.unwrap();

    let r_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router_addr = r_listener.local_addr().unwrap();
    let r_app = shard_router.router();
    let router_task = tokio::spawn(async move {
        let _ = axum::serve(r_listener, r_app).await;
    });

    let client = reqwest::Client::builder().no_zstd().build().unwrap();
    let direct_base = format!("http://{direct_addr}");
    let routed_base = format!("http://{router_addr}");

    // Seed 16 keys through both endpoints.
    for i in 0..16u64 {
        let body = make_payload(50_000 + i);
        for base in [&direct_base, &routed_base] {
            let put = client
                .put(format!("{base}/build-cache/http/hop-{i}"))
                .body(body.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(put.status(), reqwest::StatusCode::OK);
        }
    }

    let levels: &[(usize, usize)] = if smoke {
        &[(4, 4)]
    } else {
        &[(1, 60), (16, 15)]
    };

    let mut records = Vec::new();
    for &(label, base) in &[
        ("direct_shard", &direct_base),
        ("routed_3shards", &routed_base),
    ] {
        for &(concurrency, per_worker) in levels {
            let started = Instant::now();
            let mut handles = Vec::with_capacity(concurrency);
            for worker in 0..concurrency {
                let client = client.clone();
                let base = base.clone();
                handles.push(tokio::spawn(async move {
                    let mut local = Vec::with_capacity(per_worker);
                    for step in 0..per_worker {
                        let key = (worker * 5 + step) % 16;
                        let url = format!("{base}/build-cache/http/hop-{key}");
                        let t0 = Instant::now();
                        let resp = client.get(&url).send().await.unwrap();
                        assert_eq!(resp.status(), reqwest::StatusCode::OK);
                        let body = resp.bytes().await.unwrap();
                        assert_eq!(body.len(), PAYLOAD_BYTES);
                        local.push(t0.elapsed().as_nanos() as u64);
                    }
                    local
                }));
            }
            let mut samples = Vec::new();
            for h in handles {
                samples.extend(h.await.unwrap());
            }
            records.push(summarize(
                ScenarioMeta {
                    name: format!("router_hop/{label}_c{concurrency}"),
                    category: "router_hop",
                    concurrency,
                    injected_latency_ms: 0,
                    upstream_hits: None,
                    bytes_per_req: Some(PAYLOAD_BYTES),
                },
                samples,
                started.elapsed(),
            ));
        }
    }

    router_task.abort();
    for t in tasks {
        t.abort();
    }
    drop(dirs);
    records
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let json_out: Option<PathBuf> = args
        .windows(2)
        .find(|w| w[0] == "--json")
        .map(|w| PathBuf::from(&w[1]));
    // `cargo bench` passes `--bench`; `cargo test --all-targets` runs without `--bench`.
    let bench_mode = args.iter().any(|a| a == "--bench") || json_out.is_some();
    let smoke = !bench_mode || args.iter().any(|a| a == "--test");

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    let records = runtime.block_on(async {
        let mut all = Vec::new();
        all.extend(run_mixed_rw_suite(smoke).await);
        all.extend(run_upstream_latency_suite(smoke).await);
        all.extend(run_router_hop_suite(smoke).await);
        all
    });

    if !smoke {
        println!(
            "{:<48} {:>8} {:>8} {:>8} {:>8} {:>9} {:>8}",
            "Scenario", "p50 ms", "p95 ms", "p99 ms", "max ms", "req/s", "up_hits"
        );
        println!("{}", "-".repeat(103));
        for r in &records {
            let up = r
                .upstream_hits
                .map_or_else(|| "-".to_owned(), |n| n.to_string());
            println!(
                "{:<48} {:>8.3} {:>8.3} {:>8.3} {:>8.3} {:>9.1} {:>8}",
                r.name, r.p50_ms, r.p95_ms, r.p99_ms, r.max_ms, r.throughput_rps, up
            );
        }
    }

    if let Some(path) = json_out {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(
            &path,
            serde_json::to_string_pretty(&records).unwrap() + "\n",
        )
        .unwrap();
    }
}
