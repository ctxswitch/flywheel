use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Path,
    http::{HeaderMap, HeaderValue, Request, StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use criterion::{
    BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main,
};
use flywheel::{
    Flywheel,
    cache::FreeSpace,
    clock::Clock,
    config::Config,
    testing::{
        RecentUseFilter, SpaceLedgerHarness, accepts_zstd, negotiate_npm, negotiate_python,
        parse_range, rewrite_npm_metadata, rewrite_python_html, rewrite_python_json,
    },
};
use sha2::{Digest as _, Sha256};
use std::{
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tower::ServiceExt as _;

fn sample_python_html(entries: usize) -> Vec<u8> {
    let mut html = String::from("<!DOCTYPE html><html><body>");
    for i in 0..entries {
        html.push_str(&format!(
            "<a href=\"https://files.pythonhosted.org/packages/ab/cd/pkg-1.0.{i}-py3-none-any.whl#sha256={i:064x}\" \
             data-provenance=\"https://files.pythonhosted.org/packages/ab/cd/pkg-1.0.{i}.provenance\">pkg-1.0.{i}.whl</a>\n"
        ));
    }
    html.push_str("</body></html>");
    html.into_bytes()
}

fn sample_python_json(entries: usize) -> Vec<u8> {
    let files: Vec<serde_json::Value> = (0..entries)
        .map(|i| {
            serde_json::json!({
                "filename": format!("pkg-1.0.{i}-py3-none-any.whl"),
                "url": format!("https://files.pythonhosted.org/packages/ab/cd/pkg-1.0.{i}-py3-none-any.whl"),
                "provenance": format!("https://files.pythonhosted.org/packages/ab/cd/pkg-1.0.{i}.provenance"),
                "hashes": { "sha256": format!("{i:064x}") }
            })
        })
        .collect();
    serde_json::to_vec(&serde_json::json!({
        "meta": { "api-version": "1.1" },
        "name": "pkg",
        "files": files
    }))
    .unwrap()
}

fn sample_npm_packument(versions: usize) -> Vec<u8> {
    let mut map = serde_json::Map::new();
    for i in 0..versions {
        let ver = format!("1.0.{i}");
        map.insert(
            ver.clone(),
            serde_json::json!({
                "name": "example-pkg",
                "version": ver,
                "dependencies": { "lodash": "^4.17.21" },
                "dist": {
                    "shasum": format!("{i:040x}"),
                    "tarball": format!("https://registry.npmjs.org/example-pkg/-/example-pkg-1.0.{i}.tgz")
                }
            }),
        );
    }
    serde_json::to_vec(&serde_json::json!({
        "name": "example-pkg",
        "dist-tags": { "latest": format!("1.0.{}", versions - 1) },
        "versions": map
    }))
    .unwrap()
}

fn bench_recent_use(c: &mut Criterion) {
    let mut group = c.benchmark_group("recent_use");
    let filter = RecentUseFilter::new(1 << 20);
    let digests: Vec<[u8; 32]> = (0u32..1024)
        .map(|i| Sha256::digest(i.to_le_bytes()).into())
        .collect();
    for d in &digests[..512] {
        filter.mark(*d);
    }
    let mut idx = 0usize;
    group.bench_function("mark_1m_bits", |b| {
        b.iter(|| {
            let d = digests[idx & 1023];
            idx = idx.wrapping_add(1);
            filter.mark(black_box(d));
        })
    });
    group.bench_function("seen_hit_1m_bits", |b| {
        b.iter(|| {
            let d = digests[idx & 511];
            idx = idx.wrapping_add(1);
            black_box(filter.seen(black_box(d)))
        })
    });
    group.bench_function("seen_miss_1m_bits", |b| {
        b.iter(|| {
            let d = digests[512 + (idx & 511)];
            idx = idx.wrapping_add(1);
            black_box(filter.seen(black_box(d)))
        })
    });
    group.bench_function("rotate_1m_bits", |b| b.iter(|| filter.rotate()));
    group.finish();
}

fn bench_space_ledger(c: &mut Criterion) {
    let mut group = c.benchmark_group("space_ledger");
    let ledger = SpaceLedgerHarness::new(Some(1 << 40), 1 << 30, 2 << 30, 1 << 28);
    group.bench_function("reserve_release", |b| {
        b.iter(|| {
            assert!(ledger.try_reserve(black_box(65_536)));
            ledger.release(black_box(65_536));
        })
    });
    group.bench_function("reserve_commit_refresh", |b| {
        b.iter(|| {
            assert!(ledger.try_reserve(black_box(65_536)));
            ledger.commit(black_box(65_536));
            ledger.refresh();
        })
    });
    group.finish();
}

fn bench_http_negotiation(c: &mut Criterion) {
    let mut group = c.benchmark_group("http_negotiation");
    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("gzip;q=0.8, br;q=0.9, zstd;q=1.0, *;q=0.1"),
    );
    group.bench_function("accepts_zstd", |b| {
        b.iter(|| black_box(accepts_zstd(black_box(&headers))))
    });
    group.bench_function("parse_range", |b| {
        b.iter(|| {
            black_box(parse_range(
                black_box(Some("bytes=4096-131071")),
                black_box(1_048_576),
            ))
        })
    });
    group.bench_function("negotiate_python", |b| {
        b.iter(|| {
            black_box(negotiate_python(black_box(Some(
                "application/vnd.pypi.simple.v1+json;q=0.9, application/vnd.pypi.simple.v1+html;q=0.5, text/html;q=0.2",
            ))))
        })
    });
    group.bench_function("negotiate_npm", |b| {
        b.iter(|| {
            black_box(negotiate_npm(black_box(Some(
                "application/vnd.npm.install-v1+json;q=1.0, application/json;q=0.8, */*;q=0.1",
            ))))
        })
    });
    group.finish();
}

fn bench_proxy_rewriters(c: &mut Criterion) {
    let mut group = c.benchmark_group("proxy_rewrite");
    let py_allowed = ["https://pypi.org", "https://files.pythonhosted.org"];
    let npm_allowed = ["https://registry.npmjs.org"];

    for count in [10usize, 100] {
        let html = sample_python_html(count);
        group.throughput(Throughput::Bytes(html.len() as u64));
        group.bench_with_input(BenchmarkId::new("python_html", count), &html, |b, body| {
            b.iter(|| {
                black_box(
                    rewrite_python_html(
                        "https://pypi.org/simple/pkg/",
                        true,
                        black_box(body),
                        &py_allowed,
                        "http://flywheel.local",
                    )
                    .unwrap(),
                )
            })
        });

        let py_json = sample_python_json(count);
        group.throughput(Throughput::Bytes(py_json.len() as u64));
        group.bench_with_input(
            BenchmarkId::new("python_json", count),
            &py_json,
            |b, body| {
                b.iter(|| {
                    black_box(
                        rewrite_python_json(
                            "https://pypi.org/simple/pkg/",
                            true,
                            black_box(body),
                            &py_allowed,
                            "http://flywheel.local",
                        )
                        .unwrap(),
                    )
                })
            },
        );

        let npm_json = sample_npm_packument(count);
        group.throughput(Throughput::Bytes(npm_json.len() as u64));
        group.bench_with_input(
            BenchmarkId::new("npm_packument", count),
            &npm_json,
            |b, body| {
                b.iter(|| {
                    black_box(
                        rewrite_npm_metadata(
                            "https://registry.npmjs.org/example-pkg",
                            black_box(body),
                            &npm_allowed,
                            "http://flywheel.local",
                        )
                        .unwrap(),
                    )
                })
            },
        );
    }
    group.finish();
}

fn bench_flywheel_http(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let dir = TempDir::new().unwrap();
    let flywheel = runtime
        .block_on(Flywheel::open(Config::new(dir.path())))
        .unwrap();
    let app = flywheel.router();

    // Compressible 64 KiB payload (realistic build artifact).
    let payload: Vec<u8> = (0..65_536).map(|i| ((i / 16) ^ (i % 7)) as u8).collect();
    let digest = hex::encode(Sha256::digest(&payload));
    let raw_path = format!("/artifacts/sha256/{digest}");
    let cache_path = "/build-cache/http/bench-zstd-64k";

    // Seed both a durable Identity artifact and a Zstd-stored build-cache entry.
    runtime.block_on(async {
        let put_raw = app
            .clone()
            .oneshot(
                Request::put(&raw_path)
                    .body(Body::from(payload.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_raw.status(), StatusCode::CREATED);

        let put_cache = app
            .clone()
            .oneshot(
                Request::put(cache_path)
                    .body(Body::from(payload.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_cache.status(), StatusCode::OK);
    });

    let mut group = c.benchmark_group("flywheel_http");
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(50);
    group.throughput(Throughput::Bytes(payload.len() as u64));

    group.bench_function("get_identity_artifact_64k", |b| {
        b.to_async(&runtime).iter(|| {
            let app = app.clone();
            let path = raw_path.clone();
            async move {
                let response = app
                    .oneshot(Request::get(&path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                black_box(bytes)
            }
        })
    });

    group.bench_function("get_build_cache_zstd_passthrough_64k", |b| {
        b.to_async(&runtime).iter(|| {
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(
                        Request::get(cache_path)
                            .header(header::ACCEPT_ENCODING, "zstd")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                black_box(bytes)
            }
        })
    });

    group.bench_function("get_build_cache_zstd_decompress_64k", |b| {
        b.to_async(&runtime).iter(|| {
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(Request::get(cache_path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                black_box(bytes)
            }
        })
    });

    group.throughput(Throughput::Bytes(4096));
    group.bench_function("get_identity_range_4k", |b| {
        b.to_async(&runtime).iter(|| {
            let app = app.clone();
            let path = raw_path.clone();
            async move {
                let response = app
                    .oneshot(
                        Request::get(&path)
                            .header(header::RANGE, "bytes=8192-12287")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                black_box(bytes)
            }
        })
    });

    group.finish();
}

fn make_unique_payload(seq: u64, base: &[u8]) -> Vec<u8> {
    let mut buf = base.to_vec();
    buf[..8].copy_from_slice(&seq.to_le_bytes());
    buf
}

fn bench_flywheel_http_write(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let dir = TempDir::new().unwrap();
    let flywheel = runtime
        .block_on(Flywheel::open(Config::new(dir.path())))
        .unwrap();
    let app = flywheel.router();

    let base_payload: Vec<u8> = (0..65_536).map(|i| ((i / 16) ^ (i % 7)) as u8).collect();
    let dedup_digest = hex::encode(Sha256::digest(&base_payload));
    let dedup_path = format!("/artifacts/sha256/{dedup_digest}");

    // Seed once for the dedup-write benchmark.
    runtime.block_on(async {
        let put = app
            .clone()
            .oneshot(
                Request::put(&dedup_path)
                    .body(Body::from(base_payload.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::CREATED);
    });

    let mut group = c.benchmark_group("flywheel_http_write");
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(30);
    group.measurement_time(Duration::from_secs(3));
    group.throughput(Throughput::Bytes(base_payload.len() as u64));

    let raw_seq = AtomicU64::new(1);
    group.bench_function("put_identity_durable_64k", |b| {
        b.to_async(&runtime).iter_batched(
            || {
                let seq = raw_seq.fetch_add(1, Ordering::Relaxed);
                let body = make_unique_payload(seq, &base_payload);
                let digest = hex::encode(Sha256::digest(&body));
                (format!("/artifacts/sha256/{digest}"), body)
            },
            |(path, body)| {
                let app = app.clone();
                async move {
                    let response = app
                        .oneshot(Request::put(&path).body(Body::from(body)).unwrap())
                        .await
                        .unwrap();
                    assert_eq!(response.status(), StatusCode::CREATED);
                    black_box(response.status())
                }
            },
            BatchSize::SmallInput,
        )
    });

    group.bench_function("put_identity_dedup_64k", |b| {
        b.to_async(&runtime).iter_batched(
            || base_payload.clone(),
            |body| {
                let app = app.clone();
                let path = dedup_path.clone();
                async move {
                    let response = app
                        .oneshot(Request::put(&path).body(Body::from(body)).unwrap())
                        .await
                        .unwrap();
                    assert_eq!(response.status(), StatusCode::NO_CONTENT);
                    black_box(response.status())
                }
            },
            BatchSize::SmallInput,
        )
    });

    let cache_seq = AtomicU64::new(1);
    group.bench_function("put_build_cache_zstd_64k", |b| {
        b.to_async(&runtime).iter_batched(
            || {
                let seq = cache_seq.fetch_add(1, Ordering::Relaxed);
                let body = make_unique_payload(seq, &base_payload);
                (format!("/build-cache/http/write-zstd-{seq}"), body)
            },
            |(path, body)| {
                let app = app.clone();
                async move {
                    let response = app
                        .oneshot(Request::put(&path).body(Body::from(body)).unwrap())
                        .await
                        .unwrap();
                    assert_eq!(response.status(), StatusCode::OK);
                    black_box(response.status())
                }
            },
            BatchSize::SmallInput,
        )
    });

    group.finish();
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

fn bench_flywheel_proxy_write(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let base_zip: Arc<Vec<u8>> =
        Arc::new((0..65_536).map(|i| ((i / 16) ^ (i % 7)) as u8).collect());
    let base_html_tail: Arc<String> = Arc::new(
        String::from_utf8(sample_python_html(100))
            .unwrap()
            .trim_start_matches("<!DOCTYPE html><html><body>")
            .to_owned(),
    );

    let (upstream_addr, upstream_task) = runtime.block_on(async {
        let zip_template = Arc::clone(&base_zip);
        let html_tail = Arc::clone(&base_html_tail);
        let upstream = Router::new()
            .route(
                "/go/example.com/bench/@v/{ver}",
                get(move |Path(ver): Path<String>| {
                    let zip_template = Arc::clone(&zip_template);
                    async move {
                        let mut body = (*zip_template).clone();
                        let tag = ver.as_bytes();
                        let copy_len = tag.len().min(64);
                        body[..copy_len].copy_from_slice(&tag[..copy_len]);
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/zip")],
                            body,
                        )
                    }
                }),
            )
            .route(
                "/pypi/simple/{pkg}/",
                get(move |Path(pkg): Path<String>, headers: HeaderMap| {
                    let html_tail = Arc::clone(&html_tail);
                    async move {
                        if headers
                            .get(header::IF_NONE_MATCH)
                            .and_then(|v| v.to_str().ok())
                            == Some("\"bench-v1\"")
                        {
                            return (StatusCode::NOT_MODIFIED, [(header::ETAG, "\"bench-v1\"")])
                                .into_response();
                        }
                        let body = format!("<!DOCTYPE html><html><body><!-- {pkg} -->{html_tail}");
                        (
                            StatusCode::OK,
                            [
                                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                                (header::ETAG, "\"bench-v1\""),
                            ],
                            body,
                        )
                            .into_response()
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, upstream).await;
        });
        (addr, task)
    });

    let dir = TempDir::new().unwrap();
    let clock = Arc::new(BenchClock::new(10_000));
    let mut config = Config::new(dir.path());
    config.proxy.upstreams.go = format!("http://{upstream_addr}/go/");
    config.proxy.upstreams.python = format!("http://{upstream_addr}/pypi/simple/");
    config.proxy.public_url = Some("http://flywheel.bench".to_owned());
    config.proxy.revalidation_seconds = 10;

    let flywheel = runtime
        .block_on(Flywheel::open_with_space(
            config,
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(PlentySpace),
        ))
        .unwrap();
    let app = flywheel.router();

    // Prime one Python project page for the conditional 304 revalidation benchmark.
    runtime.block_on(async {
        let resp = app
            .clone()
            .oneshot(
                Request::get("/proxy/python/simple/reval-pkg/")
                    .header(header::ACCEPT, "text/html")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    });

    let mut group = c.benchmark_group("flywheel_proxy_write");
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(30);
    group.measurement_time(Duration::from_secs(3));

    let go_seq = AtomicU64::new(1);
    group.throughput(Throughput::Bytes(base_zip.len() as u64));
    group.bench_function("go_zip_miss_ingest_64k", |b| {
        b.to_async(&runtime).iter(|| {
            let seq = go_seq.fetch_add(1, Ordering::Relaxed);
            let app = app.clone();
            let path = format!("/proxy/go/example.com/bench/@v/v1.0.{seq}.zip");
            async move {
                let response = app
                    .oneshot(Request::get(&path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                black_box(bytes)
            }
        })
    });

    let py_seq = AtomicU64::new(1);
    group.throughput(Throughput::Bytes(base_html_tail.len() as u64));
    group.bench_function("python_html_miss_rewrite_store_100", |b| {
        b.to_async(&runtime).iter(|| {
            let seq = py_seq.fetch_add(1, Ordering::Relaxed);
            let app = app.clone();
            let path = format!("/proxy/python/simple/pkg-{seq}/");
            async move {
                let response = app
                    .oneshot(
                        Request::get(&path)
                            .header(header::ACCEPT, "text/html")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                black_box(bytes)
            }
        })
    });

    group.bench_function("python_html_revalidate_304", |b| {
        b.to_async(&runtime).iter(|| {
            // Advance clock past revalidation_seconds so every iteration triggers
            // a real conditional upstream If-None-Match -> 304 -> rebind -> serve.
            clock.advance(20);
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(
                        Request::get("/proxy/python/simple/reval-pkg/")
                            .header(header::ACCEPT, "text/html")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                black_box(bytes)
            }
        })
    });

    group.finish();
    upstream_task.abort();
}

criterion_group!(
    benches,
    bench_recent_use,
    bench_space_ledger,
    bench_http_negotiation,
    bench_proxy_rewriters,
    bench_flywheel_http,
    bench_flywheel_http_write,
    bench_flywheel_proxy_write
);
criterion_main!(benches);
