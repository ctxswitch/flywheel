use axum::{
    body::{Body, to_bytes},
    http::{HeaderMap, HeaderValue, Request, StatusCode, header},
};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use flywheel::{
    Flywheel,
    config::Config,
    testing::{
        RecentUseFilter, SpaceLedgerHarness, accepts_zstd, negotiate_npm, negotiate_python,
        parse_range, rewrite_npm_metadata, rewrite_python_html, rewrite_python_json,
    },
};
use sha2::{Digest as _, Sha256};
use std::hint::black_box;
use tempfile::TempDir;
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

criterion_group!(
    benches,
    bench_recent_use,
    bench_space_ledger,
    bench_http_negotiation,
    bench_proxy_rewriters,
    bench_flywheel_http
);
criterion_main!(benches);
