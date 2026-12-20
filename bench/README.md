# Flywheel Benchmarking Strategy & Baselines

This directory holds Flywheel's benchmark baseline snapshots and the capture/comparison tooling used to track both steady-state throughput and concurrent tail latency over time without committing bulky `target/criterion/` HTML artifacts to git.

## Benchmarking Strategy

Flywheel's performance profile splits into **five complementary layers**, covering both reads and writes, single-stream CPU cost, upstream network latency, and concurrent tail latency (`p50`/`p95`/`p99`/`max`):

### 1. Hot-Path CPU Microbenchmarks (Criterion, 100 samples)

Isolates nanosecond-to-microsecond per-request CPU overhead independent of disk or network I/O:

- **Router placement** (`crates/flywheel-router/benches/ring.rs`):
  - `routing_key/classify_route_mixed` and `routing_key/key_position_artifact`: route classification and SHA-256 routing-key hashing.
  - `ring_owner/{3,16,64}`: consistent-hash binary search across 480–10,240 virtual nodes.
  - `ring_state_read/{healthy,one_ejected}_16_shards`: `RwLock` read path + retry-deadline fast check.
  - `ring_build/{3,16,64}`: control-plane continuum rebuild cost during DNS churn or backend ejection.
- **Cache accounting & HTTP negotiation** (`crates/flywheel/benches/cache_and_proxy.rs`):
  - `recent_use/{mark,seen_hit,seen_miss,rotate}_1m_bits`: lock-free two-window Bloom filter operations and maintenance rotation cost.
  - `space_ledger/{reserve_release,reserve_commit_refresh}`: disk-reservation mutex fast path.
  - `http_negotiation/{accepts_zstd,parse_range,negotiate_python,negotiate_npm}`: RFC 9110 header parsing.

### 2. Proxy Metadata Transformation Throughput (Criterion, 100 samples)

Measures CPU-bound proxy metadata rewriting at 10 and 100 entries so scaling stays linear (`O(N)`):

- `proxy_rewrite/python_html/{10,100}`: streaming `lol_html` anchor/provenance rewriting (PEP 503).
- `proxy_rewrite/python_json/{10,100}`: JSON file URL rewriting (PEP 691).
- `proxy_rewrite/npm_packument/{10,100}`: targeted `dist.tarball` packument rewriting.

### 3. In-Process Storage Read, Write & Proxy-Ingest Paths (Criterion, `SamplingMode::Flat`)

Measures full single-request storage & codec cost through Axum, RocksDB, local staging/fsync, Zstd, and reference binding:

- **Reads** (`flywheel_http/*`, 50 flat samples):
  - `get_identity_artifact_64k` (full Identity read)
  - `get_identity_range_4k` (4 KiB `206 Partial Content` slice)
  - `get_build_cache_zstd_passthrough_64k` (`Accept-Encoding: zstd` zero-decompression serve)
  - `get_build_cache_zstd_decompress_64k` (transparent Zstd decompression)
- **Writes** (`flywheel_http_write/*`, 30 flat samples):
  - `put_identity_durable_64k` (cold unique digest: streaming SHA-256 + temp file + `fsync` + atomic rename + sync RocksDB commit)
  - `put_identity_dedup_64k` (duplicate digest: stage + hash + dedup discard -> `204`)
  - `put_build_cache_zstd_64k` (cold unique key: streaming Zstd compression + best-effort RocksDB + `ReferenceKey::BuildHttp` bind)
- **Proxy write / ingest** (`flywheel_proxy_write/*`, 30 flat samples against a local zero-latency mock upstream):
  - `go_zip_miss_ingest_64k` (cold miss → upstream fetch → stage/store → `proxy:go` bind → serve)
  - `python_html_miss_rewrite_store_100` (cold miss → 100-wheel HTML fetch → `lol_html` rewrite → Zstd store → `proxy:python` bind → serve)
  - `python_html_revalidate_304` (expired `revalidation_seconds` → conditional `If-None-Match` → `304 Not Modified` → rebind → serve cached artifact)

### 4. Concurrency, Upstream Latency & Router Hop Tail-Latency Harness (`latency_load`)

Criterion measures serial medians; `crates/flywheel/benches/latency_load.rs` drives real concurrent HTTP/TCP traffic and reports **`p50` / `p95` / `p99` / `max` latency, `req/s`, `MiB/s`, and upstream hit counts**:

- **Mixed read/write concurrency scaling (`mixed_rw/c{1,8,32}_{all,read,write}`)**: 70% read / 30% write (mixing durable raw `PUT`/`GET` and Zstd build-cache `PUT`/`GET` on 64 KiB payloads) across 1, 8, and 32 concurrent workers — exposing stripe contention, `fsync` stalls, and write-induced read tail latency.
- **Injected upstream latency matrix (`upstream_latency/{0,25,100}ms_*`)**: injects 0 ms, 25 ms, and 100 ms RTT on a local mock upstream and measures:
  - `cold_miss_64k`: `upstream RTT + ingest/store`
  - `warm_hit_64k`: proves upstream RTT is completely eliminated (`0` upstream hits)
  - `singleflight_herd_32`: 32 concurrent clients on one cold key coalescing to exactly `1` upstream hit, bounding `p99` near 1× RTT
  - `revalidate_304`: conditional `If-None-Match` revalidation without body re-transfer or re-rewrite
- **Real-TCP router hop overhead (`router_hop/{direct_shard,routed_3shards}_c{1,16}`)**: compares direct shard requests against `ShardRouter` forwarding across 3 real `Flywheel` shards over loopback TCP.

### 5. High-Contention Failure-Mode Stress Suite (`make stress`)

`crates/flywheel/tests/stress.rs` complements benchmarks by hammering invariants under extreme concurrency and failure injection: Zstd→Identity promotion races, oscillating disk pressure with live `run_maintenance_burst` reclamation, 64-way thundering herds, and real-TCP router churn with shard death/ejection/recovery.

## Measurement & Regression Discipline

- **Sequential execution**: benchmark binaries run one at a time (`ring` → `cache_and_proxy` → `latency_load`) to avoid CPU/cache contention.
- **Median + disjoint 95% CI (Criterion) and `p95` + absolute floor (tail latency)**:
  - Criterion comparisons flag a `REGRESSION` only when median regresses beyond `--threshold` (default `15%`) **and** the 95% confidence intervals do not overlap.
  - Tail-latency comparisons flag a `REGRESSION` only when `p95` regresses beyond `--threshold` **and** increases by more than `0.5 ms` (avoiding noise on sub-millisecond loopback runs).
- **Environment provenance**: `bench/baseline/latest.json` records `git_commit`, `rustc`, `os`, `cpu`, and `logical_cpus`. Compare baselines only across matching hardware and OS power states (disk/async I/O benches are sensitive to thermal throttling and power mode).
- **CI vs. local**: standard PR CI runs all three benchmark binaries in `--test` mode (via `cargo test --workspace --all-targets`) to prevent bitrot without relying on noisy shared CI VMs for latency gates.

## Files

- `bench/baseline/latest.json` — Machine-readable snapshot (Criterion medians/CIs + `latency_load` percentiles).
- `bench/baseline/summary.md` — Human-readable baseline tables generated from `latest.json`.
- `bench/capture.py` — Stdlib-only Python script that exports and compares baselines.

## Usage

```sh
# Run all Criterion benchmarks + latency/concurrency harness
make bench

# Record a new baseline snapshot into bench/baseline/
make bench-baseline

# Run benchmarks and compare against bench/baseline/latest.json
make bench-compare

# Custom threshold comparison
python3 bench/capture.py --compare bench/baseline/latest.json --threshold 10.0
```
