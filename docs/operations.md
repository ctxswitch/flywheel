# Flywheel operations

This guide covers deployment, configuration, capacity management, monitoring, recovery,
and the optional shard router. See [architecture.md](architecture.md) for storage and
concurrency internals.

## Deployment contract

Each Flywheel replica owns one local data directory containing RocksDB metadata and
artifact files. Deploy it with these constraints:

- Give each replica its own data directory. Do not mount one directory into multiple
  Flywheel processes.
- Use a local or node-attached filesystem that supports atomic rename and fsync.
- Use persistent storage when cache warmth must survive process or pod replacement.
- Size the volume for cached bodies, RocksDB, temporary uploads, and emergency headroom.
- Put authentication and TLS termination in deployment infrastructure. Flywheel serves
  plain, unauthenticated HTTP.
- Run the process under a supervisor that restarts it after startup or runtime failure.

There is no remote storage tier, data replication, or supported online backup protocol.
Losing a replica's disk loses its cache. Raw artifact and Bazel CAS acknowledgements are
durable across a process crash on the same disk; build-cache and package-proxy entries are
best effort.

Flywheel has no operational mode setting.

## Starting a replica

Run a replica with a persistent data directory:

```text
RUST_LOG=info flywheel serve \
  --listen 0.0.0.0:8080 \
  --data-dir /var/lib/flywheel
```

The server and router write structured JSON logs to stdout at `info` level by default.
`RUST_LOG` overrides the filter. The standalone `cacheprog` binary's diagnostics are all at
`debug` and go to stderr because stdout carries its protocol with the Go tool. Its
per-session prefetch summary includes advertised, local, attempted, downloaded, and missed
objects, bytes, duration, and peak download concurrency.

At `debug`, every server and router request emits one completion record with these stable
fields:

| Field | Meaning |
| --- | --- |
| `component` | `server` or `router` |
| `request_id` | Caller-provided `x-request-id`, or a generated ULID |
| `method` | HTTP method |
| `operation` | Cache operation or control endpoint |
| `key` | Actual cache key, reference, artifact digest, or package-proxy key |
| `status` | Response status on the completion record |
| `latency` | Time to response headers |

The request ID is returned in the response. A router preserves it while forwarding to the
selected ring member, so both processes can be queried with the same value. Access logs do not
include authorization headers, query strings, or response bodies. Server failures emit an
additional `error`-level record. The default `info` level
retains startup, shutdown, maintenance reclamation, and ring changes
without emitting records for every cache object.

Pass `--debug` to enable debug events (and per-request completion logs on `flywheel`). For finer
filtering, use `RUST_LOG=warn` to retain only failures, `RUST_LOG=flywheel=debug,tower_http=debug`
for the server or router, or `RUST_LOG=cacheprog=debug` for the helper. Collect stdout through the
process supervisor or container runtime. Collect cacheprog's stderr separately when troubleshooting
the helper.
Flywheel does not rotate or retain log files.

The listener is bound only after the metadata store and artifact root open and startup
reconciliation completes. A startup error leaves the process unavailable rather than
accepting traffic in a partially initialized state.

## Replica configuration

Every `flywheel serve` flag has the environment variable shown below. Byte values are
integer byte counts, and time values are integer seconds.

### Listener, storage, and admission

| Flag | Environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `--listen` | `FLYWHEEL_LISTEN` | `127.0.0.1:8080` | HTTP listen address |
| `--data-dir` | `FLYWHEEL_DATA_DIR` | `./flywheel-data` | RocksDB and artifact root |
| `--max-upload-bytes` | `FLYWHEEL_MAX_UPLOAD_BYTES` | 10 GiB | Maximum logical body size |
| `--expiry-seconds` | `FLYWHEEL_EXPIRY_SECONDS` | 604800 (7 days) | Soft retention interval for newly published and requeued artifacts |
| `--foreground-concurrency` | `FLYWHEEL_FOREGROUND_CONCURRENCY` | 256 | Concurrent data operations and active response streams |
| `--reservation-extent-bytes` | `FLYWHEEL_RESERVATION_EXTENT_BYTES` | 64 MiB | Capacity increment for uploads without a known length |

### Capacity and maintenance

| Flag | Environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `--low-watermark-bytes` | `FLYWHEEL_LOW_WATERMARK_BYTES` | 2 GiB | Observed free space below which reclamation starts |
| `--high-watermark-bytes` | `FLYWHEEL_HIGH_WATERMARK_BYTES` | 8 GiB | Observed free space at which reclamation stops |
| `--emergency-headroom-bytes` | `FLYWHEEL_EMERGENCY_HEADROOM_BYTES` | 1 GiB | Free space withheld from artifact reservations |
| `--bloom-bits` | `FLYWHEEL_BLOOM_BITS` | 1,048,576 | Size of each approximate recent-use filter |
| `--reclaim-candidate-limit` | `FLYWHEEL_RECLAIM_CANDIDATE_LIMIT` | 256 | Maximum queue candidates examined per pass |
| `--reclaim-byte-limit` | `FLYWHEEL_RECLAIM_BYTE_LIMIT` | 8 GiB | Maximum stored bytes reclaimed per pass |
| `--orphan-scan-limit` | `FLYWHEEL_ORPHAN_SCAN_LIMIT` | 4096 | Maximum final files checked during startup reconciliation |

The high watermark must be at least the low watermark. The emergency headroom is always
subtracted from capacity available to new bodies, so it must leave enough space for the
largest expected upload reservation as well as RocksDB growth.

### Package proxy

| Flag | Environment variable | Default |
| --- | --- | --- |
| `--go-upstream` | `FLYWHEEL_GO_UPSTREAM` | `https://proxy.golang.org/` |
| `--python-upstream` | `FLYWHEEL_PYTHON_UPSTREAM` | `https://pypi.org/simple/` |
| `--npm-upstream` | `FLYWHEEL_NPM_UPSTREAM` | `https://registry.npmjs.org/` |
| `--cargo-index-upstream` | `FLYWHEEL_CARGO_INDEX_UPSTREAM` | `https://index.crates.io/` |
| `--cargo-crate-upstream` | `FLYWHEEL_CARGO_CRATE_UPSTREAM` | `https://static.crates.io/crates/` |
| `--proxy-revalidation-seconds` | `FLYWHEEL_PROXY_REVALIDATION_SECONDS` | 300 |
| `--proxy-concurrency` | `FLYWHEEL_PROXY_CONCURRENCY` | 64 |
| `--upstream-connect-timeout-seconds` | `FLYWHEEL_UPSTREAM_CONNECT_TIMEOUT_SECONDS` | 10 |
| `--upstream-read-timeout-seconds` | `FLYWHEEL_UPSTREAM_READ_TIMEOUT_SECONDS` | 30 |
| `--max-metadata-bytes` | `FLYWHEEL_MAX_METADATA_BYTES` | 64 MiB |
| `--public-url` | `FLYWHEEL_PUBLIC_URL` | None (falls back to request `Host`) |
| `--proxy-allowed-origin` | `FLYWHEEL_PROXY_ALLOWED_ORIGINS` | None |

`--proxy-allowed-origin` is repeatable. The environment variable accepts a comma-separated
list of `http://` or `https://` origins. Add an origin when a configured registry redirects
downloads to a host outside that protocol's built-in public origins. A path in this setting
does not broaden trust beyond its scheme, host, and port.

Flywheel does not forward a client's `Authorization` header to package upstreams. The
configured upstreams must therefore be reachable directly by the Flywheel replica.

## Health and process lifecycle

| Endpoint | Success | Meaning |
| --- | --- | --- |
| `GET /health/live` | `200` | The HTTP process can answer requests |
| `GET /health/ready` | `200` | RocksDB and artifact storage are healthy and free-space observation is available |
| `GET /metrics` | `200` | Prometheus text metrics |

Readiness returns `503` if RocksDB health, artifact-root health, or free-space observation
fails. When free space cannot be observed, new reservations fail closed until a maintenance
refresh succeeds.

The server performs graceful shutdown on `SIGINT` and (on Unix) `SIGTERM`: Axum stops
accepting new connections, drains in-flight requests, and cancels the background
maintenance worker before exiting cleanly.

## HTTP routes

The route families are:

| Route | Methods | Use |
| --- | --- | --- |
| `/artifacts/{algorithm}/{digest}` | `GET`, `HEAD`, `PUT` | Raw content-addressed artifacts |
| `/references/{reference}` | `GET`, `PUT`, `DELETE` | Mutable artifact bindings |
| `/build-cache/http/{key}` | `GET`, `HEAD`, `PUT` | Generic HTTP build cache |
| `/build-cache/bazel/ac/{hash}` | `GET`, `HEAD`, `PUT` | Bazel action cache |
| `/build-cache/bazel/cas/{hash}` | `GET`, `HEAD`, `PUT` | Bazel content-addressable store |
| `/proxy/go/{path}` | `GET` | Go module proxy |
| `/proxy/python/simple/` and `/proxy/python/simple/{project}/` | `GET` | Python Simple Repository API |
| `/proxy/python/files/{target}` | `GET` | Python distribution, metadata, signature, or provenance download |
| `/proxy/npm/{package}` | `GET` | npm package metadata and rewritten tarball download |
| `/proxy/cargo/index/config.json` | `GET` | Cargo registry configuration |
| `/proxy/cargo/index/{path}` | `GET` | Sparse Cargo index |
| `/proxy/cargo/crates/{crate}/{version}/download` | `GET` | Cargo crate download |

Only canonical lowercase SHA-256 digests are supported for artifact identities. Reference
names and build-cache keys must be URL-safe.

`cacheprog` prefetch discovery needs no dedicated route: the session manifest lives under
an ordinary build-cache key derived from the session label, so the helper bootstraps with
a plain `GET /build-cache/http/go-manifest-<hash>` — the same request its close-time
manifest update already issues. A missing manifest is an ordinary `404` miss and the build
simply runs cold.

### Common response statuses

| Status | Meaning |
| --- | --- |
| `400 Bad Request` | Invalid artifact identity or reference |
| `403 Forbidden` | Package redirect or encoded download targets a disallowed origin |
| `404 Not Found` | Cache miss or absent reference |
| `409 Conflict` | Raw body digest mismatch |
| `413 Payload Too Large` | Upload exceeded `max_upload_bytes` |
| `429 Too Many Requests` | Foreground or package-upstream concurrency is exhausted |
| `500 Internal Server Error` | Local storage or metadata operation failed |
| `502 Bad Gateway` | Package upstream failed, or a router backend send failed |
| `503 Service Unavailable` | Readiness failed, or the router has no owner |
| `507 Insufficient Storage` | Raw artifact or Bazel CAS capacity admission failed |

Reference errors use a JSON body with `code` and `message` fields. Data and protocol routes
may return an empty body when their client protocol does not use that error envelope.

## Security checklist

- Flywheel has no application-level authentication. Enforce network isolation and access
  control at the network, service-mesh, or reverse-proxy boundary.
- Terminate TLS before traffic crosses an untrusted network.
- Restrict access to `/metrics` and health endpoints if deployment metadata must remain
  private.
- Grant the Flywheel process exclusive filesystem permissions on its data directory.
- Keep `proxy_allowed_origins` narrow. Each entry authorizes package downloads from the
  entire origin and is part of the proxy's server-side request policy.

## Client configuration overview

Flywheel serves several independent cache protocols. Go's `cacheprog` integration is one
client, not the deployment model for the service as a whole.

| Workload | Flywheel interface | Client configuration |
| --- | --- | --- |
| Arbitrary content-addressed data | Raw artifacts and references | HTTP `GET`, `HEAD`, `PUT`, and `DELETE` |
| Any tool with an HTTP key/value cache | Generic build cache | Base URL ending in `/build-cache/http/` |
| Bazel | HTTP remote cache | `--remote_cache=.../build-cache/bazel` |
| Go build outputs | Generic build cache through standalone `cacheprog` | `GOCACHEPROG` |
| Go modules | Go module proxy | `GOPROXY` |
| Python packages | HTML and JSON Simple Repository API | `PIP_INDEX_URL` or pip's `index-url` |
| npm packages | Install metadata and tarballs | `NPM_CONFIG_REGISTRY` or `.npmrc` |
| crates.io packages | Cargo sparse registry mirror | Cargo source replacement |

These clients retain their own local caches. Flywheel adds a shared cache in front of the
configured package upstreams or behind a build tool; it does not replace a package
manager's lockfile, checksum verification, or local cache.

## Raw artifacts and references

Upload a raw body whose URL contains its SHA-256 digest:

```text
curl -sS -X PUT \
  --data-binary @artifact.tar \
  http://127.0.0.1:8080/artifacts/sha256/<digest>
```

A new body returns `201 Created`; an already present body returns `204 No Content`. A body
that does not match the URL digest returns `409 Conflict`.

Bind a reference without pinning the artifact:

```text
curl -sS -X PUT \
  -H 'Content-Type: application/json' \
  -d '{"algorithm":"sha256","digest":"<digest>"}' \
  http://127.0.0.1:8080/references/release-latest
```

Reference lookup returns the same JSON identity. It does not stream the target body. A
binding can outlive or point to an absent local body, so consumers must treat it as a
cache-level hint rather than permanent object ownership.

Identity bodies support a single HTTP byte range. Zstandard build-cache bodies do not;
clients that send `Accept-Encoding: zstd` receive the stored frame, and other clients
receive decompressed logical bytes.

## Generic HTTP build cache

Tools without a dedicated adapter can use an opaque, URL-safe key under the generic HTTP
cache:

```text
PUT  http://127.0.0.1:8080/build-cache/http/<key>
HEAD http://127.0.0.1:8080/build-cache/http/<key>
GET  http://127.0.0.1:8080/build-cache/http/<key>
```

`PUT` accepts the logical body and returns success even when disk pressure makes the write
bypass storage. A later `GET` may therefore miss. Clients must treat `404` as a cache miss,
must be able to recompute an absent value, and must not use this route as artifact storage.
The response `ETag` identifies the logical body with SHA-256.

## Bazel remote cache

Flywheel implements Bazel's HTTP action-cache and CAS layout. Configure the base path in a
workspace or CI `.bazelrc`:

```text
build --remote_cache=http://127.0.0.1:8080/build-cache/bazel
```

Bazel appends `/ac/{hash}` for action results and `/cas/{hash}` for content. To allow cache
reads without publishing local results, add:

```text
build --remote_upload_local_results=false
```

Bazel CAS writes use Flywheel's durable publication contract and fail under pressure;
action-cache writes are best effort and may be accepted without storage. See Bazel's
[remote caching documentation](https://bazel.build/remote/caching) for the client-side
HTTP cache contract and additional build flags.

## Package managers

Use the appropriate base URL:

| Client | Flywheel endpoint |
| --- | --- |
| Go modules | `http://host:8080/proxy/go` |
| pip / Python index | `http://host:8080/proxy/python/simple/` |
| npm registry | `http://host:8080/proxy/npm/` |
| Cargo sparse registry | `sparse+http://host:8080/proxy/cargo/index/` |

Configure each client rather than rewriting individual dependency URLs.

### Package protocol contract

Flywheel implements the package-acquisition surface used by each configured client. It is
not a publishing service or a general-purpose registry API.

| Ecosystem | Supported through Flywheel | Outside the service boundary |
| --- | --- | --- |
| Go | Module version lists, version information, `go.mod` files, module archives, and the optional latest-version endpoint | Checksum database and direct VCS access |
| Python | Simple API v1 HTML and JSON responses, distribution files, core metadata sidecars, signatures, and provenance | Upload and project-management APIs |
| npm | Full and abbreviated install metadata, scoped packages, and tarballs | Publish, account, search, and audit APIs |
| Cargo | Sparse index configuration, crate index entries, and crate downloads | Git-index protocol, publishing, and registry web APIs |

Disable npm's registry audit call for jobs that use Flywheel as their registry and run the
security audit as a separate pipeline step against an advisory service:

```ini
audit=false
```

### Go modules

Point `GOPROXY` at Flywheel. The absence of a fallback entry ensures module paths are not
sent to another proxy when Flywheel misses or fails:

```text
GOPROXY=http://127.0.0.1:8080/proxy/go
```

If direct fallback is intentional, append it using the Go tool's normal comma or pipe
semantics. This module proxy is independent of `GOCACHEPROG`: the former caches downloaded
dependencies, while the latter shares compiled build outputs. The Go
[module reference](https://go.dev/ref/mod#environment-variables) defines `GOPROXY` fallback
and privacy behavior.

### pip

Set the simple-index base URL through the environment:

```text
PIP_INDEX_URL=http://127.0.0.1:8080/proxy/python/simple/
```

The equivalent pip configuration file is:

```ini
[global]
index-url = http://127.0.0.1:8080/proxy/python/simple/
```

Flywheel negotiates `application/vnd.pypi.simple.v1+json`,
`application/vnd.pypi.simple.v1+html`, and legacy `text/html` responses. HTML and JSON are
cached separately. Project-list links remain under the Simple API route; distribution
links are rewritten through the file route so wheels and source archives are cached.
Rewriting retains the distribution hash and also routes core metadata, signatures, and
provenance through Flywheel.

Do not add the public index as `extra-index-url` unless dependency-confusion behavior
across two indexes is explicitly acceptable. The [Simple Repository API
specification](https://packaging.python.org/en/latest/specifications/simple-repository-api/)
defines content negotiation and companion-file behavior. pip documents environment and
file-based settings in its [configuration
guide](https://pip.pypa.io/en/stable/topics/configuration/).

### npm

Set the registry for one process or Pod:

```text
NPM_CONFIG_REGISTRY=http://127.0.0.1:8080/proxy/npm/
```

For a project-level `.npmrc`, use:

```ini
registry=http://127.0.0.1:8080/proxy/npm/
```

Flywheel honors npm's `Accept` negotiation for full metadata and the abbreviated
`application/vnd.npm.install-v1+json` representation. Each representation has a separate
cache entry. Scoped package names are supported, and tarball URLs are rewritten through
`/proxy/npm/-/tarball/`.

The adapter is read-only and limited to package acquisition. Publishing, registry
management, search, and audit endpoints are not supported. See npm's
[registry](https://docs.npmjs.com/using-npm/registry.html/) and
[`.npmrc`](https://docs.npmjs.com/cli/v11/configuring-npm/npmrc/) documentation for
configuration precedence and credential scoping.

### Cargo

Use source replacement because Flywheel mirrors crates.io rather than hosting an unrelated
private registry. In `.cargo/config.toml`:

```toml
[source.crates-io]
replace-with = "flywheel"

[source.flywheel]
registry = "sparse+http://127.0.0.1:8080/proxy/cargo/index/"
```

The trailing slash is required by Cargo's sparse registry URL format. Flywheel's generated
`config.json` directs crate downloads back through `/proxy/cargo/crates` with
`"auth-required": false`. Cargo documents this mirror pattern under
[source replacement](https://doc.rust-lang.org/cargo/reference/source-replacement.html).

Package misses use one upstream request per package reference. After
`proxy_revalidation_seconds`, Flywheel revalidates cached metadata. Redirects to unapproved
origins return `403 Forbidden`. Upstream concurrency exhaustion returns `429 Too Many
Requests` with `Retry-After: 1`.

## Go build cache with `cacheprog`

`cacheprog` is a standalone binary that adapts Go's `GOCACHEPROG` protocol to the generic HTTP
cache. In the `ctxsh/flywheel` container image it is built as a fully static musl binary at
`/usr/local/bin/cacheprog`, with no glibc dependency, so it can be copied into Alpine,
distroless, or `scratch` build pods via an init container:

```text
GOCACHEPROG='cacheprog --url http://127.0.0.1:8080/build-cache/http/'
```

| Flag | Environment variable | Behavior |
| --- | --- | --- |
| `--url` | `FLYWHEEL_CACHEPROG_URL` | Generic HTTP build-cache base URL |
| `--cache-dir` | `FLYWHEEL_CACHEPROG_DIR` | Parent of the persistent `flywheel-cacheprog/` directory |
| `--ephemeral-cache` | `FLYWHEEL_CACHEPROG_EPHEMERAL_CACHE` | Use a fresh local cache for this process and attempt to delete it on exit |
| `--session` | `FLYWHEEL_SESSION` | Stable label for the prefetch manifest |
| `--prune-days` | `FLYWHEEL_CACHEPROG_PRUNE_DAYS` | Local object age limit; default 14, `0` disables pruning |
| `--prefetch-concurrency` | `FLYWHEEL_CACHEPROG_PREFETCH_CONCURRENCY` | Bound on parallel prefetch downloads; default 8, `0` disables downloads but keeps the single manifest GET |

Without `--cache-dir`, the helper uses the system temporary directory. A reusable CI
volume substantially improves warm builds. The helper verifies digests before publishing a
local object. Prefetch and its manifest are optimizations; misses fall back to ordinary Go
cache behavior.

Use `--ephemeral-cache` to prevent reuse between cacheprog processes. The helper creates a
fresh child under `--cache-dir` (or the system temporary directory), uses it normally for
the process, and attempts to delete it after close. Cleanup is best-effort so a filesystem
error after a successful build does not turn the build into a cache failure. On `SIGINT`,
cacheprog stops reading new protocol messages, cancels requests still in flight, finalizes
the session manifest, and performs the same local-cache cleanup as a protocol close.

At startup the helper issues one plain GET of the session's manifest key — the same
ordinary build-cache request its close-time manifest update uses — then warms its object
directory with parallel ordinary cache GETs bounded by `--prefetch-concurrency`, one per
distinct output. Zero-size outputs are never downloaded: the helper synthesizes the one
empty object locally and answers those actions without touching the network. A foreground
Go request for an object a prefetch worker is actively downloading waits for that download
instead of fetching the same bytes twice (while overtaking queued-but-unstarted items so
foreground builds are never head-of-line blocked); if the download fails, the request falls
back to its ordinary fetch. In a replicated deployment, point `--url` at either the shared
router Service or a pod-local router sidecar so the ring routes the manifest GET and each
download to its owner.
`--prefetch-concurrency 0` is the rollback switch: it disables the parallel downloads —
the session then issues only the single manifest GET, which still powers local answers
and the close-time manifest update. With `--debug`, the helper logs one
summary line per session with advertised, locally present, attempted, downloaded, and
missed objects, bytes, duration, and peak concurrency.

The default session label is the Go module path plus `GOOS` and `GOARCH`, falling back to
the working directory. Set an explicit session when checkout paths change or when jobs for
the same module should maintain separate predictions.

### Persisting the local cache on a Kubernetes node

`--cache-dir` names a parent directory. The helper creates a
`flywheel-cacheprog/` child containing verified, content-named objects written by atomic
rename. The session manifest is stored remotely under the selected build-cache URL;
`--session` does not create a second local directory.

The sidecar example later in this guide uses `emptyDir`, which survives container restarts
but disappears with the Pod. A trusted, node-local CI worker can instead mount a dedicated
host directory into the build container. Prepare the parent on every eligible node using
the build container's UID and GID; this example uses `1000:1000`:

```text
sudo install -d -o 1000 -g 1000 -m 0750 /var/lib/flywheel-cacheprog
```

Mount only that directory and pass the mounted parent to `cacheprog`:

```yaml
spec:
  containers:
    - name: build
      securityContext:
        runAsNonRoot: true
        runAsUser: 1000
        runAsGroup: 1000
      env:
        - name: GOCACHEPROG
          value: >-
            cacheprog
            --url http://127.0.0.1:9080/build-cache/http/
            --cache-dir /var/cache/flywheel
            --session ci-linux-amd64
            --prune-days 14
      volumeMounts:
        - name: cacheprog-local
          mountPath: /var/cache/flywheel
  volumes:
    - name: cacheprog-local
      hostPath:
        path: /var/lib/flywheel-cacheprog
        type: Directory
```

The resulting object directory on the node is
`/var/lib/flywheel-cacheprog/flywheel-cacheprog/`. Use `Directory`, not
`DirectoryOrCreate`: kubelet-created directories are owned according to kubelet defaults
and are commonly unwritable by a non-root build UID. Do not work around that by making the
build container privileged or mounting a broad host path.

A `hostPath` cache is local to one node. Provision the directory on every CI node and
expect a cold local cache when a Pod moves; use a local PersistentVolume or another
operator-managed volume when direct `hostPath` access is prohibited. Kubernetes does not
account `hostPath` usage as Pod ephemeral storage, so monitor and alert on the node
filesystem separately. Kubernetes' [`hostPath` documentation](https://kubernetes.io/docs/concepts/storage/volumes/#hostpath)
also describes its security and ownership risks.

The directory may expose compiled objects between workloads that land on the same node.
Use a dedicated node pool and directory per trust boundary. If concurrent Pods share one
directory, disable helper-driven object pruning with `--prune-days 0` and perform bounded
node maintenance while builds are drained; otherwise independent helpers can prune files
another build is about to consume. Abandoned temporary files are still removed by the
helper.

## Capacity, pressure, and retention

The capacity controller reserves against:

```text
observed free - in-flight reservations - newly committed bytes - emergency headroom
```

This prevents concurrent uploads from spending the same free bytes. Bodies with no known
content length reserve in `reservation_extent_bytes` increments. Foreground permits remain
held while response bodies stream, so slow clients count against
`foreground_concurrency`.

When free space drops below the low watermark, maintenance enters reclaiming mode. It runs
bounded passes back to back until the high watermark is restored. If a pass cannot reclaim
anything, it waits one second before trying again. Outside pressure, maintenance runs every
30 seconds.

| Condition | Client behavior |
| --- | --- |
| Body exceeds `max_upload_bytes` | `413 Payload Too Large` |
| Foreground budget exhausted | `429 Too Many Requests`, `Retry-After: 1` |
| Raw artifact or Bazel CAS cannot reserve space | `507 Insufficient Storage`, `Retry-After: 1` |
| Generic HTTP or Bazel action-cache cannot reserve space | Successful write response, body not stored |
| Package body cannot reserve space | Upstream response streams to the client without caching |
| Free-space observation fails | Readiness `503`; all new reservations refused |

`expiry_seconds` is a soft retention interval, not a guaranteed minimum lifetime. During
normal maintenance, an eligible artifact read recently is requeued using the configured
`expiry_seconds`. Under pressure, maintenance treats the oldest queue heads as immediately
eligible and may reclaim them before their deadline. References never pin bodies.

Changing `expiry_seconds` takes effect on restart for new publications and later requeues.
Existing queue rows keep their current soft deadline until maintenance examines them;
lowering expiry does not perform an immediate cache-wide reschedule.

## Metrics and alerts

Replica metrics at `/metrics` are process-wide.

| Metric | Type | Meaning |
| --- | --- | --- |
| `flywheel_requests_total` | Counter | All HTTP requests, including health and metrics |
| `flywheel_http_request_duration_seconds` | Histogram | Time to response headers, labeled by method, normalized route, and status |
| `flywheel_artifact_hits_total` | Counter | Successful artifact locations |
| `flywheel_artifact_misses_total` | Counter | Artifact locations that missed |
| `flywheel_bytes_read_total` | Counter | Full logical body size attributed to each hit, not wire bytes |
| `flywheel_bytes_written_total` | Counter | Logical bytes fully staged, including a later failed commit |
| `flywheel_maintenance_reclaimed_total` | Counter | Artifacts reclaimed by maintenance |
| `flywheel_maintenance_requeued_total` | Counter | Recently used artifacts given a new deadline |
| `flywheel_build_cache_bypasses_total` | Counter | Build-cache writes accepted without storage under pressure |
| `flywheel_raw_pressure_errors_total` | Counter | Raw or CAS writes rejected for capacity |
| `flywheel_foreground_concurrency_limit` | Gauge | Configured foreground admission limit |
| `flywheel_foreground_in_flight` | Gauge | Admitted operations and active response streams |
| `flywheel_foreground_rejections_total` | Counter | Requests rejected because foreground admission was exhausted |
| `flywheel_prefetch_requests_total` | Counter | Prefetch object requests received by the shard |
| `flywheel_prefetch_responses_total` | Counter | Prefetch response headers, labeled `hit`, `miss`, or `unavailable` |
| `flywheel_prefetch_in_flight` | Gauge | Prefetch response bodies currently streaming |
| `flywheel_prefetch_transfers_total` | Counter | Prefetch bodies labeled `completed` or `cancelled` |
| `flywheel_prefetch_response_bytes_total` | Counter | Prefetch body bytes actually streamed |
| `flywheel_prefetch_transfer_duration_seconds` | Histogram | Prefetch response-body lifetime |
| `flywheel_free_observed_bytes` | Gauge | Last successful filesystem free-space reading |
| `flywheel_reserved_bytes` | Gauge | Capacity held by in-flight writes |
| `flywheel_committed_since_bytes` | Gauge | New bytes not yet included in the free-space reading |

Recommended alerts and dashboards:

- Alert when `/health/ready` remains non-200.
- Alert on sustained increases in build-cache bypasses or raw pressure errors.
- Compare observed free space with both watermarks and emergency headroom.
- Alert when reclamation rises without restoring free space, or pressure persists with no
  reclaimed artifacts.
- Track hit rate and byte throughput.
- Graph `flywheel_foreground_in_flight / flywheel_foreground_concurrency_limit` with
  `rate(flywheel_foreground_rejections_total[5m])`. A flat prefetch concurrency increase
  accompanied by foreground rejections identifies shard admission as the limit.
- Compare the prefetch in-flight gauge with transfer-duration histogram quantiles. A low
  in-flight value despite available foreground capacity means the client is not supplying
  parallel work; a full in-flight pool with rising latency means the transfer path is
  saturated.
- Collect service stdout logs and alert on repeated publication, maintenance, RocksDB, or
  free-space observation errors.

## Startup recovery and storage compatibility

Every startup performs these actions before listening:

1. Open or initialize metadata format `flywheel-cache-v1`.
2. Remove abandoned files below `artifacts/tmp/`.
3. Inspect up to `orphan_scan_limit` final files below `artifacts/sha256/` and delete those
   without metadata.

A metadata row whose body is absent remains until a read or eviction turns it into a miss
and removes the stale row. Because orphan scanning is bounded, an unreferenced final file
may survive a startup if it falls outside that scan.

This build does not migrate older or alternate layouts. An incompatible store-format
marker or record schema version fails startup. Initialize an empty data directory when a
release intentionally changes the persisted format.

## Backup and restore

Treat Flywheel as a disposable cache unless an external requirement says otherwise. There
is no supported live filesystem-copy procedure because RocksDB metadata and artifact files
must represent a coherent point in time.

For a cold copy, stop the process, copy the complete data directory, and restore both
`metadata/` and `artifacts/` together into a replica running a compatible store format.
Partial restores are safe only in the cache sense: missing bodies self-heal to misses and
orphan files may be removed by a bounded startup scan, but restored entries are not
guaranteed to remain warm.

## Kubernetes deployment with Helm

The chart at `charts/flywheel` deploys:

- a StatefulSet with one retained PVC per shard;
- a headless Service whose named port publishes ready shards through DNS SRV;
- an optional shared router Deployment and client-facing Service;
- default resource requests, restricted security contexts, startup and health probes,
  topology spreading, and PodDisruptionBudgets;
- optional HPA, Ingress, ingress NetworkPolicies, and Prometheus ServiceMonitors.

The chart requires Kubernetes 1.32 or newer so StatefulSet PVC retention is a stable API.
It defaults to `ReadWriteOncePod`, which requires a compatible CSI driver and prevents two
Pods from mounting one RocksDB data volume concurrently. Override it with `ReadWriteOnce`
only after confirming the storage system still enforces Flywheel's single-writer
requirement.

Install a pinned production image with a site-specific values file:

```yaml
image:
  digest: sha256:<image-digest>

shards:
  replicas: 3
  storage:
    className: premium-rwo
    size: 500Gi
  resources:
    requests:
      cpu: "2"
      memory: 4Gi
    limits:
      memory: 8Gi

router:
  replicas: 3
```

```text
helm upgrade --install flywheel charts/flywheel \
  --namespace cache \
  --create-namespace \
  --values production-values.yaml
```

Review `charts/flywheel/README.md` and the full `values.yaml` before rollout. In
particular:

- size low/high watermarks and emergency headroom against each shard PVC, not aggregate
  cluster capacity;
- confirm the StorageClass honors `fsGroup` or otherwise makes the data volume writable
  by UID/GID 65532;
- retain claims on scale-down and deletion unless a cold cache is explicitly acceptable;
- place shard replicas across failure domains and set disruption budgets to match the
  available node count;
- install the Prometheus Operator CRDs before enabling ServiceMonitors;
- terminate TLS and enforce access control at the edge; restrict `/metrics` and health
  endpoints if deployment metadata must remain private.

Changing `shards.config.expirySeconds` takes effect on shard restart for new publications
and future maintenance requeues; existing queue rows keep their current soft deadline until
maintenance examines them.

Ingress and service proxies must also permit the configured maximum upload size, long-lived
streaming responses, and appropriate idle timeouts. Configure buffering and body limits in
controller-specific annotations; the chart cannot select safe defaults across ingress
implementations.

Do not combine a Flywheel version update with a shard replica-count change. Update shards
one at a time, wait for semantic readiness and DNS membership convergence, and observe
router forward failures, ejections, bypasses, and ring membership. Adding or removing a
shard remaps keys without copying bodies, so a temporary drop in hit rate is expected.

The chart defaults to retained PVCs. A Helm rollback is safe only when the older Flywheel
binary accepts the store format written by the newer one. This release has no metadata
migration or compatibility shim; use a new data directory when the persisted format
changes.

Increasing `shards.storage.size` does not by itself resize an existing StatefulSet safely.
Confirm StorageClass expansion support, resize each retained PVC with an operator procedure,
and verify filesystem growth before raising capacity watermarks.

## Scaled shard router

### Routing behavior

`flywheel-router` discovers replicas from DNS SRV records and consistently hashes requests
to one owner:

```text
RUST_LOG=info flywheel-router \
  --listen 0.0.0.0:9080 \
  --srv _flywheel._tcp.flywheel-shards.cache.svc.cluster.local
```

| Flag | Environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `--listen` | `FLYWHEEL_ROUTER_LISTEN` | `127.0.0.1:9080` | Router listen address |
| `--srv` | `FLYWHEEL_ROUTER_SRV` | Required | SRV name publishing ready replicas |
| `--refresh-max` | `FLYWHEEL_ROUTER_REFRESH_MAX` | 30 seconds | Maximum DNS refresh interval and retry backoff |
| `--failure-limit` | `FLYWHEEL_ROUTER_FAILURE_LIMIT` | 1 | Consecutive send failures before owner ejection |
| `--retry-timeout` | `FLYWHEEL_ROUTER_RETRY_TIMEOUT` | 30 seconds | Ejection duration before retry |
| `--connect-timeout` | `FLYWHEEL_ROUTER_CONNECT_TIMEOUT` | 5 seconds | Backend connection timeout |
| `--idle-read-timeout` | `FLYWHEEL_ROUTER_IDLE_READ_TIMEOUT` | 60 seconds | Maximum interval with no response bytes |

Operational constraints:

- The router does not replicate data or replay a failed request against a new owner.
- Build-cache reads fail open as `404` misses, and best-effort build-cache writes (generic
  HTTP and Bazel action cache) fail open as `200` bypasses when no owner can serve them.
- Raw artifacts, Bazel CAS writes, references, and package traffic return `503` for an
  empty ring or `502` after an owner send failure.
- `/health/ready` means the router can enforce these response semantics. It remains `200`
  with an empty ring.

Use `GET /status` to inspect the ring fingerprint, last DNS refresh, last discovery error,
members, failure counts, retry times, and ejection state. `cacheprog` manifest discovery
is ordinary build-cache traffic — a GET of the manifest key, routed to its ring owner like
any other key — so it appears in the forwarding and prefetch counters, not on a dedicated
route. Monitor these router metrics:

```text
flywheel_router_requests_total
flywheel_router_forwarded_total
flywheel_router_forward_failures_total
flywheel_router_synthesized_misses_total
flywheel_router_synthesized_write_bypasses_total
flywheel_router_unavailable_total
flywheel_router_ejections_total
flywheel_router_prefetch_requests_total
flywheel_router_prefetch_hits_total
flywheel_router_prefetch_misses_total
flywheel_router_prefetch_unavailable_total
flywheel_router_prefetch_response_bytes_total
flywheel_router_prefetch_in_flight
flywheel_router_prefetch_completed_total
flywheel_router_prefetch_cancelled_total
flywheel_router_prefetch_transfer_duration_seconds
flywheel_router_forward_duration_seconds
flywheel_router_ring_members
flywheel_router_ring_ejected
```

The `prefetch` metrics describe forwarded cache requests carrying the telemetry-only
`x-flywheel-request-purpose: prefetch` header: a hit is a `2xx`, a miss a `404`, and
everything else — including degraded responses with no owner — is unavailable. The header
never changes routing, admission, or responses.

Recommended dashboards and alerts for prefetch:

- Prefetch effectiveness: graph the hit ratio (`prefetch_hits` over `prefetch_requests`)
  and `prefetch_response_bytes` alongside build duration. Alert on prefetch degradation
  (hit ratio collapsing, or `prefetch_unavailable` rising) rather than on volume.
- Foreground latency: compare shard request latency before and after raising
  `--prefetch-concurrency`; speculative traffic shares the same foreground budget on
  shards, so a too-high bound shows up as foreground `429`s and slower cache reads.

On a DNS lookup failure, the router retains the last good membership and retries with
jittered backoff. An authoritative empty SRV answer replaces the ring with an empty one.

### Shared router Deployment

The chart enables a shared router Deployment and ClusterIP Service by default. With release
name `flywheel` in Kubernetes namespace `cache`, clients use:

```text
http://flywheel.cache.svc.cluster.local
```

The router Deployment discovers
`_flywheel._tcp.flywheel-shards.cache.svc.cluster.local`. It needs DNS access but does not
use the Kubernetes API, so the chart does not grant RBAC or mount a service-account token.
Multiple routers can serve the same Service because each canonicalizes the SRV targets and
builds the same ring. During DNS convergence, different routers may briefly choose different
owners; this produces safe misses or duplicate cache copies, not shared-database
corruption.

### Pod-local router sidecar

A pod-local router removes the extra Service hop and gives each build Pod its own connection
pools and ring view. It is still only a router: it does not contain an L1 artifact cache.
`cacheprog` keeps its verified local objects in the build container's configured cache
directory.

Both the shared router Service and a pod-local router sidecar support `cacheprog` prefetch
against replicated shards: the manifest GET and every prefetch download are ordinary cache
requests routed to their ring owners. Without a router in front of the ring, cacheprog only
sees one replica's manifest and objects, and prefetch degrades to whatever that replica
holds.

Install only the shards and headless discovery Service:

```text
helm upgrade --install flywheel charts/flywheel \
  --namespace cache \
  --set router.enabled=false \
  --set service.enabled=false
```

Then add a router to each build Pod. The following fragment uses Kubernetes native sidecar
containers (`restartPolicy: Always` on an init container), which start before application
containers and stop after them:

```yaml
metadata:
  labels:
    flywheel.ctxswitch.dev/router: sidecar
spec:
  automountServiceAccountToken: false
  initContainers:
    - name: inject-cacheprog
      image: ctxsh/flywheel@sha256:<image-digest>
      command: ["cp", "/usr/local/bin/cacheprog", "/flywheel-bin/cacheprog"]
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: ["ALL"]
        seccompProfile:
          type: RuntimeDefault
      volumeMounts:
        - name: cacheprog-bin
          mountPath: /flywheel-bin
    - name: flywheel-router
      image: ctxsh/flywheel@sha256:<image-digest>
      command: ["flywheel-router"]
      restartPolicy: Always
      env:
        - name: RUST_LOG
          value: info
        - name: FLYWHEEL_ROUTER_LISTEN
          value: 0.0.0.0:9080
        - name: FLYWHEEL_ROUTER_SRV
          value: _flywheel._tcp.flywheel-shards.cache.svc.cluster.local
        - name: FLYWHEEL_ROUTER_REFRESH_MAX
          value: "30"
        - name: FLYWHEEL_ROUTER_FAILURE_LIMIT
          value: "1"
        - name: FLYWHEEL_ROUTER_RETRY_TIMEOUT
          value: "30"
        - name: FLYWHEEL_ROUTER_CONNECT_TIMEOUT
          value: "5"
        - name: FLYWHEEL_ROUTER_IDLE_READ_TIMEOUT
          value: "60"
      ports:
        - name: flywheel-router
          containerPort: 9080
      startupProbe:
        httpGet:
          path: /health/live
          port: flywheel-router
        periodSeconds: 2
        failureThreshold: 30
      readinessProbe:
        httpGet:
          path: /health/ready
          port: flywheel-router
        periodSeconds: 5
      livenessProbe:
        httpGet:
          path: /health/live
          port: flywheel-router
        periodSeconds: 10
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: ["ALL"]
        seccompProfile:
          type: RuntimeDefault
      resources:
        requests:
          cpu: 100m
          memory: 128Mi
        limits:
          memory: 512Mi
      volumeMounts:
        - name: router-tmp
          mountPath: /tmp
  containers:
    - name: build
      # Any Go build image (including Alpine or scratch): cacheprog is injected
      # as a static binary by the inject-cacheprog init container above.
      image: example/build-image@sha256:<image-digest>
      env:
        - name: GOCACHEPROG
          value: >-
            /flywheel-bin/cacheprog
            --url http://127.0.0.1:9080/build-cache/http/
            --cache-dir /var/cache
            --session ci-linux-amd64
      volumeMounts:
        - name: cacheprog-bin
          mountPath: /flywheel-bin
          readOnly: true
        - name: cacheprog
          mountPath: /var/cache
  volumes:
    - name: router-tmp
      emptyDir:
        sizeLimit: 64Mi
    - name: cacheprog-bin
      emptyDir:
        sizeLimit: 32Mi
    - name: cacheprog
      emptyDir:
        sizeLimit: 20Gi
```

That `emptyDir` is the disposable option. To retain verified local objects across build
Pods, replace only the `cacheprog` volume with the dedicated `hostPath` shown under
[Persisting the local cache on a Kubernetes node](#persisting-the-local-cache-on-a-kubernetes-node)
and keep the router's `/tmp` volume ephemeral. Match `--cache-dir` to the build container's
mount path; the router container does not need access to the local object directory.

Native sidecars are stable in Kubernetes 1.33 and enabled by default as a beta feature from
1.29. On clusters without the feature, place the same router under `containers` and make the
build entrypoint wait for `http://127.0.0.1:9080/health/live` before starting Go. The router
binds `0.0.0.0` in the example so kubelet HTTP probes can reach it; do not create a Service
for the sidecar, and use a workload NetworkPolicy when other Pods must not reach the port.

If the chart's ingress NetworkPolicy is enabled, its default shard rule admits only the
chart-managed shared routers. Authorize labeled sidecars (and Prometheus scrapers when
`monitoring.serviceMonitor.enabled` is true) explicitly:

```yaml
networkPolicy:
  enabled: true
  shards:
    additionalIngress:
      - podSelector:
          matchLabels:
            flywheel.ctxswitch.dev/router: sidecar
```

A `podSelector` alone selects sidecars in the Flywheel Kubernetes namespace. For build Pods
in another namespace, combine a `namespaceSelector` with the `podSelector`. Egress policy
must allow the sidecar to query cluster DNS and connect to shard port `8080`.

Point every client in the Pod at `127.0.0.1:9080`. Its readiness endpoint remains `200`
with an empty ring, so inspect `/status` or `flywheel_router_ring_members` when a
deployment requires warm shards before starting work.

## Troubleshooting

### The replica will not start

Check the service's stdout log stream for the first initialization error. Common causes are:

- the data directory is not writable;
- another process holds the RocksDB directory;
- the store-format marker or record version is incompatible;
- an upstream or allowed-origin URL is invalid;
- a numeric configuration value fails validation.

Do not edit RocksDB records to repair startup. The cache is disposable; preserve the old
directory for diagnosis and start with an empty directory when recovery is not required.

### Readiness is `503`

Check filesystem access, RocksDB errors, and free-space observation in the service log. A failed
free-space sensor deliberately refuses reservations. Maintenance refreshes the observation
every 30 seconds, or continuously while reclaiming.

### Writes succeed but later miss

Generic build-cache, Bazel action-cache, and package publications are best effort. They may
also report success without storing under disk pressure. Check
`flywheel_build_cache_bypasses_total`, free-space gauges, and maintenance activity. Raw and
Bazel CAS writes use the durable contract and return an error instead of bypassing.
