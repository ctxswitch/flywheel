# Flywheel architecture

Flywheel is a local-first artifact cache and package proxy. Each replica stores artifact
bodies on a local filesystem and keeps artifact, reference, and eviction metadata in an
embedded RocksDB database. There is no remote storage tier, cross-replica replication, or
application-level authentication.

This document defines the service boundaries, persisted model, request paths, and
correctness rules. See [operations.md](operations.md) for configuration, monitoring, and
recovery procedures. The domain vocabulary is defined in [`CONTEXT.md`](../CONTEXT.md).

## System contract

Flywheel exposes four cache interfaces over one storage engine:

| Interface | Identity | Purpose |
| --- | --- | --- |
| Raw artifacts | SHA-256 digest | Durable storage and retrieval of exact bytes |
| References | Caller-supplied name | Mutable, non-pinning alias to an artifact digest |
| Build caches | HTTP key or Bazel hash | Regenerable compiler and action output |
| Package proxies | Protocol and upstream URL | Locally cached Go, PyPI, npm, and Cargo traffic |

The following rules apply across all four interfaces:

- Artifact identity is the SHA-256 digest of the logical, uncompressed bytes.
- A published artifact is complete. Partial bodies are never visible to readers.
- References do not pin their targets. A reference may become a miss after eviction.
- Reads have no remote fallback. Package proxy misses are the exception because the proxy
  fetches its configured upstream as part of the request.
- Local disk loss loses the cache. Durability levels describe crash behavior on the same
  disk, not replication or backup.
- Flywheel serves plain, unauthenticated HTTP. Network isolation, TLS termination, and
  access control belong at the deployment boundary.

## Component boundaries

```text
client
  |
  v
HTTP transport
  |
  +-----> CacheService
  |           |
  |           +-----> SpaceLedger
  |           +-----> RocksMetadata
  |           +-----> ArtifactFiles
  |
  +-----> ProxyService -----> package upstreams
              |
              +-------------> CacheService
```

| Component | Responsibility |
| --- | --- |
| HTTP transport | Routing, input validation, range handling, response status, and foreground admission |
| `CacheService` | Artifact staging, publication, lookup, references, recency, eviction, and reconciliation |
| `ProxyService` | Upstream policy, redirects, revalidation, request coalescing, response rewriting, and cache passthrough |
| `SpaceLedger` | Capacity reservation and the normal/reclaiming state machine |
| `RocksMetadata` | Atomic metadata transitions and ordered eviction queue |
| `ArtifactFiles` | Temporary files, content-addressed final paths, fsync, rename, and streaming reads |

HTTP handlers do not manipulate RocksDB or artifact files directly. Cache mutations pass
through `CacheService`, and metadata transitions are expressed as complete RocksDB
operations rather than general key/value access.

## Startup and readiness

`Flywheel::open` completes the following sequence before it returns an application router:

1. Validate configuration and create the data directory.
2. Open the RocksDB metadata store and verify its store-format marker.
3. Open the artifact filesystem root.
4. Construct capacity accounting and cache services.
5. Remove abandoned temporary files and perform bounded orphan reconciliation.
6. Construct the package proxy and foreground admission semaphore.

The process binds its listener only after this sequence succeeds. Runtime readiness checks
RocksDB health, the artifact root, and free-space observation. A failed free-space reading
makes the replica not ready and closes write admission until observation recovers.

## Persisted storage

### Store format

The metadata format marker is:

```text
flywheel-cache-v1
```

Every serialized record starts with schema version byte `1`, followed by a Postcard
payload. An unknown format marker or record version is rejected. There is no migration,
legacy layout detection, or compatibility read path.

RocksDB uses these column families and keys:

| Column family | Key bytes | Value |
| --- | --- | --- |
| `meta` | `store-format` | Store format marker |
| `artifacts` | 32-byte digest | Versioned artifact metadata |
| `references` | UTF-8 reference | Versioned artifact binding |
| `eviction` | 8-byte big-endian eligibility time + 32-byte digest | Empty |

### Artifact files

The filesystem layout is:

```text
<data-dir>/
  metadata/                       RocksDB files
  artifacts/
    tmp/
      <upload-ulid>.part
    sha256/
      <digest[0..2]>/
        <digest[2..4]>/
          <full-digest>           Identity-encoded body
          <full-digest>.zst       Zstandard-encoded body
```

## Artifact publication

### Staging and admission

Each admitted upload stages its own body. Concurrent writes of identical bytes may perform
duplicate staging work, but content addressing deduplicates their final file.

Publication proceeds in this order:

1. Acquire a foreground permit.
2. Reserve disk capacity before consuming the body. Known lengths reserve up front;
   unknown lengths grow the reservation in configured extents.
3. Stream to a temporary file under `artifacts/tmp/` while hashing the logical bytes and
   enforcing `max_upload_bytes`.
4. Finish the selected on-disk encoding and verify the computed digest when the route
   supplied one.
5. Acquire the transition stripe for the artifact identity and inspect existing metadata.
6. Atomically rename the complete temporary file to its encoding-scoped path (`<digest>`
   for `Identity`, `<digest>.zst` for `Zstd`), overwriting orphans or promoting a
   `BestEffort`/`Zstd` entry when a `Durable`/`Identity` upload arrives.
7. Commit the artifact record, eviction row, and optional reference in one RocksDB batch
   (and unlink any superseded encoding file after commit).
8. Convert the reservation to committed usage and return success.

The file rename happens before the metadata record becomes visible. A crash can leave a
temporary file or a final file without metadata, but it cannot expose a partial body as a
cache hit.

Transition stripes are a fixed set of mutexes selected by artifact identity. They serialize
only the rename-and-metadata transition. Hashing, compression, downloads, and file
deletion remain outside the stripe.

### Encoding and durability

| Route class | Stored encoding | Commit contract |
| --- | --- | --- |
| Raw artifact | Identity | Durable |
| Bazel content-addressable store | Identity | Durable |
| Generic HTTP build cache | Zstandard | Best effort |
| Bazel action cache | Zstandard | Best effort |
| Package proxy | Identity | Best effort |

A durable publication fsyncs the body, atomically renames it, fsyncs the containing
directory, and synchronously commits the RocksDB batch before acknowledging success.
Best-effort publications skip those sync operations because clients can regenerate or
refetch the data.

The digest and logical content length always describe the uncompressed bytes. Metadata
also records the stored length so reservations, response framing, and eviction use the
actual on-disk size.

## Reads and representations

A lookup reads artifact metadata, opens the final path, and returns the open file. The
response holds no cache lock while streaming. If the body is missing, the lookup deletes
the stale metadata and reports a miss. If eviction unlinks a file after it has been opened,
the existing descriptor remains readable until the response releases it.

Identity bodies support one HTTP byte range and advertise `Accept-Ranges: bytes`.
Syntactically invalid, multipart, overflowing, or unsupported ranges are ignored and
receive a full response. A valid range that cannot overlap the body returns `416`.

Zstandard build-cache bodies have two representations:

- Clients that advertise `Accept-Encoding: zstd` receive the stored frame directly.
- Other clients receive the complete logical body decompressed while streaming.

Ranges are ignored for compressed bodies. `HEAD` always describes the negotiated full
representation and ignores `Range`.

## References and build-cache keys

References map a URL-safe name to an artifact identity. Binding a reference does not
require the artifact to exist locally, and the binding does not prevent eviction. This
allows references to survive independent artifact placement in a scaled deployment, at
the cost of ordinary misses when their target is absent.

Generic HTTP keys and Bazel action-cache hashes are implemented as internal references to
content-addressed bodies. Two logical keys that produce identical bytes share one file.
Bazel CAS and raw artifact routes address the digest directly and therefore share the same
body.

The `cacheprog` client warms its local object directory before Go asks, as an optimization
for Go's `GOCACHEPROG` protocol. Prefetch is ordinary cache traffic issued early and in
parallel, not a separate protocol. Discovery is one such request: the session manifest
lives under a build-cache key derived from the session label, so cacheprog bootstraps with
a plain `GET /build-cache/http/go-manifest-<hash>` — the same request its close-time
manifest update issues — and the routing layer sends it to the key's ring owner like any
other. The authoritative copy is whatever the route serves; a lost manifest just means one
cold build before the next close rehydrates it. Cacheprog then issues one ordinary
`GET /build-cache/http/go-<action>` per distinct predicted output from a bounded worker
pool. Zero-size outputs never touch the network: every zero-size action shares the one
empty object, which cacheprog synthesizes locally. A foreground get for an object a worker is actively downloading waits for that download
rather than repeating it (while overtaking queued-but-unstarted items to avoid head-of-line
blocking), and a queued worker that finds its object already on disk skips the fetch, so
each object crosses the network at most once per session. Speculative GETs carry a
telemetry-only request-purpose header so the router can count them separately; the header
changes nothing else.

Every prefetched body is verified against the manifest before it enters the helper's local
cache, and every failure — empty ring, missing or invalid manifest, failed download —
degrades to fewer warm objects. Correctness never depends on the prediction or manifest.

## Package proxy

Each package request is normalized to an internal proxy reference. A fresh reference
resolves to a local artifact. A miss or stale reference enters a single-flight section
keyed by reference, rechecks the cache, and then fetches upstream. Concurrent requests for
the same package coordinate one upstream fetch.

Upstream redirects are followed only to configured or protocol-approved origins. Incoming
client headers are not forwarded upstream. Successful bodies are published through
`CacheService`; if capacity admission fails, the untouched upstream stream passes directly
to the client without a second fetch.

Python Simple API and npm metadata contain client-facing download locations. Flywheel
rewrites those download links once on upstream fetch and caches the rewritten document
(keyed with a fingerprint of the protocol's allowed-origin policy and resolved public base
URL), so subsequent cache hits stream straight from disk without re-parsing HTML or JSON.

Python HTML and JSON representations are negotiated and cached independently. HTML is
parsed before anchor and provenance attributes are changed; JSON rewriting changes only
distribution and provenance URL fields. Distribution hash fragments remain visible to the
client. Core metadata and signature suffixes are translated back to their upstream
companion files when the client follows a rewritten link.

npm full metadata and abbreviated install metadata are also separate cache variants.
`dist.tarball` fields are rewritten to absolute URLs using `--public-url` (falling back to
the request `Host`), including scoped packages. Cargo's generated `config.json` points
crate downloads to absolute `<public-base>/proxy/cargo/crates` with `"auth-required":
false`. Go module responses and Cargo sparse index entries require no payload transformation.

The proxy boundary is package acquisition: Go module reads, the Python Simple API, npm
install metadata and tarballs, and Cargo sparse reads. Publishing, account management,
registry search, npm audit, Cargo web APIs, direct VCS access, and checksum databases are
not proxied.

## Capacity and maintenance

`SpaceLedger` tracks one coherent capacity snapshot:

```text
admissible bytes = observed free space
                 - in-flight reservations
                 - bytes committed since observation
                 - emergency headroom
```

The snapshot is protected by one mutex so a free-space refresh cannot lose a concurrent
commit. A reservation is released only after a temporary file is known to be absent.
Cancellation and cleanup failures are accounted as committed until a later filesystem
observation corrects the conservative estimate.

The controller starts reclaiming when free space reaches the low watermark and remains in
that state until free space reaches the high watermark. Under pressure:

- Raw artifact and Bazel CAS writes return `507 Insufficient Storage`.
- Generic and Bazel action-cache writes report protocol-compatible success without storing.
- Package responses stream from upstream without being cached.

Every artifact receives a soft eviction deadline based on the configured `expiry_seconds`.
Maintenance scans the ordered eviction queue up to its candidate and byte budgets.

In normal operation, an eligible artifact seen in the recent-use Bloom filters receives a
new soft deadline. Under disk pressure, maintenance treats the oldest queue heads as
immediately eligible regardless of recency or deadline, reclaiming them toward the high
watermark. References do not affect either decision. This contract is recorded in
[ADR 0001](adr/0001-keep-recency-aware-eviction.md).

## Recovery and failure model

Startup removes temporary files and inspects up to `orphan_scan_limit` final files. A final
file without metadata is deleted. Metadata without a file is repaired lazily on the next
read or eviction.

| Failure point | Observable result |
| --- | --- |
| Before final rename | No hit; startup removes the temporary file |
| After rename, before metadata commit | No hit; bounded reconciliation removes the orphan file if encountered |
| Metadata exists but body is missing | Next read or eviction removes stale metadata and reports a miss |
| Process crash after durable acknowledgement | Raw or CAS body and metadata remain on the same disk |
| Process crash after best-effort acknowledgement | The next request may hit or may self-heal to a miss |
| Disk loss | All data on that replica is lost |

## Scaled deployment boundary

The optional standalone `flywheel-router` binary places request traffic across replicas with
a consistent hash derived from the route's semantic identity. Raw artifacts and Bazel CAS
objects with the same digest select the same owner. The router does not replicate data or
retry a failed request on a new owner.

When no owner is available, build-cache reads degrade to misses and best-effort build-cache
writes (generic HTTP and Bazel action cache) degrade to successful bypasses. Raw artifacts,
Bazel CAS writes, references, and package traffic return a gateway or availability error.
The router's readiness endpoint means that the process can serve this degradation contract;
ring membership must be monitored separately.

## Source map

| Area | Primary source |
| --- | --- |
| Shared clock, headers, routes, HTTP/telemetry plumbing | `crates/flywheel-common/src/` |
| Process wiring, CLI, and nested configuration | `crates/flywheel/src/lib.rs`, `crates/flywheel/src/main.rs`, `crates/flywheel/src/config.rs` |
| HTTP API and RFC 9110 negotiation | `crates/flywheel/src/transport/http/`, `crates/flywheel/src/transport/negotiate.rs` |
| Cache publication, lookup, and maintenance | `crates/flywheel/src/cache/service/` |
| Capacity accounting | `crates/flywheel/src/cache/space.rs` |
| Recency tracking | `crates/flywheel/src/cache/recent_use.rs` |
| Transition stripes | `crates/flywheel/src/cache/stripes.rs` |
| Artifact filesystem and reservations | `crates/flywheel/src/storage/local/artifact_files.rs`, `crates/flywheel/src/storage/local/reservation.rs` |
| RocksDB schema and transitions | `crates/flywheel/src/storage/metadata/rocksdb.rs` |
| Record encoding | `crates/flywheel/src/storage/records.rs` |
| Package proxy and per-protocol adapters | `crates/flywheel/src/proxy/` (`go.rs`, `python.rs`, `npm.rs`, `cargo.rs`, `upstream.rs`, `single_flight.rs`) |
| Standalone shard router | `crates/flywheel-router/src/` |
| Standalone Go cache helper and session manifest | `crates/cacheprog/src/` |
| Shard metrics | `crates/flywheel/src/telemetry.rs` |
