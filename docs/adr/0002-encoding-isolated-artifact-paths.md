# ADR 0002: Encoding-isolated artifact paths and durability promotion

- Status: Accepted
- Date: 2026-12-19

## Context

Flywheel stores raw artifacts, Bazel CAS objects, and package-proxy bodies as `Identity`
files, while generic HTTP build-cache and Bazel action-cache bodies are stored as `Zstd`
frames. All interfaces share one logical content address (the SHA-256 digest of the
uncompressed bytes).

Previously, every route wrote to the same on-disk path (`artifacts/sha256/<aa>/<bb>/<digest>`)
and skipped renaming whenever `try_exists(&final_path)` was true. This created two defects:

1. **Silent cross-encoding corruption**: an orphaned `Zstd` file left on disk without
   metadata caused a subsequent `Identity` upload of the same digest to skip renaming and
   record `encoding: Identity` pointing at compressed bytes (and vice versa).
2. **Durability and Range downgrade**: uploading body `D` via a `BestEffort`/`Zstd` build
   cache route and then uploading `D` via a `Durable`/`Identity` raw artifact or Bazel CAS
   route left the body un-fsynced and `Zstd`-encoded, silently dropping both crash
   durability and HTTP `Range` support.

## Decision

1. **Encoding-scoped paths**: `Identity` bodies are stored at
   `artifacts/sha256/<aa>/<bb>/<digest>` and `Zstd` bodies are stored at
   `artifacts/sha256/<aa>/<bb>/<digest>.zst`.
2. **Metadata-first stripe check**: under the per-artifact transition stripe, publication
   reads RocksDB metadata before trusting disk files. When metadata is absent, any existing
   file at the target path is an orphan and is atomically overwritten via `rename`.
3. **Monotonic promotion**: `ArtifactMetadata` records `durable: bool`. When a `Durable`
   or `Identity` publication meets an existing `BestEffort` or `Zstd` entry, it atomically
   installs and fsyncs the new representation, synchronously replaces the RocksDB record,
   and unlinks the superseded encoding file after commit. `Identity` entries are never
   downgraded to `Zstd`.

## Consequences

- Cross-route encoding corruption is structurally prevented, even when orphaned files
  exceed `orphan_scan_limit`.
- Raw artifact and Bazel CAS uploads always satisfy their crash-durability and `Range`
  contracts regardless of prior best-effort build-cache uploads.
- Startup orphan reconciliation scans both `<digest>` and `<digest>.zst` and removes any
  file whose `(artifact, encoding)` does not match RocksDB metadata.
