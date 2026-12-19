# Flywheel cache

Flywheel is a single-scope, local-first artifact cache and package proxy. Each replica
owns one local data directory containing content-addressed artifact bodies and an embedded
RocksDB metadata store, with no built-in tenancy or application-level authentication.

## Language

**Artifact**: An immutable, content-addressed byte body identified by the SHA-256 digest
of its logical (uncompressed) bytes.

**Reference**: A mutable, non-pinning alias mapping a URL-safe name to an artifact
identity. References do not protect their targets from eviction and may resolve to a miss.

**Shard**: An independent Flywheel replica owning one local data directory. Shards do not
replicate data to each other.

**Router**: The optional standalone `flywheel-router` process that discovers ready shards
via DNS SRV and forwards requests to a single owner selected by consistent hashing.

## Invariants

- Artifact identity is always the canonical lowercase SHA-256 digest of logical bytes.
- A published artifact is complete; partial bodies are never visible to readers.
- References do not pin their targets.
- Raw artifact and Bazel CAS writes are crash-durable on the accepting disk; build-cache
  and package-proxy writes are best effort.
- Flywheel serves plain, unauthenticated HTTP; network isolation, TLS termination, and
  access control belong at the deployment boundary.
- Flywheel is a cache, not a system of record; every client must be able to regenerate or
  refetch missing data.
