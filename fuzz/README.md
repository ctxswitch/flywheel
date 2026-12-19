# Flywheel Fuzz Targets

This directory contains `cargo-fuzz` (`libFuzzer`) targets covering Flywheel's
untrusted network, parser, rewriter, routing, and wire-protocol boundaries. It
is excluded from the main Cargo workspace so stable-Rust `cargo test` and CI
builds do not require a nightly compiler or sanitizer runtime.

For in-tree property-based fuzzing that runs on stable Rust in CI, see
`crates/flywheel/tests/fuzz_properties.rs` and `crates/cacheprog/src/fuzz_test.rs`.

## Targets

| Target | Coverage |
| --- | --- |
| `http_negotiate` | RFC 9110 `parse_qvalue`, `accepts_zstd`, `parse_range`, `negotiate_python`, `negotiate_npm` |
| `route_and_ids` | `classify_route`, `key_position`, `Ring::new`/`Ring::owner`, `ArtifactId`, `Reference`, Cargo crate path validation |
| `proxy_rewrite` | PEP 503 HTML (`lol_html`) and PEP 691 JSON link rewriters, npm `dist.tarball` rewriter, Python sidecar splitter |
| `records_and_cacheprog` | Postcard durable record decoders (`ArtifactMetadata`, `ReferenceRecord`), `cacheprog` manifest sanitization, `go.mod` parser, and `ProtocolReader` JSON-lines framing |

## Running

Install `cargo-fuzz` and a nightly toolchain once:

```sh
rustup toolchain install nightly
cargo install cargo-fuzz
```

List and run targets from the repository root:

```sh
cargo +nightly fuzz list
cargo +nightly fuzz run http_negotiate -- -max_total_time=60
cargo +nightly fuzz run proxy_rewrite -- -max_total_time=60
```
