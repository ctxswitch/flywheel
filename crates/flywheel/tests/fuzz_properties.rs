//! Property-based fuzz tests running automatically under `cargo test --workspace`.
//!
//! These complement the libFuzzer targets in `fuzz/` by validating parser,
//! rewriter, ring-placement, record-codec, and space-ledger invariants across
//! randomized inputs on stable Rust in CI.

use flywheel::testing::{
    PythonRepresentation, RangeSelection, RecentUseFilter, SpaceLedgerHarness, accepts_zstd_value,
    cargo_crate_download_path, decode_artifact_metadata, decode_reference_record,
    is_valid_reference, negotiate_npm, negotiate_python, parse_artifact_id, parse_qvalue,
    parse_range, parse_reference, python_split_encoded_file, rewrite_npm_metadata,
    rewrite_python_html, rewrite_python_json, roundtrip_artifact_metadata,
};
use flywheel_common::routes::classify_route;
use flywheel_router::ring::{Ring, RingMember, key_position};
use http::Method;
use proptest::prelude::*;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

proptest! {
    #[test]
    fn fuzz_parse_qvalue_bounds_and_no_panic(input in "\\PC*") {
        if let Some(q) = parse_qvalue(&input) {
            prop_assert!(q.is_finite());
            prop_assert!((0.0..=1.0).contains(&q));
        }
    }

    #[test]
    fn fuzz_accepts_zstd_never_panics(input in "\\PC*") {
        let _ = accepts_zstd_value(&input);
    }

    #[test]
    fn fuzz_parse_range_invariants(raw in proptest::option::of("\\PC*"), len in any::<u64>()) {
        let selection = parse_range(raw.as_deref(), len);
        if let RangeSelection::Partial { start, end } = selection {
            prop_assert!(len > 0);
            prop_assert!(start <= end);
            prop_assert!(end < len);
        }
    }

    #[test]
    fn fuzz_negotiate_python_and_npm_never_panic(accept in proptest::option::of("\\PC*")) {
        let py = negotiate_python(accept.as_deref());
        let npm = negotiate_npm(accept.as_deref());
        if accept.as_deref().is_none_or(|s| s.trim().is_empty()) {
            prop_assert_eq!(py, Some(PythonRepresentation::Html));
            prop_assert_eq!(npm, Some(false));
        }
    }

    #[test]
    fn fuzz_classify_route_method_never_changes_placement(path in "\\PC*") {
        let methods = [Method::GET, Method::HEAD, Method::PUT, Method::POST, Method::DELETE];
        let baseline = classify_route(&methods[0], &path)
            .map(|id| (id.kind.to_owned(), id.id.into_owned()));
        for method in &methods[1..] {
            let current = classify_route(method, &path)
                .map(|id| (id.kind.to_owned(), id.id.into_owned()));
            prop_assert_eq!(&baseline, &current);
        }
    }

    #[test]
    fn fuzz_ring_permutation_and_dedup_invariance(
        ids in prop::collection::vec("[a-z0-9.-]{1,24}", 0..16),
        probe_keys in prop::collection::vec("[a-z0-9/_-]{1,32}", 1..16),
    ) {
        let forward: Vec<RingMember> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| RingMember {
                id: id.clone(),
                address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, (i % 250 + 1) as u8)), 8080),
            })
            .collect();
        let mut reversed = forward.clone();
        reversed.reverse();
        // Duplicate the first entry if present to ensure dedup invariance.
        if let Some(first) = forward.first().cloned() {
            reversed.push(first);
        }

        let r1 = Ring::new(forward);
        let r2 = Ring::new(reversed);
        prop_assert_eq!(r1.fingerprint(), r2.fingerprint());
        prop_assert_eq!(r1.is_empty(), r2.is_empty());

        for key in &probe_keys {
            let pos = key_position("artifact", key).unwrap();
            let o1 = r1.owner(pos).map(|m| m.id.as_str());
            let o2 = r2.owner(pos).map(|m| m.id.as_str());
            prop_assert_eq!(o1, o2);
        }
    }

    #[test]
    fn fuzz_artifact_id_and_reference_rules(alg in "\\PC{0,16}", digest in "\\PC{0,96}", reference in "\\PC{0,600}") {
        let art = parse_artifact_id(&alg, &digest);
        if art.is_ok() {
            prop_assert_eq!(alg, "sha256");
            prop_assert_eq!(digest.len(), 64);
            prop_assert!(digest.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
        }

        let valid = is_valid_reference(&reference);
        let parsed = parse_reference(&reference);
        prop_assert_eq!(valid, parsed.is_ok());
        if valid {
            prop_assert!(!reference.is_empty() && reference.len() <= 512);
            // `:` is strictly reserved for internal `build:*` / `proxy:*` namespaces.
            prop_assert!(!reference.contains(':'));
            prop_assert!(!reference.contains('/'));
        }
    }

    #[test]
    fn fuzz_proxy_rewriters_and_cargo_paths(
        raw in prop::collection::vec(any::<u8>(), 0..512),
        is_project in any::<bool>(),
        crate_name in "\\PC{0,32}",
        crate_ver in "\\PC{0,32}",
        encoded in "\\PC{0,64}",
    ) {
        let py_allowed = ["https://pypi.org", "https://files.pythonhosted.org"];
        let npm_allowed = ["https://registry.npmjs.org"];

        let _ = rewrite_python_html(
            "https://pypi.org/simple/pkg/",
            is_project,
            &raw,
            &py_allowed,
            "http://flywheel.test",
        );
        let _ = rewrite_python_json(
            "https://pypi.org/simple/pkg/",
            is_project,
            &raw,
            &py_allowed,
            "http://flywheel.test",
        );
        let _ = rewrite_npm_metadata(
            "https://registry.npmjs.org/pkg",
            &raw,
            &npm_allowed,
            "http://flywheel.test",
        );

        let (base, suffix) = python_split_encoded_file(&encoded);
        prop_assert_eq!(format!("{base}{suffix}"), encoded);

        if let Some(path) = cargo_crate_download_path(&crate_name, &crate_ver) {
            prop_assert!(path.split('/').all(|seg| !seg.is_empty() && seg != "." && seg != ".."));
            prop_assert!(!path.contains('\\'));
            prop_assert!(path.ends_with(".crate"));
        }
    }

    #[test]
    fn fuzz_npm_rewriter_never_mutates_non_dist_tarball_field(
        decoy in "https://registry\\.npmjs\\.org/[a-z0-9_-]{1,16}\\.tgz",
        real in "https://registry\\.npmjs\\.org/[a-z0-9_-]{1,16}\\.tgz",
    ) {
        let doc = serde_json::json!({
            "name": "demo",
            "tarball": decoy,
            "scripts": { "tarball": decoy },
            "versions": {
                "1.0.0": {
                    "tarball": decoy,
                    "dist": { "tarball": real }
                }
            }
        });
        let bytes = serde_json::to_vec(&doc).unwrap();
        let rewritten = rewrite_npm_metadata(
            "https://registry.npmjs.org/demo",
            &bytes,
            &["https://registry.npmjs.org"],
            "http://flywheel.test",
        )
        .unwrap();
        let out: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
        prop_assert_eq!(out["tarball"].as_str(), Some(decoy.as_str()));
        prop_assert_eq!(out["scripts"]["tarball"].as_str(), Some(decoy.as_str()));
        prop_assert_eq!(out["versions"]["1.0.0"]["tarball"].as_str(), Some(decoy.as_str()));
        prop_assert!(
            out["versions"]["1.0.0"]["dist"]["tarball"]
                .as_str()
                .unwrap()
                .starts_with("http://flywheel.test/proxy/npm/-/tarball/")
        );
    }

    #[test]
    fn fuzz_record_decoding_and_roundtrip(
        bytes in prop::collection::vec(any::<u8>(), 0..256),
        content_len in any::<u64>(),
        stored_len in any::<u64>(),
        zstd in any::<bool>(),
        durable in any::<bool>(),
        created_at in any::<u64>(),
        eligible_at in any::<u64>(),
        content_type in proptest::option::of("[a-z]+/[a-z0-9.+-]+"),
    ) {
        let art_res = decode_artifact_metadata(&bytes);
        let ref_res = decode_reference_record(&bytes);
        if bytes.first().copied() != Some(1) {
            prop_assert!(art_res.is_err());
            prop_assert!(ref_res.is_err());
        }
        let ok = roundtrip_artifact_metadata(
            content_len,
            stored_len,
            zstd,
            durable,
            created_at,
            eligible_at,
            content_type,
        )
        .unwrap();
        prop_assert!(ok);
    }

    #[test]
    fn fuzz_recent_use_mark_survives_one_rotation(
        digests in prop::collection::vec(any::<[u8; 32]>(), 1..32),
    ) {
        let filter = RecentUseFilter::new(16_384);
        for d in &digests {
            filter.mark(*d);
            prop_assert!(filter.seen(*d));
        }
        // One rotation keeps marks in the passive filter.
        filter.rotate();
        for d in &digests {
            prop_assert!(filter.seen(*d));
        }
        // Two rotations clear both filters completely.
        filter.rotate();
        filter.rotate();
        for d in &digests {
            prop_assert!(!filter.seen(*d));
        }
    }
}

#[derive(Clone, Debug)]
enum LedgerOp {
    SetFree(Option<u64>),
    Refresh,
    Reserve(u64),
    Release(u64),
    Commit(u64),
    CheckMode,
}

fn ledger_op_strategy() -> impl Strategy<Value = LedgerOp> {
    prop_oneof![
        proptest::option::of(0u64..100_000).prop_map(LedgerOp::SetFree),
        Just(LedgerOp::Refresh),
        (0u64..20_000).prop_map(LedgerOp::Reserve),
        (0u64..20_000).prop_map(LedgerOp::Release),
        (0u64..20_000).prop_map(LedgerOp::Commit),
        Just(LedgerOp::CheckMode),
    ]
}

proptest! {
    #[test]
    fn fuzz_space_ledger_invariants(
        initial in proptest::option::of(0u64..100_000),
        headroom in 0u64..10_000,
        low in 0u64..30_000,
        high_delta in 0u64..30_000,
        ops in prop::collection::vec(ledger_op_strategy(), 1..80),
    ) {
        let high = low.saturating_add(high_delta);
        let ledger = SpaceLedgerHarness::new(initial, low, high, headroom);
        let mut active_reservations: Vec<u64> = Vec::new();

        for op in ops {
            match op {
                LedgerOp::SetFree(free) => ledger.set_free(free),
                LedgerOp::Refresh => ledger.refresh(),
                LedgerOp::Reserve(bytes) => {
                    let (free_before, res_before, comm_before) = ledger.snapshot();
                    let was_degraded = ledger.degraded();
                    let ok = ledger.try_reserve(bytes);
                    if was_degraded {
                        prop_assert!(!ok, "degraded ledger must fail closed");
                    }
                    if ok {
                        active_reservations.push(bytes);
                        let (_, res_after, _) = ledger.snapshot();
                        prop_assert_eq!(res_after, res_before.saturating_add(bytes));
                        if bytes > 0 {
                            let spoken_for = res_after
                                .saturating_add(comm_before)
                                .saturating_add(headroom);
                            prop_assert!(spoken_for <= free_before);
                        }
                    }
                }
                LedgerOp::Release(hint) => {
                    if !active_reservations.is_empty() {
                        let idx = (hint as usize) % active_reservations.len();
                        let bytes = active_reservations.swap_remove(idx);
                        ledger.release(bytes);
                    }
                }
                LedgerOp::Commit(hint) => {
                    if !active_reservations.is_empty() {
                        let idx = (hint as usize) % active_reservations.len();
                        let bytes = active_reservations.swap_remove(idx);
                        ledger.commit(bytes);
                    }
                }
                LedgerOp::CheckMode => {
                    let reclaiming = ledger.is_reclaiming();
                    if ledger.degraded() {
                        prop_assert!(!reclaiming, "degraded ledger must never enter Reclaiming");
                    }
                }
            }
        }

        // Release all remaining active reservations and verify reserved drops to zero.
        for bytes in active_reservations {
            ledger.release(bytes);
        }
        let (_, reserved, _) = ledger.snapshot();
        prop_assert_eq!(reserved, 0);
    }
}
