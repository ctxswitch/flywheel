use super::{
    manifest::{MANIFEST_VERSION, Manifest, ManifestEntry},
    session::{parse_module_path, sanitize_manifest},
    testing::drain_protocol_reader,
};
use proptest::prelude::*;
use std::collections::HashMap;

proptest! {
    #[test]
    fn fuzz_sanitize_manifest_never_admits_unsafe_keys(
        entries in prop::collection::vec(
            ("\\PC{0,140}", "\\PC{0,80}", any::<u64>(), any::<u64>()),
            0..32
        )
    ) {
        let mut map = HashMap::new();
        for (action, output, size, last_seen) in entries {
            map.insert(action, ManifestEntry { output, size, last_seen });
        }
        let cleaned = sanitize_manifest(Manifest {
            version: MANIFEST_VERSION,
            entries: map,
        });
        for (action, entry) in &cleaned.entries {
            prop_assert!(!action.is_empty() && action.len() <= 128);
            prop_assert!(action.len().is_multiple_of(2));
            prop_assert!(action.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
            prop_assert_eq!(entry.output.len(), 64);
            prop_assert!(entry.output.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
            prop_assert!(!entry.output.contains('/') && !entry.output.contains('\\'));
            prop_assert!(!entry.output.contains(".."));
        }
    }

    #[test]
    fn fuzz_parse_module_path_never_panics_or_returns_empty(go_mod in "\\PC{0,512}") {
        if let Some(module) = parse_module_path(&go_mod) {
            prop_assert!(!module.is_empty());
        }
    }

    #[test]
    fn fuzz_protocol_reader_arbitrary_bytes_never_panics(
        bytes in prop::collection::vec(any::<u8>(), 0..512)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let _ = rt.block_on(drain_protocol_reader(&bytes));
    }
}
