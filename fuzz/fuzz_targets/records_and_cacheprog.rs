#![no_main]

use cacheprog::{
    manifest::Manifest,
    testing::{drain_protocol_reader, parse_module_path, sanitize_manifest},
};
use flywheel::testing::{decode_artifact_metadata, decode_reference_record};
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("fuzz tokio runtime")
    })
}

fuzz_target!(|data: &[u8]| {
    let _ = decode_artifact_metadata(data);
    let _ = decode_reference_record(data);

    if let Ok(manifest) = serde_json::from_slice::<Manifest>(data) {
        let cleaned = sanitize_manifest(manifest);
        for (action, entry) in &cleaned.entries {
            assert!(!action.is_empty() && action.len() <= 128 && action.len() % 2 == 0);
            assert_eq!(entry.output.len(), 64);
            assert!(!entry.output.contains('/') && !entry.output.contains('\\'));
        }
    }

    if let Ok(text) = std::str::from_utf8(data) {
        if let Some(module) = parse_module_path(text) {
            assert!(!module.is_empty());
        }
    }

    let _ = runtime().block_on(drain_protocol_reader(data));
});
