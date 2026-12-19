//! Internal hooks exposed solely for property tests and `cargo-fuzz` targets.
//! Not part of the public API.

use crate::{
    manifest::Manifest,
    protocol::{ProtocolMessage, ProtocolReader},
    session,
};
use std::io::Cursor;
use tokio::io::BufReader;

pub fn sanitize_manifest(manifest: Manifest) -> Manifest {
    session::sanitize_manifest(manifest)
}

pub fn parse_module_path(go_mod: &str) -> Option<String> {
    session::parse_module_path(go_mod)
}

/// Drives [`ProtocolReader`] to EOF (or first framing error) over raw bytes and
/// returns `(valid_requests, invalid_messages, errored)`.
pub async fn drain_protocol_reader(bytes: &[u8]) -> (usize, usize, bool) {
    let mut reader = ProtocolReader::new(BufReader::new(Cursor::new(bytes)));
    let mut valid = 0usize;
    let mut invalid = 0usize;
    loop {
        match reader.next_message().await {
            Ok(Some(ProtocolMessage::Request { .. })) => valid += 1,
            Ok(Some(ProtocolMessage::Invalid(_))) => invalid += 1,
            Ok(None) => return (valid, invalid, false),
            Err(_) => return (valid, invalid, true),
        }
    }
}
