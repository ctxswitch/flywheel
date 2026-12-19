//! Internal hooks exposed solely for Criterion benchmarks, stress tests,
//! property tests, and `cargo-fuzz` targets. Not part of the public API.

use crate::{
    Flywheel,
    artifact::{ArtifactId, ArtifactMetadata, Digest, StoredEncoding},
    cache::{FreeSpace, Mode, RecentUse, SpaceLedger, SpacePolicy},
    proxy::{cargo, npm, python},
    reference::Reference,
    storage::{
        local::Reserver,
        metadata::ReferenceRecord,
        records::{decode_record, encode_record},
    },
    transport::negotiate,
};
use http::{HeaderMap, HeaderValue, header};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};
use url::{Origin, Url};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RangeSelection {
    Full,
    Partial { start: u64, end: u64 },
    Unsatisfiable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PythonRepresentation {
    Html,
    Json,
}

pub fn parse_qvalue(raw: &str) -> Option<f32> {
    negotiate::parse_qvalue(raw)
}

pub fn accepts_zstd(headers: &HeaderMap) -> bool {
    negotiate::accepts_zstd(headers)
}

pub fn accepts_zstd_value(raw: &str) -> bool {
    let mut headers = HeaderMap::new();
    if let Ok(value) = HeaderValue::from_str(raw) {
        headers.insert(header::ACCEPT_ENCODING, value);
    }
    negotiate::accepts_zstd(&headers)
}

pub fn parse_range(raw: Option<&str>, len: u64) -> RangeSelection {
    let header_value = raw.and_then(|s| HeaderValue::from_str(s).ok());
    match negotiate::parse_range(header_value.as_ref(), len) {
        negotiate::RangeSelection::Full => RangeSelection::Full,
        negotiate::RangeSelection::Partial { start, end } => RangeSelection::Partial { start, end },
        negotiate::RangeSelection::Unsatisfiable => RangeSelection::Unsatisfiable,
    }
}

pub fn negotiate_python(accept: Option<&str>) -> Option<PythonRepresentation> {
    negotiate::negotiate_python(accept).map(|rep| match rep {
        negotiate::PythonRepresentation::Html => PythonRepresentation::Html,
        negotiate::PythonRepresentation::Json => PythonRepresentation::Json,
    })
}

pub fn negotiate_npm(accept: Option<&str>) -> Option<bool> {
    negotiate::negotiate_npm(accept)
}

pub fn parse_artifact_id(algorithm: &str, digest: &str) -> Result<String, String> {
    ArtifactId::parse(algorithm, digest)
        .map(|id| id.to_string())
        .map_err(|err| err.to_string())
}

pub fn parse_reference(value: &str) -> Result<String, String> {
    Reference::parse(value)
        .map(|reference| reference.as_str().to_owned())
        .map_err(|err| err.to_string())
}

pub fn is_valid_reference(value: &str) -> bool {
    Reference::is_valid(value)
}

fn parse_allowed(origins: &[&str]) -> HashSet<Origin> {
    origins
        .iter()
        .filter_map(|origin| Url::parse(origin).ok().map(|url| url.origin()))
        .collect()
}

pub fn rewrite_python_html(
    upstream: &str,
    is_project_page: bool,
    bytes: &[u8],
    allowed_origins: &[&str],
    public_prefix: &str,
) -> Result<Vec<u8>, String> {
    let url = Url::parse(upstream).map_err(|err| err.to_string())?;
    let allowed = parse_allowed(allowed_origins);
    python::rewrite_html(&url, is_project_page, bytes, &allowed, public_prefix)
        .map(|out| out.to_vec())
        .map_err(|err| err.to_string())
}

pub fn rewrite_python_json(
    upstream: &str,
    is_project_page: bool,
    bytes: &[u8],
    allowed_origins: &[&str],
    public_prefix: &str,
) -> Result<Vec<u8>, String> {
    let url = Url::parse(upstream).map_err(|err| err.to_string())?;
    let allowed = parse_allowed(allowed_origins);
    python::rewrite_json(&url, is_project_page, bytes, &allowed, public_prefix)
        .map(|out| out.to_vec())
        .map_err(|err| err.to_string())
}

pub fn rewrite_npm_metadata(
    upstream: &str,
    bytes: &[u8],
    allowed_origins: &[&str],
    public_base: &str,
) -> Result<Vec<u8>, String> {
    let url = Url::parse(upstream).map_err(|err| err.to_string())?;
    let allowed = parse_allowed(allowed_origins);
    npm::rewrite_metadata(&url, bytes, &allowed, public_base)
        .map(|out| out.to_vec())
        .map_err(|err| err.to_string())
}

pub fn cargo_crate_download_path(name: &str, version: &str) -> Option<String> {
    cargo::crate_download_path(name, version)
}

pub fn python_split_encoded_file(encoded: &str) -> (&str, &'static str) {
    python::split_encoded_file(encoded)
}

pub fn decode_artifact_metadata(bytes: &[u8]) -> Result<(), String> {
    decode_record::<ArtifactMetadata>(bytes)
        .map(|_| ())
        .map_err(|err| err.to_string())
}

pub fn decode_reference_record(bytes: &[u8]) -> Result<(), String> {
    decode_record::<ReferenceRecord>(bytes)
        .map(|_| ())
        .map_err(|err| err.to_string())
}

pub fn roundtrip_artifact_metadata(
    content_len: u64,
    stored_len: u64,
    zstd: bool,
    durable: bool,
    created_at: u64,
    eligible_at: u64,
    content_type: Option<String>,
) -> Result<bool, String> {
    let meta = ArtifactMetadata {
        content_len,
        content_type,
        created_at,
        eligible_at,
        stored_len,
        encoding: if zstd {
            StoredEncoding::Zstd
        } else {
            StoredEncoding::Identity
        },
        durable,
    };
    let encoded = encode_record(&meta).map_err(|err| err.to_string())?;
    let decoded: ArtifactMetadata = decode_record(&encoded).map_err(|err| err.to_string())?;
    Ok(decoded == meta)
}

/// Snapshot of a `Flywheel` instance's disk-space ledger: `(free_observed, reserved, committed_since)`.
pub fn flywheel_space_snapshot(flywheel: &Flywheel) -> (u64, u64, u64) {
    let snapshot = flywheel.space_snapshot();
    (
        snapshot.free_observed,
        snapshot.reserved,
        snapshot.committed_since,
    )
}

/// Thin wrapper around the internal two-window Bloom filter for benchmarks and property tests.
pub struct RecentUseFilter(RecentUse);

impl RecentUseFilter {
    pub fn new(bits: usize) -> Self {
        Self(RecentUse::new(bits))
    }

    pub fn mark(&self, digest: [u8; 32]) {
        self.0
            .mark(ArtifactId::from_digest(Digest::from_bytes(digest)));
    }

    pub fn seen(&self, digest: [u8; 32]) -> bool {
        self.0
            .seen(ArtifactId::from_digest(Digest::from_bytes(digest)))
    }

    pub fn rotate(&self) {
        self.0.rotate();
    }
}

struct CellFreeSpace(Mutex<Option<u64>>);

impl FreeSpace for CellFreeSpace {
    fn free_bytes(&self) -> Option<u64> {
        *self.0.lock().expect("free space cell poisoned")
    }
}

/// Thin synchronous harness around `SpaceLedger` for microbenchmarks and property tests.
pub struct SpaceLedgerHarness {
    source: Arc<CellFreeSpace>,
    ledger: SpaceLedger,
}

impl SpaceLedgerHarness {
    pub fn new(initial: Option<u64>, low: u64, high: u64, headroom: u64) -> Self {
        let source = Arc::new(CellFreeSpace(Mutex::new(initial)));
        let ledger = SpaceLedger::new(
            Arc::clone(&source) as Arc<dyn FreeSpace>,
            SpacePolicy {
                low_watermark: low,
                high_watermark: high,
                emergency_headroom: headroom,
            },
        );
        Self { source, ledger }
    }

    pub fn set_free(&self, free: Option<u64>) {
        *self.source.0.lock().expect("free space cell poisoned") = free;
    }

    pub fn refresh(&self) {
        self.ledger.refresh();
    }

    pub fn try_reserve(&self, bytes: u64) -> bool {
        self.ledger.try_reserve(bytes)
    }

    pub fn release(&self, bytes: u64) {
        self.ledger.release(bytes);
    }

    pub fn commit(&self, bytes: u64) {
        self.ledger.commit(bytes);
    }

    pub fn is_reclaiming(&self) -> bool {
        self.ledger.mode() == Mode::Reclaiming
    }

    pub fn degraded(&self) -> bool {
        self.ledger.degraded()
    }

    pub fn snapshot(&self) -> (u64, u64, u64) {
        let snap = self.ledger.snapshot();
        (snap.free_observed, snap.reserved, snap.committed_since)
    }
}
