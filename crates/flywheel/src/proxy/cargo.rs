//! Cargo sparse registry protocol adapter: `config.json` generation and
//! validated crate download paths.

use crate::transport::routes::CARGO_CRATES_PREFIX;
use serde_json::{Value, json};

/// Generates the sparse registry `config.json` pointing crate downloads at the
/// resolved absolute Flywheel base URL.
pub(crate) fn config_json(public_base: &str) -> Value {
    json!({
        "dl": format!("{public_base}{CARGO_CRATES_PREFIX}"),
        "api": null,
        "auth-required": false,
    })
}

/// Validates crate name and version segments and builds the upstream download path.
pub(crate) fn crate_download_path(name: &str, version: &str) -> Option<String> {
    if !valid_segment(name) || !valid_segment(version) {
        return None;
    }
    Some(format!("{name}/{name}-{version}.crate"))
}

fn valid_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && !segment.contains('/')
        && !segment.contains('\\')
        && !segment.contains("..")
}
