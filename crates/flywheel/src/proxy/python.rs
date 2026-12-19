//! Python Simple Repository API (PEP 503 / PEP 691) protocol adapter:
//! representation negotiation, sidecar suffix extraction, and HTML/JSON link rewriting.

use super::{MetadataTransform, ProxyError, Transform};
use crate::transport::{
    negotiate::{PythonRepresentation, negotiate_python},
    routes::{PYTHON_FILES_PREFIX, PYTHON_SIMPLE_PREFIX},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use html_escape::decode_html_entities;
use lol_html::{RewriteStrSettings, element, rewrite_str};
use serde_json::Value;
use std::collections::HashSet;
use url::{Origin, Url};

/// Public download origins that trusted Python indexes point at even when the
/// index itself lives elsewhere (PyPI's simple index links files.pythonhosted.org).
pub(super) const DOWNLOAD_ORIGINS: &[&str] = &["https://files.pythonhosted.org"];

/// Negotiates the Simple API representation (`HTML` vs `JSON`) from `Accept`.
pub(crate) fn simple_transform(path: &str, accept: Option<&str>) -> Option<Transform> {
    let is_project_page = !path.trim_matches('/').is_empty();
    let metadata = match negotiate_python(accept)? {
        PythonRepresentation::Html => MetadataTransform::PythonHtml { is_project_page },
        PythonRepresentation::Json => MetadataTransform::PythonJson { is_project_page },
    };
    Some(Transform::Metadata(metadata))
}

/// Splits an encoded Python distribution target into `(encoded_url, sidecar_suffix)`
/// for `.metadata` and `.asc` companion files.
pub(crate) fn split_encoded_file(encoded: &str) -> (&str, &'static str) {
    [".metadata", ".asc"]
        .into_iter()
        .find_map(|suffix| encoded.strip_suffix(suffix).map(|base| (base, suffix)))
        .unwrap_or((encoded, ""))
}

pub(super) fn rewrite_html(
    upstream: &Url,
    is_project_page: bool,
    bytes: &[u8],
    allowed: &HashSet<Origin>,
    public_prefix: &str,
) -> Result<Bytes, ProxyError> {
    let html = std::str::from_utf8(bytes)
        .map_err(|_| ProxyError::Malformed("Python simple response is not UTF-8".to_owned()))?;
    let files_prefix = format!("{public_prefix}{PYTHON_FILES_PREFIX}");
    let simple_prefix = format!("{public_prefix}{PYTHON_SIMPLE_PREFIX}");
    let settings =
        RewriteStrSettings::new().append_element_content_handler(element!("a[href]", |element| {
            if let Some(href) = element.get_attribute("href")
                && let Ok(url) = upstream.join(&decode_html_entities(&href))
            {
                let routed = if is_project_page {
                    allowed
                        .contains(&url.origin())
                        .then(|| routed_download_url(&files_prefix, url))
                } else {
                    upstream
                        .make_relative(&url)
                        .filter(|relative| !relative.starts_with("../"))
                        .map(|relative| {
                            format!("{simple_prefix}/{}", relative.trim_start_matches("./"))
                        })
                };
                if let Some(routed) = routed {
                    element.set_attribute("href", &routed)?;
                }
            }
            if is_project_page
                && let Some(provenance) = element.get_attribute("data-provenance")
                && let Ok(url) = upstream.join(&decode_html_entities(&provenance))
                && allowed.contains(&url.origin())
            {
                let routed = routed_download_url(&files_prefix, url);
                element.set_attribute("data-provenance", &routed)?;
            }
            Ok(())
        }));
    rewrite_str(html, settings)
        .map(Bytes::from)
        .map_err(|error| ProxyError::Malformed(format!("invalid Python HTML: {error}")))
}

pub(super) fn rewrite_json(
    upstream: &Url,
    is_project_page: bool,
    bytes: &[u8],
    allowed: &HashSet<Origin>,
    public_prefix: &str,
) -> Result<Bytes, ProxyError> {
    let mut metadata: Value = serde_json::from_slice(bytes)
        .map_err(|error| ProxyError::Malformed(format!("invalid Python metadata: {error}")))?;
    let files_prefix = format!("{public_prefix}{PYTHON_FILES_PREFIX}");
    if is_project_page && let Some(files) = metadata.get_mut("files").and_then(Value::as_array_mut)
    {
        for file in files {
            for field in ["url", "provenance"] {
                let Some(url) = file
                    .get(field)
                    .and_then(Value::as_str)
                    .and_then(|candidate| upstream.join(candidate).ok())
                    .filter(|candidate| allowed.contains(&candidate.origin()))
                else {
                    continue;
                };
                file[field] = Value::String(routed_download_url(&files_prefix, url));
            }
        }
    }
    serde_json::to_vec(&metadata)
        .map(Bytes::from)
        .map_err(|error| ProxyError::Malformed(error.to_string()))
}

fn routed_download_url(route: &str, mut upstream: Url) -> String {
    let fragment = upstream.fragment().map(str::to_owned);
    upstream.set_fragment(None);
    let encoded = URL_SAFE_NO_PAD.encode(upstream.as_str());
    let mut routed = format!("{route}/{encoded}");
    if let Some(fragment) = fragment {
        routed.push('#');
        routed.push_str(&fragment);
    }
    routed
}
