use super::ProxyError;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use html_escape::decode_html_entities;
use lol_html::{RewriteStrSettings, element, rewrite_str};
use serde_json::Value;
use std::collections::HashSet;
use url::{Origin, Url};

/// Shared route prefixes emitted by metadata rewriters and matched by HTTP handlers.
pub(crate) const PYTHON_SIMPLE_PREFIX: &str = "/proxy/python/simple";
pub(crate) const PYTHON_FILES_PREFIX: &str = "/proxy/python/files";
pub(crate) const NPM_TARBALL_SUBPATH: &str = "-/tarball/";
pub(crate) const NPM_TARBALL_PREFIX: &str = "/proxy/npm/-/tarball";
pub(crate) const CARGO_CRATES_PREFIX: &str = "/proxy/cargo/crates";

pub(super) fn rewrite_python_html(
    upstream: &Url,
    is_project_page: bool,
    bytes: &[u8],
    allowed: &HashSet<Origin>,
) -> Result<Bytes, ProxyError> {
    let html = std::str::from_utf8(bytes)
        .map_err(|_| ProxyError::Malformed("Python simple response is not UTF-8".to_owned()))?;
    let settings =
        RewriteStrSettings::new().append_element_content_handler(element!("a[href]", |element| {
            if let Some(href) = element.get_attribute("href")
                && let Ok(url) = upstream.join(&decode_html_entities(&href))
            {
                let routed = if is_project_page {
                    allowed
                        .contains(&url.origin())
                        .then(|| routed_download_url(PYTHON_FILES_PREFIX, url))
                } else {
                    upstream
                        .make_relative(&url)
                        .filter(|relative| !relative.starts_with("../"))
                        .map(|relative| {
                            format!(
                                "{PYTHON_SIMPLE_PREFIX}/{}",
                                relative.trim_start_matches("./")
                            )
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
                let routed = routed_download_url(PYTHON_FILES_PREFIX, url);
                element.set_attribute("data-provenance", &routed)?;
            }
            Ok(())
        }));
    rewrite_str(html, settings)
        .map(Bytes::from)
        .map_err(|error| ProxyError::Malformed(format!("invalid Python HTML: {error}")))
}

pub(super) fn rewrite_python_json(
    upstream: &Url,
    is_project_page: bool,
    bytes: &[u8],
    allowed: &HashSet<Origin>,
) -> Result<Bytes, ProxyError> {
    let mut metadata: Value = serde_json::from_slice(bytes)
        .map_err(|error| ProxyError::Malformed(format!("invalid Python metadata: {error}")))?;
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
                file[field] = Value::String(routed_download_url(PYTHON_FILES_PREFIX, url));
            }
        }
    }
    serde_json::to_vec(&metadata)
        .map(Bytes::from)
        .map_err(|error| ProxyError::Malformed(error.to_string()))
}

pub(super) fn rewrite_npm(
    upstream: &Url,
    bytes: &[u8],
    allowed: &HashSet<Origin>,
) -> Result<Bytes, ProxyError> {
    let mut metadata: Value = serde_json::from_slice(bytes)
        .map_err(|error| ProxyError::Malformed(format!("invalid npm metadata: {error}")))?;
    rewrite_tarballs(&mut metadata, upstream, allowed);
    serde_json::to_vec(&metadata)
        .map(Bytes::from)
        .map_err(|error| ProxyError::Malformed(error.to_string()))
}

fn rewrite_tarballs(value: &mut Value, upstream: &Url, allowed: &HashSet<Origin>) {
    match value {
        Value::Object(fields) => {
            for (name, value) in fields {
                if name == "tarball" {
                    if let Some(candidate) = value
                        .as_str()
                        .and_then(|candidate| upstream.join(candidate).ok())
                        // A tarball the proxy would refuse to fetch keeps its real
                        // URL so the client goes direct instead of getting a 403.
                        .filter(|candidate| allowed.contains(&candidate.origin()))
                    {
                        let encoded = URL_SAFE_NO_PAD.encode(candidate.as_str());
                        *value = Value::String(format!("{NPM_TARBALL_PREFIX}/{encoded}"));
                    }
                } else {
                    rewrite_tarballs(value, upstream, allowed);
                }
            }
        }
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| rewrite_tarballs(value, upstream, allowed)),
        _ => {}
    }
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
