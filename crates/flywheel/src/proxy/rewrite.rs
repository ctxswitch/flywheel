use super::ProxyError;
use crate::transport::routes::{NPM_TARBALL_PREFIX, PYTHON_FILES_PREFIX, PYTHON_SIMPLE_PREFIX};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use html_escape::decode_html_entities;
use lol_html::{RewriteStrSettings, element, rewrite_str};
use serde_json::Value;
use std::collections::HashSet;
use url::{Origin, Url};

pub(super) fn rewrite_python_html(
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

pub(super) fn rewrite_python_json(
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

pub(super) fn rewrite_npm(
    upstream: &Url,
    bytes: &[u8],
    allowed: &HashSet<Origin>,
    public_base: &str,
) -> Result<Bytes, ProxyError> {
    let mut metadata: Value = serde_json::from_slice(bytes)
        .map_err(|error| ProxyError::Malformed(format!("invalid npm metadata: {error}")))?;
    let tarball_prefix = format!("{public_base}{NPM_TARBALL_PREFIX}");
    rewrite_npm_dist_tarballs(&mut metadata, upstream, allowed, &tarball_prefix);
    serde_json::to_vec(&metadata)
        .map(Bytes::from)
        .map_err(|error| ProxyError::Malformed(error.to_string()))
}

/// Rewrites only `dist.tarball` fields on the packument root (version objects)
/// and on each version entry under `versions`, avoiding accidental mutation of
/// unrelated JSON fields named `"tarball"`.
fn rewrite_npm_dist_tarballs(
    metadata: &mut Value,
    upstream: &Url,
    allowed: &HashSet<Origin>,
    tarball_prefix: &str,
) {
    let Some(root) = metadata.as_object_mut() else {
        return;
    };
    if let Some(dist) = root.get_mut("dist") {
        rewrite_dist_object(dist, upstream, allowed, tarball_prefix);
    }
    if let Some(versions) = root.get_mut("versions").and_then(Value::as_object_mut) {
        for version in versions.values_mut() {
            if let Some(dist) = version.get_mut("dist") {
                rewrite_dist_object(dist, upstream, allowed, tarball_prefix);
            }
        }
    }
}

fn rewrite_dist_object(
    dist: &mut Value,
    upstream: &Url,
    allowed: &HashSet<Origin>,
    tarball_prefix: &str,
) {
    let Some(tarball) = dist.get_mut("tarball") else {
        return;
    };
    if let Some(candidate) = tarball
        .as_str()
        .and_then(|candidate| upstream.join(candidate).ok())
        // A tarball the proxy would refuse to fetch keeps its real URL so the
        // client goes direct instead of getting a 403.
        .filter(|candidate| allowed.contains(&candidate.origin()))
    {
        let encoded = URL_SAFE_NO_PAD.encode(candidate.as_str());
        *tarball = Value::String(format!("{tarball_prefix}/{encoded}"));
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
