//! npm registry protocol adapter: install-v1 vs full metadata negotiation,
//! tarball subpath detection, and targeted `dist.tarball` rewriting.

use super::{MetadataTransform, ProxyError, Transform};
use crate::transport::{
    negotiate::negotiate_npm,
    routes::{NPM_TARBALL_PREFIX, NPM_TARBALL_SUBPATH},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use serde_json::Value;
use std::collections::HashSet;
use url::{Origin, Url};

/// Extracts the base64url-encoded tarball URL when an npm path targets Flywheel's
/// rewritten tarball route (`-/tarball/<encoded>`).
pub(crate) fn strip_tarball_subpath(path: &str) -> Option<&str> {
    path.strip_prefix(NPM_TARBALL_SUBPATH)
}

/// Negotiates abbreviated (`install-v1`) vs full npm packument metadata from `Accept`.
pub(crate) fn metadata_transform(accept: Option<&str>) -> Option<Transform> {
    negotiate_npm(accept)
        .map(|abbreviated| Transform::Metadata(MetadataTransform::Npm { abbreviated }))
}

pub(crate) fn rewrite_metadata(
    upstream: &Url,
    bytes: &[u8],
    allowed: &HashSet<Origin>,
    public_base: &str,
) -> Result<Bytes, ProxyError> {
    let mut metadata: Value = serde_json::from_slice(bytes)
        .map_err(|error| ProxyError::Malformed(format!("invalid npm metadata: {error}")))?;
    let tarball_prefix = format!("{public_base}{NPM_TARBALL_PREFIX}");
    rewrite_dist_tarballs(&mut metadata, upstream, allowed, &tarball_prefix);
    serde_json::to_vec(&metadata)
        .map(Bytes::from)
        .map_err(|error| ProxyError::Malformed(error.to_string()))
}

/// Rewrites only `dist.tarball` fields on the packument root (version objects)
/// and on each version entry under `versions`, avoiding accidental mutation of
/// unrelated JSON fields named `"tarball"`.
fn rewrite_dist_tarballs(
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
