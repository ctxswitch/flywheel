use super::{
    AppState, ForegroundPermit, acquire_foreground, artifacts::serve_located_artifact,
    body_with_permit, busy_response,
};
use crate::{
    proxy::{Protocol, ProxyError, ProxyOutcome, Transform},
    transport::routes::{CARGO_CRATES_PREFIX, NPM_TARBALL_SUBPATH},
};
use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Deserialize)]
pub(super) struct ProxyPath {
    path: String,
}

#[derive(Deserialize)]
pub(super) struct EncodedPath {
    encoded: String,
}

#[derive(Deserialize)]
pub(super) struct CargoCratePath {
    #[serde(rename = "crate")]
    name: String,
    version: String,
}

pub(super) async fn go(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ProxyPath>,
) -> Response {
    fetch(&state, Protocol::Go, &path.path, Transform::None).await
}

pub(super) async fn python_simple(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ProxyPath>,
    headers: HeaderMap,
) -> Response {
    fetch_python_simple(&state, &path.path, &headers).await
}

pub(super) async fn python_simple_root(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    fetch_python_simple(&state, "", &headers).await
}

async fn fetch_python_simple(state: &Arc<AppState>, path: &str, headers: &HeaderMap) -> Response {
    let accept = headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok());
    let Some(transform) = Transform::python_simple(path, accept) else {
        return StatusCode::NOT_ACCEPTABLE.into_response();
    };
    fetch(state, Protocol::Python, path, transform).await
}

pub(super) async fn python_file(
    State(state): State<Arc<AppState>>,
    Path(path): Path<EncodedPath>,
) -> Response {
    let (encoded, suffix) = [".metadata", ".asc"]
        .into_iter()
        .find_map(|suffix| {
            path.encoded
                .strip_suffix(suffix)
                .map(|encoded| (encoded, suffix))
        })
        .unwrap_or((&path.encoded, ""));
    fetch_encoded(&state, Protocol::Python, encoded, suffix).await
}

pub(super) async fn npm(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ProxyPath>,
    headers: HeaderMap,
) -> Response {
    if let Some(encoded) = path.path.strip_prefix(NPM_TARBALL_SUBPATH) {
        return fetch_encoded(&state, Protocol::Npm, encoded, "").await;
    }
    let accept = headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok());
    let Some(transform) = Transform::npm_metadata(accept) else {
        return StatusCode::NOT_ACCEPTABLE.into_response();
    };
    fetch(&state, Protocol::Npm, &path.path, transform).await
}

pub(super) async fn cargo_index(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ProxyPath>,
) -> Response {
    fetch(&state, Protocol::CargoIndex, &path.path, Transform::None).await
}

pub(super) async fn cargo_config() -> Response {
    Json(serde_json::json!({
        "dl": CARGO_CRATES_PREFIX,
        "api": null,
        "auth-required": false,
    }))
    .into_response()
}

pub(super) async fn cargo_crate(
    State(state): State<Arc<AppState>>,
    Path(path): Path<CargoCratePath>,
) -> Response {
    fetch_cargo_crate(&state, &path.name, &path.version).await
}

async fn fetch_cargo_crate(state: &Arc<AppState>, name: &str, version: &str) -> Response {
    if name.is_empty() || version.is_empty() || name.contains('/') || version.contains('/') {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let path = format!("{name}/{name}-{version}.crate");
    fetch(state, Protocol::CargoCrate, &path, Transform::None).await
}

async fn fetch(
    state: &Arc<AppState>,
    protocol: Protocol,
    path: &str,
    transform: Transform,
) -> Response {
    let Some(permit) = acquire_foreground(state) else {
        return busy_response();
    };
    match state.proxy.fetch(protocol, path, transform).await {
        Ok(outcome) => outcome_response(outcome, permit).await,
        Err(error) => proxy_failure(error),
    }
}

async fn fetch_encoded(
    state: &Arc<AppState>,
    protocol: Protocol,
    encoded: &str,
    suffix: &str,
) -> Response {
    let Some(permit) = acquire_foreground(state) else {
        return busy_response();
    };
    match state
        .proxy
        .fetch_encoded_url(protocol, encoded, suffix)
        .await
    {
        Ok(outcome) => outcome_response(outcome, permit).await,
        Err(error) => proxy_failure(error),
    }
}

async fn outcome_response(outcome: ProxyOutcome, permit: ForegroundPermit) -> Response {
    match outcome {
        ProxyOutcome::Artifact(located) => {
            serve_located_artifact(located, &HeaderMap::new(), false, permit).await
        }
        ProxyOutcome::Upstream {
            status,
            body,
            content_type,
        } => upstream_response(status, content_type, Body::from(body)),
        ProxyOutcome::UpstreamStream {
            status,
            body,
            content_type,
        } => upstream_response(status, content_type, body_with_permit(body, permit)),
    }
}

/// Passes an upstream response through unchanged apart from its content type, whether
/// the body was buffered or is being streamed past the cache under disk pressure.
fn upstream_response(status: StatusCode, content_type: Option<String>, body: Body) -> Response {
    let mut builder = Response::builder().status(status);
    if let Some(content_type) = content_type {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    builder.body(body).unwrap()
}

fn proxy_failure(error: ProxyError) -> Response {
    match error {
        ProxyError::Busy => busy_response(),
        ProxyError::DisallowedOrigin => StatusCode::FORBIDDEN.into_response(),
        ProxyError::InvalidEncodedUrl | ProxyError::Url(_) | ProxyError::Malformed(_) => {
            StatusCode::BAD_GATEWAY.into_response()
        }
        error => {
            tracing::warn!(error = %error, "package upstream request failed");
            StatusCode::BAD_GATEWAY.into_response()
        }
    }
}
