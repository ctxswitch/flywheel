use super::{
    AppState, ForegroundPermit, acquire_foreground, artifacts::serve_located_artifact,
    body_with_permit, busy_response,
};
use crate::{
    proxy::{Protocol, ProxyError, ProxyOutcome, Transform, cargo, go, npm, python},
    transport::joined_header,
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
    headers: HeaderMap,
) -> Response {
    let Some(permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    match go::fetch(&state.proxy, &path.path).await {
        Ok(outcome) => outcome_response(outcome, &headers, false, permit).await,
        Err(error) => proxy_failure(error),
    }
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
    let accept = joined_header(headers, header::ACCEPT);
    let Some(transform) = python::simple_transform(path, accept.as_deref()) else {
        return StatusCode::NOT_ACCEPTABLE.into_response();
    };
    fetch(
        state,
        Protocol::Python,
        path,
        transform,
        headers,
        None,
        true,
    )
    .await
}

pub(super) async fn python_file(
    State(state): State<Arc<AppState>>,
    Path(path): Path<EncodedPath>,
    headers: HeaderMap,
) -> Response {
    let (encoded, suffix) = python::split_encoded_file(&path.encoded);
    fetch_encoded(&state, Protocol::Python, encoded, suffix, &headers).await
}

pub(super) async fn npm(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ProxyPath>,
    headers: HeaderMap,
) -> Response {
    if let Some(encoded) = npm::strip_tarball_subpath(&path.path) {
        return fetch_encoded(&state, Protocol::Npm, encoded, "", &headers).await;
    }
    let accept = joined_header(&headers, header::ACCEPT);
    let Some(transform) = npm::metadata_transform(accept.as_deref()) else {
        return StatusCode::NOT_ACCEPTABLE.into_response();
    };
    let Some(public_base) = state.proxy.resolve_public_base(&headers) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    fetch(
        &state,
        Protocol::Npm,
        &path.path,
        transform,
        &headers,
        Some(public_base.as_str()),
        true,
    )
    .await
}

pub(super) async fn cargo_index(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ProxyPath>,
    headers: HeaderMap,
) -> Response {
    fetch(
        &state,
        Protocol::CargoIndex,
        &path.path,
        Transform::None,
        &headers,
        None,
        false,
    )
    .await
}

pub(super) async fn cargo_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let Some(public_base) = state.proxy.resolve_public_base(&headers) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    Json(cargo::config_json(&public_base)).into_response()
}

pub(super) async fn cargo_crate(
    State(state): State<Arc<AppState>>,
    Path(path): Path<CargoCratePath>,
    headers: HeaderMap,
) -> Response {
    let Some(download_path) = cargo::crate_download_path(&path.name, &path.version) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    fetch(
        &state,
        Protocol::CargoCrate,
        &download_path,
        Transform::None,
        &headers,
        None,
        false,
    )
    .await
}

async fn fetch(
    state: &Arc<AppState>,
    protocol: Protocol,
    path: &str,
    transform: Transform,
    headers: &HeaderMap,
    public_base: Option<&str>,
    vary_accept: bool,
) -> Response {
    let Some(permit) = acquire_foreground(state) else {
        return busy_response();
    };
    match state
        .proxy
        .fetch(protocol, path, transform, public_base)
        .await
    {
        Ok(outcome) => outcome_response(outcome, headers, vary_accept, permit).await,
        Err(error) => proxy_failure(error),
    }
}

async fn fetch_encoded(
    state: &Arc<AppState>,
    protocol: Protocol,
    encoded: &str,
    suffix: &str,
    headers: &HeaderMap,
) -> Response {
    let Some(permit) = acquire_foreground(state) else {
        return busy_response();
    };
    match state
        .proxy
        .fetch_encoded_url(protocol, encoded, suffix)
        .await
    {
        Ok(outcome) => outcome_response(outcome, headers, false, permit).await,
        Err(error) => proxy_failure(error),
    }
}

async fn outcome_response(
    outcome: ProxyOutcome,
    headers: &HeaderMap,
    vary_accept: bool,
    permit: ForegroundPermit,
) -> Response {
    let mut response = match outcome {
        ProxyOutcome::Artifact(located) => {
            serve_located_artifact(located, headers, false, permit).await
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
    };
    if vary_accept {
        response
            .headers_mut()
            .append(header::VARY, header::HeaderValue::from_static("accept"));
    }
    response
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
        ProxyError::InvalidEncodedUrl
        | ProxyError::Url(_)
        | ProxyError::Malformed(_)
        | ProxyError::ResponseTooLarge => StatusCode::BAD_GATEWAY.into_response(),
        error => {
            tracing::warn!(error = %error, "package upstream request failed");
            StatusCode::BAD_GATEWAY.into_response()
        }
    }
}
