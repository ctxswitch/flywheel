use super::{
    AppState, acquire_foreground,
    artifacts::{publish_by_id, serve_artifact, serve_artifact_with_permit},
    busy_response, cache_write_failure_with_bypass, content_type,
};
use crate::{
    artifact::ArtifactId,
    cache::{Durability, PublicationTarget, PublishRequest, ReferenceBinding, StoredEncoding},
    reference::Reference,
    transport::content_length,
};
use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Deserialize)]
pub(super) struct KeyPath {
    key: String,
}

#[derive(Deserialize)]
pub(super) struct HashPath {
    hash: String,
}

fn build_reference(kind: &str, key: &str) -> String {
    format!("build:{kind}:{key}")
}

pub(super) async fn put_http(
    State(state): State<Arc<AppState>>,
    Path(path): Path<KeyPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !Reference::is_valid(&path.key) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    publish_reference_cache(&state, build_reference("http", &path.key), &headers, body).await
}

pub(super) async fn get_http(
    State(state): State<Arc<AppState>>,
    Path(path): Path<KeyPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    serve_reference_artifact(
        &state,
        build_reference("http", &path.key),
        &headers,
        method == Method::HEAD,
    )
    .await
}

pub(super) async fn put_bazel_cas(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Ok(artifact) = ArtifactId::parse("sha256", &path.hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    publish_by_id(
        &state,
        artifact,
        &headers,
        body,
        StatusCode::OK,
        StatusCode::OK,
    )
    .await
}

pub(super) async fn get_bazel_cas(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Ok(artifact) = ArtifactId::parse("sha256", &path.hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    serve_artifact(&state, artifact, &headers, method == Method::HEAD).await
}

pub(super) async fn put_bazel_ac(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if ArtifactId::parse("sha256", &path.hash).is_err() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    publish_reference_cache(
        &state,
        build_reference("bazel-ac", &path.hash),
        &headers,
        body,
    )
    .await
}

pub(super) async fn get_bazel_ac(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    // No hex validation on the read: an unparseable hash cannot name a stored action
    // result either, so it takes the same reference lookup and misses, exactly as the
    // HTTP build-cache read does.
    serve_reference_artifact(
        &state,
        build_reference("bazel-ac", &path.hash),
        &headers,
        method == Method::HEAD,
    )
    .await
}

async fn publish_reference_cache(
    state: &Arc<AppState>,
    reference: String,
    headers: &HeaderMap,
    body: Body,
) -> Response {
    let Some(_permit) = acquire_foreground(state) else {
        return busy_response();
    };
    let content_length = content_length(headers);
    match state
        .cache
        .publish(PublishRequest {
            target: PublicationTarget::ContentAddressed {
                reference: Some(ReferenceBinding::new(reference)),
            },
            content_type: content_type(headers),
            stream: body.into_data_stream(),
            content_length,
            durability: Durability::BestEffort,
            encoding: StoredEncoding::Zstd,
        })
        .await
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => cache_write_failure_with_bypass(state, error),
    }
}

async fn serve_reference_artifact(
    state: &Arc<AppState>,
    reference: String,
    headers: &HeaderMap,
    head: bool,
) -> Response {
    let Some(permit) = acquire_foreground(state) else {
        return busy_response();
    };
    match state.cache.resolve_reference(&reference).await {
        Ok(Some(record)) => {
            serve_artifact_with_permit(state, record.artifact, headers, head, permit).await
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            tracing::error!(error = %error, "build-cache reference lookup failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}
