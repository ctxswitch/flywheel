use super::{AppState, acquire_foreground, busy_response};
use crate::{
    artifact::ArtifactId,
    reference::{Reference, ReferenceKey},
};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Deserialize)]
pub(super) struct ReferencePath {
    reference: String,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ArtifactBinding {
    algorithm: String,
    digest: String,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    code: &'a str,
    message: &'a str,
}

fn api_error(status: StatusCode, code: &'static str, message: &'static str) -> Response {
    (status, Json(ErrorBody { code, message })).into_response()
}

pub(super) async fn put(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ReferencePath>,
    Json(binding): Json<ArtifactBinding>,
) -> Response {
    let Ok(reference) = Reference::parse(path.reference) else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_reference",
            "reference is not URL-safe",
        );
    };
    let Ok(artifact) = ArtifactId::parse(&binding.algorithm, &binding.digest) else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_artifact",
            "artifact identity is invalid",
        );
    };
    let Some(_permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    match state
        .cache
        .bind_reference(ReferenceKey::User(reference), artifact)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => {
            tracing::error!(error = %error, "reference update failed");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "reference update failed",
            )
        }
    }
}

pub(super) async fn get(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ReferencePath>,
) -> Response {
    let Ok(reference) = Reference::parse(path.reference) else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_reference",
            "reference is not URL-safe",
        );
    };
    let Some(_permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    match state
        .cache
        .resolve_reference(&ReferenceKey::User(reference))
        .await
    {
        Ok(Some(record)) => Json(ArtifactBinding {
            algorithm: ArtifactId::ALGORITHM.to_owned(),
            digest: record.artifact.digest().to_string(),
        })
        .into_response(),
        Ok(None) => api_error(
            StatusCode::NOT_FOUND,
            "reference_not_found",
            "reference does not exist",
        ),
        Err(error) => {
            tracing::error!(error = %error, "reference lookup failed");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "reference lookup failed",
            )
        }
    }
}

pub(super) async fn delete(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ReferencePath>,
) -> Response {
    let Ok(reference) = Reference::parse(path.reference) else {
        return api_error(
            StatusCode::BAD_REQUEST,
            "invalid_reference",
            "reference is not URL-safe",
        );
    };
    let Some(_permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    match state
        .cache
        .delete_reference(&ReferenceKey::User(reference))
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => {
            tracing::error!(error = %error, "reference deletion failed");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "reference deletion failed",
            )
        }
    }
}
