use super::{
    AppState, ForegroundPermit, acquire_foreground, body_with_permit, busy_response,
    cache_write_failure, content_type,
};
use crate::{
    artifact::ArtifactId,
    cache::{
        Durability, LocatedArtifact, PublicationOutcome, PublicationTarget, PublishRequest,
        StoredEncoding,
    },
    transport::content_length,
};
use async_compression::tokio::bufread::ZstdDecoder;
use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::{io::SeekFrom, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

#[derive(Deserialize)]
pub(super) struct ArtifactPath {
    algorithm: String,
    digest: String,
}

pub(super) async fn put(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ArtifactPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Ok(artifact) = ArtifactId::parse(&path.algorithm, &path.digest) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    publish_by_id(
        &state,
        artifact,
        &headers,
        body,
        StatusCode::CREATED,
        StatusCode::NO_CONTENT,
    )
    .await
}

pub(super) async fn get(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ArtifactPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Ok(artifact) = ArtifactId::parse(&path.algorithm, &path.digest) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    serve_artifact(&state, artifact, &headers, method == Method::HEAD).await
}

/// Shared durable identity publication path for raw artifacts and Bazel CAS.
pub(super) async fn publish_by_id(
    state: &Arc<AppState>,
    artifact: ArtifactId,
    headers: &HeaderMap,
    body: Body,
    created_status: StatusCode,
    existing_status: StatusCode,
) -> Response {
    let Some(_permit) = acquire_foreground(state) else {
        return busy_response();
    };
    let content_length = content_length(headers);
    match state
        .cache
        .publish(PublishRequest {
            target: PublicationTarget::ById(artifact),
            content_type: content_type(headers),
            stream: body.into_data_stream(),
            content_length,
            durability: Durability::Durable,
            encoding: StoredEncoding::Identity,
        })
        .await
    {
        Ok(publication) if publication.outcome == PublicationOutcome::Created => {
            created_status.into_response()
        }
        Ok(_) => existing_status.into_response(),
        Err(error) => cache_write_failure(state, error),
    }
}

pub(super) async fn serve_artifact(
    state: &Arc<AppState>,
    artifact: ArtifactId,
    headers: &HeaderMap,
    head: bool,
) -> Response {
    let Some(permit) = acquire_foreground(state) else {
        return busy_response();
    };
    serve_artifact_with_permit(state, artifact, headers, head, permit).await
}

pub(super) async fn serve_artifact_with_permit(
    state: &Arc<AppState>,
    artifact: ArtifactId,
    headers: &HeaderMap,
    head: bool,
    permit: ForegroundPermit,
) -> Response {
    let located = match state.cache.locate(artifact).await {
        Ok(Some(located)) => located,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            tracing::error!(error = %error, "artifact lookup failed");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    serve_located_artifact(located, headers, head, permit).await
}

pub(super) async fn serve_located_artifact(
    located: LocatedArtifact,
    headers: &HeaderMap,
    head: bool,
    permit: ForegroundPermit,
) -> Response {
    let artifact = located.artifact;
    let content_len = located.metadata.content_len;
    // Only identity GETs support ranges. HEAD and zstd-stored representations ignore
    // Range and follow ordinary full-response content negotiation.
    let range = if !head && located.metadata.encoding == StoredEncoding::Identity {
        parse_range(headers.get(header::RANGE), content_len)
    } else {
        RangeSelection::Full
    };
    let (start, end, length) = match range {
        RangeSelection::Partial { start, end } => (start, end, end - start + 1),
        RangeSelection::Full => (0, content_len.saturating_sub(1), content_len),
        RangeSelection::Unsatisfiable => {
            return Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::CONTENT_RANGE, format!("bytes */{content_len}"))
                .header(header::ETAG, format!("\"{}\"", artifact))
                .body(Body::empty())
                .unwrap();
        }
    };
    // A zstd-stored response is passed through untouched when the client accepts zstd;
    // otherwise it serves the complete logical bytes through the decoder.
    let passthrough = located.metadata.encoding == StoredEncoding::Zstd && accepts_zstd(headers);
    let mut builder = Response::builder()
        .status(if matches!(range, RangeSelection::Partial { .. }) {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(
            header::CONTENT_LENGTH,
            if passthrough {
                located.metadata.stored_len
            } else {
                length
            },
        )
        .header(header::ETAG, format!("\"{}\"", artifact));
    if located.metadata.encoding == StoredEncoding::Identity {
        builder = builder.header(header::ACCEPT_RANGES, "bytes");
    }
    if located.metadata.encoding == StoredEncoding::Zstd {
        builder = builder.header(header::VARY, "accept-encoding");
    }
    if passthrough {
        builder = builder.header(header::CONTENT_ENCODING, "zstd");
    }
    if let Some(content_type) = located.metadata.content_type {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    if matches!(range, RangeSelection::Partial { .. }) {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{content_len}"),
        );
    }
    if head || (length == 0 && !passthrough) {
        return builder.body(Body::empty()).unwrap();
    }
    let mut file = located.file;
    let body = match located.metadata.encoding {
        StoredEncoding::Zstd if passthrough => body_with_permit(ReaderStream::new(file), permit),
        StoredEncoding::Zstd => {
            let decoder = ZstdDecoder::new(tokio::io::BufReader::new(file));
            body_with_permit(ReaderStream::new(decoder.take(length)), permit)
        }
        StoredEncoding::Identity => {
            if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            body_with_permit(ReaderStream::new(file.take(length)), permit)
        }
    };
    builder.body(body).unwrap()
}

pub(super) fn accepts_zstd(headers: &HeaderMap) -> bool {
    let mut best: Option<f32> = None;
    for value in headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
    {
        for item in value.split(',') {
            let mut parts = item.split(';');
            let Some(coding) = parts.next().map(str::trim) else {
                continue;
            };
            if !coding.eq_ignore_ascii_case("zstd") {
                continue;
            }
            let quality = parts
                .filter_map(|param| param.trim().split_once('='))
                .find_map(|(name, value)| {
                    name.trim()
                        .eq_ignore_ascii_case("q")
                        .then(|| value.trim().parse::<f32>().ok())
                        .flatten()
                })
                .unwrap_or(1.0)
                .clamp(0.0, 1.0);
            best = Some(best.map_or(quality, |current| current.max(quality)));
        }
    }
    best.is_some_and(|quality| quality > 0.0)
}

#[derive(Clone, Copy, Debug)]
enum RangeSelection {
    Full,
    Partial { start: u64, end: u64 },
    Unsatisfiable,
}

/// Selects one identity-byte range. Invalid syntax, unsupported units, numeric
/// overflow, and multipart requests are ignored as a normal full response; only a
/// syntactically valid range that cannot overlap the representation is unsatisfiable.
fn parse_range(value: Option<&HeaderValue>, len: u64) -> RangeSelection {
    let Some(value) = value else {
        return RangeSelection::Full;
    };
    let Ok(value) = value.to_str() else {
        return RangeSelection::Full;
    };
    let Some(range) = value.strip_prefix("bytes=") else {
        return RangeSelection::Full;
    };
    if range.contains(',') {
        return RangeSelection::Full;
    }
    let Some((start, end)) = range.split_once('-') else {
        return RangeSelection::Full;
    };
    if start.is_empty() {
        let Ok(suffix) = end.parse::<u64>() else {
            return RangeSelection::Full;
        };
        if suffix == 0 || len == 0 {
            return RangeSelection::Unsatisfiable;
        }
        let start = len.saturating_sub(suffix);
        return RangeSelection::Partial {
            start,
            end: len - 1,
        };
    }
    let Ok(start) = start.parse::<u64>() else {
        return RangeSelection::Full;
    };
    let end = if end.is_empty() {
        None
    } else {
        let Ok(end) = end.parse::<u64>() else {
            return RangeSelection::Full;
        };
        if end < start {
            return RangeSelection::Full;
        }
        Some(end)
    };
    if start >= len {
        return RangeSelection::Unsatisfiable;
    }
    RangeSelection::Partial {
        start,
        end: end.unwrap_or(len - 1).min(len - 1),
    }
}
