use crate::{
    artifact::ArtifactId,
    cache::{
        CacheError, CacheService, Durability, PublicationOutcome, PublicationTarget,
        PublishRequest, StoredEncoding,
    },
    manifest::{
        REQUEST_PREFETCH_CONCURRENCY_HEADER, REQUEST_PURPOSE_HEADER, REQUEST_PURPOSE_PREFETCH,
        REQUEST_SESSION_HEADER,
    },
    proxy::ProxyService,
    reference::Reference,
    telemetry::{
        MakeRequestUlid, Metrics, PrefetchObservation, REQUEST_ID_HEADER, observe_prefetch_body,
    },
    transport::content_length,
};
use async_compression::tokio::bufread::ZstdDecoder;
use axum::{
    Json, Router,
    body::Body,
    extract::{MatchedPath, Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, io::SeekFrom, sync::Arc, time::Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use tower::ServiceBuilder;
use tower_http::{
    LatencyUnit,
    request_id::{PropagateRequestIdLayer, SetRequestIdLayer},
    trace::{DefaultOnFailure, DefaultOnResponse, TraceLayer},
};

mod packages;

pub struct AppState {
    pub cache: Arc<CacheService>,
    pub proxy: Arc<ProxyService>,
    pub metrics: Arc<Metrics>,
    /// The transport-wide foreground budget. Handlers acquire a permit before
    /// touching the cache and, for streamed responses, attach it to the body so
    /// the slot stays held until the client finishes downloading.
    pub foreground: Arc<tokio::sync::Semaphore>,
}

/// One slot of the foreground budget, or `None` when the server is saturated and
/// the request should shed with a 429.
struct ForegroundPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    metrics: Arc<Metrics>,
}

impl Drop for ForegroundPermit {
    fn drop(&mut self) {
        self.metrics.foreground_released();
    }
}

fn acquire_foreground(state: &AppState) -> Option<ForegroundPermit> {
    match Arc::clone(&state.foreground).try_acquire_owned() {
        Ok(permit) => {
            state.metrics.foreground_acquired();
            Some(ForegroundPermit {
                _permit: permit,
                metrics: Arc::clone(&state.metrics),
            })
        }
        Err(_) => {
            state.metrics.foreground_rejected();
            None
        }
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    let router = Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/metrics", get(metrics))
        .route(
            "/artifacts/{algorithm}/{digest}",
            get(get_artifact).put(put_artifact),
        )
        .route(
            "/references/{reference}",
            get(get_reference)
                .put(put_reference)
                .delete(delete_reference),
        )
        .route(
            "/build-cache/http/{key}",
            get(get_http_cache).put(put_http_cache),
        )
        .route(
            "/build-cache/bazel/ac/{hash}",
            get(get_bazel_ac).put(put_bazel_ac),
        )
        .route(
            "/build-cache/bazel/cas/{hash}",
            get(get_bazel_cas).put(put_bazel_cas),
        )
        .route("/proxy/go/{*path}", get(packages::go))
        .route("/proxy/python/simple", get(packages::python_simple_root))
        .route("/proxy/python/simple/", get(packages::python_simple_root))
        .route("/proxy/python/simple/{*path}", get(packages::python_simple))
        .route("/proxy/python/files/{encoded}", get(packages::python_file))
        .route("/proxy/npm/{*path}", get(packages::npm))
        .route(
            "/proxy/cargo/index/config.json",
            get(packages::cargo_config),
        )
        .route("/proxy/cargo/index/{*path}", get(packages::cargo_index))
        .route(
            "/proxy/cargo/crates/{crate}/{version}/download",
            get(packages::cargo_crate),
        );
    let request_metrics = Arc::clone(&state.metrics);
    router
        .layer(middleware::from_fn_with_state(
            request_metrics,
            count_request,
        ))
        .layer(
            ServiceBuilder::new()
                .layer(SetRequestIdLayer::new(
                    REQUEST_ID_HEADER.clone(),
                    MakeRequestUlid,
                ))
                .layer(
                    TraceLayer::new_for_http()
                        .make_span_with(server_request_span)
                        .on_request(())
                        .on_response(
                            DefaultOnResponse::new()
                                .level(tracing::Level::DEBUG)
                                .latency_unit(LatencyUnit::Millis),
                        )
                        .on_failure(
                            DefaultOnFailure::new()
                                .level(tracing::Level::ERROR)
                                .latency_unit(LatencyUnit::Millis),
                        ),
                )
                .layer(PropagateRequestIdLayer::new(REQUEST_ID_HEADER.clone())),
        )
        .with_state(state)
}

fn server_request_span(request: &Request) -> tracing::Span {
    let (operation, key) = server_request_identity(request);
    let request_id = request
        .headers()
        .get(&REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("invalid");
    tracing::info_span!(
        "http_request",
        component = "server",
        %request_id,
        method = %request.method(),
        %operation,
        %key,
    )
}

/// The span's operation and key for one request. Both borrow out of the request
/// wherever the path already holds the text; only the multi-segment proxy key is
/// assembled.
fn server_request_identity(request: &Request) -> (&str, Cow<'_, str>) {
    let path = request.uri().path();
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    match segments.as_slice() {
        ["artifacts", _algorithm, digest] => ("artifact", Cow::Borrowed(*digest)),
        ["build-cache", "bazel", "cas", hash] => ("artifact", Cow::Borrowed(*hash)),
        ["build-cache", "bazel", "ac", hash] => ("bazel-action", Cow::Borrowed(*hash)),
        ["build-cache", "http", key] => ("http-cache", Cow::Borrowed(*key)),
        ["references", reference] => ("reference", Cow::Borrowed(*reference)),
        ["proxy", protocol, rest @ ..] if !rest.is_empty() => {
            (*protocol, Cow::Owned(rest.join("/")))
        }
        _ => (
            request
                .extensions()
                .get::<MatchedPath>()
                .map_or("unmatched", MatchedPath::as_str),
            Cow::Borrowed(""),
        ),
    }
}

#[derive(Deserialize)]
struct ArtifactPath {
    algorithm: String,
    digest: String,
}

#[derive(Deserialize)]
struct ReferencePath {
    reference: String,
}

#[derive(Deserialize)]
struct KeyPath {
    key: String,
}

#[derive(Deserialize)]
struct HashPath {
    hash: String,
}

async fn live() -> StatusCode {
    StatusCode::OK
}
async fn ready(State(state): State<Arc<AppState>>) -> StatusCode {
    match state.cache.ready().await {
        Ok(()) => StatusCode::OK,
        Err(error) => {
            tracing::warn!(%error, "readiness check failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}
async fn metrics(State(state): State<Arc<AppState>>) -> Response {
    match state.metrics.encode() {
        Ok(body) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, prometheus::TEXT_FORMAT)
            .body(Body::from(body))
            .expect("static Prometheus response is valid"),
        Err(error) => {
            tracing::error!(%error, "Prometheus metrics encoding failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn count_request(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    metrics.request();
    let method = request.method().clone();
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_owned(), |path| path.as_str().to_owned());
    let prefetch = request
        .headers()
        .get(REQUEST_PURPOSE_HEADER)
        .is_some_and(|value| value.as_bytes() == REQUEST_PURPOSE_PREFETCH.as_bytes());
    // The session and concurrency headers are read only to describe a prefetch, so
    // foreground traffic never parses them.
    let observation = prefetch.then(|| {
        let session = request
            .headers()
            .get(REQUEST_SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let configured_concurrency = request
            .headers()
            .get(REQUEST_PREFETCH_CONCURRENCY_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok());
        PrefetchObservation::start(
            Arc::clone(&metrics),
            Some(route.clone()),
            session,
            configured_concurrency,
        )
    });
    let started = Instant::now();
    let response = next.run(request).await;
    let response_headers_duration = started.elapsed();
    metrics.observe_http_request(
        method.as_str(),
        &route,
        response.status(),
        response_headers_duration,
    );
    match observation {
        Some(observation) => observe_prefetch_body(response, observation),
        None => response,
    }
}

async fn put_artifact(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ArtifactPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Ok(artifact) = ArtifactId::parse(&path.algorithm, &path.digest) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(_permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    let content_length = content_length(&headers);
    match state
        .cache
        .publish(PublishRequest {
            target: PublicationTarget::ById(artifact),
            content_type: content_type(&headers),
            stream: body.into_data_stream(),
            content_length,
            durability: Durability::Durable,
            encoding: StoredEncoding::Identity,
        })
        .await
    {
        Ok(publication) if publication.outcome == PublicationOutcome::Created => {
            StatusCode::CREATED.into_response()
        }
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => cache_write_failure(&state, error),
    }
}

async fn get_artifact(
    State(state): State<Arc<AppState>>,
    Path(path): Path<ArtifactPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Ok(artifact) = ArtifactId::parse(&path.algorithm, &path.digest) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    serve_artifact(state, artifact, headers, method == Method::HEAD).await
}

async fn serve_artifact(
    state: Arc<AppState>,
    artifact: ArtifactId,
    headers: HeaderMap,
    head: bool,
) -> Response {
    let Some(permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    let located = match state.cache.locate(artifact).await {
        Ok(Some(located)) => located,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            tracing::error!(error = %error, "artifact lookup failed");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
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
    let passthrough = located.metadata.encoding == StoredEncoding::Zstd && accepts_zstd(&headers);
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

fn accepts_zstd(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|token| token.trim().split(';').next().map(str::trim) == Some("zstd"))
        })
}

/// Streams a body while holding the foreground permit until the stream is dropped.
fn body_with_permit<S>(stream: S, permit: ForegroundPermit) -> Body
where
    S: futures_util::Stream<Item = std::io::Result<bytes::Bytes>> + Send + Unpin + 'static,
{
    let stream =
        futures_util::stream::unfold((stream, permit), |(mut stream, permit)| async move {
            stream.next().await.map(|item| (item, (stream, permit)))
        });
    Body::from_stream(stream)
}

#[derive(Deserialize, Serialize)]
struct ArtifactBinding {
    algorithm: String,
    digest: String,
}

async fn put_reference(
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
        .bind_reference(reference.into_string(), artifact)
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

async fn get_reference(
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
    match state.cache.resolve_reference(reference.as_str()).await {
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

async fn delete_reference(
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
    match state.cache.delete_reference(reference.as_str()).await {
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

#[derive(Serialize)]
struct ErrorBody<'a> {
    code: &'a str,
    message: &'a str,
}

fn api_error(status: StatusCode, code: &'static str, message: &'static str) -> Response {
    (status, Json(ErrorBody { code, message })).into_response()
}

fn build_reference(kind: &str, key: &str) -> String {
    format!("build:{kind}:{key}")
}

async fn put_http_cache(
    State(state): State<Arc<AppState>>,
    Path(path): Path<KeyPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !Reference::is_valid(&path.key) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Some(_permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    let content_length = content_length(&headers);
    match state
        .cache
        .publish(PublishRequest {
            target: PublicationTarget::ContentAddressed {
                reference: Some(build_reference("http", &path.key)),
            },
            content_type: content_type(&headers),
            stream: body.into_data_stream(),
            content_length,
            durability: Durability::BestEffort,
            encoding: StoredEncoding::Zstd,
        })
        .await
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => cache_write_failure_with_bypass(&state, error),
    }
}

async fn get_http_cache(
    State(state): State<Arc<AppState>>,
    Path(path): Path<KeyPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    serve_reference_artifact(
        state,
        build_reference("http", &path.key),
        headers,
        method == Method::HEAD,
    )
    .await
}

async fn serve_reference_artifact(
    state: Arc<AppState>,
    reference: String,
    headers: HeaderMap,
    head: bool,
) -> Response {
    // Scope the resolve permit so it is released before `serve_artifact`
    // acquires its own — otherwise this path would briefly need two slots and a
    // foreground budget of one would always shed against itself.
    let resolved = {
        let Some(_permit) = acquire_foreground(&state) else {
            return busy_response();
        };
        state.cache.resolve_reference(&reference).await
    };
    match resolved {
        Ok(Some(record)) => serve_artifact(state, record.artifact, headers, head).await,
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            tracing::error!(error = %error, "build-cache reference lookup failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn put_bazel_cas(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Ok(artifact) = ArtifactId::parse("sha256", &path.hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(_permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    let content_length = content_length(&headers);
    match state
        .cache
        .publish(PublishRequest {
            target: PublicationTarget::ById(artifact),
            content_type: content_type(&headers),
            stream: body.into_data_stream(),
            content_length,
            durability: Durability::Durable,
            encoding: StoredEncoding::Identity,
        })
        .await
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => cache_write_failure(&state, error),
    }
}

async fn get_bazel_cas(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Ok(artifact) = ArtifactId::parse("sha256", &path.hash) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    serve_artifact(state, artifact, headers, method == Method::HEAD).await
}

async fn put_bazel_ac(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if ArtifactId::parse("sha256", &path.hash).is_err() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Some(_permit) = acquire_foreground(&state) else {
        return busy_response();
    };
    let content_length = content_length(&headers);
    match state
        .cache
        .publish(PublishRequest {
            target: PublicationTarget::ContentAddressed {
                reference: Some(build_reference("bazel-ac", &path.hash)),
            },
            content_type: content_type(&headers),
            stream: body.into_data_stream(),
            content_length,
            durability: Durability::BestEffort,
            encoding: StoredEncoding::Zstd,
        })
        .await
    {
        Ok(_) => StatusCode::OK.into_response(),
        Err(error) => cache_write_failure_with_bypass(&state, error),
    }
}

async fn get_bazel_ac(
    State(state): State<Arc<AppState>>,
    Path(path): Path<HashPath>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    // No hex validation on the read: an unparseable hash cannot name a stored action
    // result either, so it takes the same reference lookup and misses, exactly as the
    // HTTP build-cache read does.
    serve_reference_artifact(
        state,
        build_reference("bazel-ac", &path.hash),
        headers,
        method == Method::HEAD,
    )
    .await
}

/// The response for a failed upload. Disk pressure is reported to the client as 507
/// with a retry hint; the artifact and Bazel CAS routes have no protocol-level way to
/// say "stored elsewhere", so they cannot bypass the way the build-cache writes do.
fn cache_write_failure(state: &Arc<AppState>, error: CacheError) -> Response {
    match error {
        CacheError::Local(crate::storage::local::LocalError::OutOfSpace) => {
            state.metrics.raw_pressure_error();
            insufficient_storage()
        }
        CacheError::Local(crate::storage::local::LocalError::DigestMismatch) => {
            StatusCode::CONFLICT.into_response()
        }
        CacheError::Local(crate::storage::local::LocalError::TooLarge) => {
            StatusCode::PAYLOAD_TOO_LARGE.into_response()
        }
        error => {
            tracing::error!(error = %error, "cache write failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// A build-cache write under disk pressure bypasses the store and reports
/// protocol-compatible success so the caller proceeds without caching.
fn cache_write_failure_with_bypass(state: &Arc<AppState>, error: CacheError) -> Response {
    if matches!(
        error,
        CacheError::Local(crate::storage::local::LocalError::OutOfSpace)
    ) {
        state.metrics.build_cache_bypass();
        return StatusCode::OK.into_response();
    }
    cache_write_failure(state, error)
}

fn content_type(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn insufficient_storage() -> Response {
    Response::builder()
        .status(StatusCode::INSUFFICIENT_STORAGE)
        .header(header::RETRY_AFTER, "1")
        .body(Body::empty())
        .unwrap()
}

fn busy_response() -> Response {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header(header::RETRY_AFTER, "1")
        .body(Body::empty())
        .unwrap()
}
