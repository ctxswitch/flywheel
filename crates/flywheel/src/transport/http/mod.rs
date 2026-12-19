mod artifacts;
mod build_cache;
mod packages;
mod references;

use crate::{
    cache::{CacheError, CacheService},
    proxy::ProxyService,
    telemetry::{Metrics, PrefetchObservation, PrefetchOutcome},
    transport::{
        header_string, metrics_response, observe_prefetch_body, request_id, routes::classify_route,
        with_http_tracing,
    },
};
use axum::{
    Router,
    body::Body,
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use futures_util::StreamExt;
use std::{
    borrow::Cow,
    sync::Arc,
    time::{Duration, Instant},
};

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
pub(super) struct ForegroundPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    metrics: Arc<Metrics>,
}

impl Drop for ForegroundPermit {
    fn drop(&mut self) {
        self.metrics.foreground_released();
    }
}

pub(super) fn acquire_foreground(state: &AppState) -> Option<ForegroundPermit> {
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

/// Streams a body while holding the foreground permit until the stream is dropped.
pub(super) fn body_with_permit<S, E>(stream: S, permit: ForegroundPermit) -> Body
where
    S: futures_util::Stream<Item = Result<bytes::Bytes, E>> + Send + Unpin + 'static,
    E: Into<axum::BoxError> + 'static,
{
    let stream =
        futures_util::stream::unfold((stream, permit), |(mut stream, permit)| async move {
            stream.next().await.map(|item| (item, (stream, permit)))
        });
    Body::from_stream(stream)
}

pub fn router(state: Arc<AppState>) -> Router {
    let router = Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/metrics", get(metrics))
        .route(
            "/artifacts/{algorithm}/{digest}",
            get(artifacts::get).put(artifacts::put),
        )
        .route(
            "/references/{reference}",
            get(references::get)
                .put(references::put)
                .delete(references::delete),
        )
        .route(
            "/build-cache/http/{key}",
            get(build_cache::get_http).put(build_cache::put_http),
        )
        .route(
            "/build-cache/bazel/ac/{hash}",
            get(build_cache::get_bazel_ac).put(build_cache::put_bazel_ac),
        )
        .route(
            "/build-cache/bazel/cas/{hash}",
            get(build_cache::get_bazel_cas).put(build_cache::put_bazel_cas),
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
        )
        .fallback(unmatched_not_found)
        .method_not_allowed_fallback(unmatched_method_not_allowed);
    let request_metrics = Arc::clone(&state.metrics);
    with_http_tracing(
        router.route_layer(middleware::from_fn_with_state(
            request_metrics,
            count_request,
        )),
        server_request_span,
    )
    .with_state(state)
}

async fn unmatched_not_found(State(state): State<Arc<AppState>>, method: Method) -> StatusCode {
    record_unmatched(&state.metrics, &method, StatusCode::NOT_FOUND);
    StatusCode::NOT_FOUND
}

async fn unmatched_method_not_allowed(
    State(state): State<Arc<AppState>>,
    method: Method,
) -> StatusCode {
    record_unmatched(&state.metrics, &method, StatusCode::METHOD_NOT_ALLOWED);
    StatusCode::METHOD_NOT_ALLOWED
}

fn record_unmatched(metrics: &Metrics, method: &Method, status: StatusCode) {
    metrics.request();
    metrics.observe_http_request(
        normalize_method(method),
        "unmatched",
        status,
        Duration::ZERO,
    );
}

fn server_request_span(request: &Request) -> tracing::Span {
    let (operation, key) = server_request_identity(request);
    let request_id = request_id(request.headers());
    tracing::info_span!(
        "http_request",
        component = "server",
        %request_id,
        method = %request.method(),
        %operation,
        %key,
    )
}

fn server_request_identity(request: &Request) -> (&str, Cow<'_, str>) {
    match classify_route(request.method(), request.uri().path()) {
        Some(identity) => (identity.kind, identity.id),
        None => {
            let operation = match request.uri().path() {
                "/health/live" => "/health/live",
                "/health/ready" => "/health/ready",
                "/metrics" => "/metrics",
                _ => "unmatched",
            };
            (operation, Cow::Borrowed(""))
        }
    }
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
    state.cache.record_space_metrics();
    metrics_response(state.metrics.encode())
}

fn normalize_method(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::PUT => "PUT",
        Method::POST => "POST",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        Method::PATCH => "PATCH",
        _ => "OTHER",
    }
}

async fn count_request(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    metrics.request();
    let method = normalize_method(request.method());
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_owned(), |path| path.as_str().to_owned());
    let observation = PrefetchObservation::from_headers(
        request.headers(),
        Arc::clone(&metrics),
        Some(route.clone()),
    );
    let started = Instant::now();
    let response = next.run(request).await;
    let response_headers_duration = started.elapsed();
    metrics.observe_http_request(method, &route, response.status(), response_headers_duration);
    match observation {
        Some(observation) => {
            let outcome = PrefetchOutcome::from_status(response.status());
            observe_prefetch_body(response, observation, outcome)
        }
        None => response,
    }
}

/// The response for a failed upload. Disk pressure is reported to the client as 507
/// with a retry hint; the artifact and Bazel CAS routes have no protocol-level way to
/// say "stored elsewhere", so they cannot bypass the way the build-cache writes do.
pub(super) fn cache_write_failure(state: &Arc<AppState>, error: CacheError) -> Response {
    match error {
        CacheError::OutOfSpace => {
            state.metrics.raw_pressure_error();
            insufficient_storage()
        }
        CacheError::DigestMismatch => StatusCode::CONFLICT.into_response(),
        CacheError::TooLarge => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        error => {
            tracing::error!(error = %error, "cache write failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// A build-cache write under disk pressure bypasses the store and reports
/// protocol-compatible success so the caller proceeds without caching.
pub(super) fn cache_write_failure_with_bypass(
    state: &Arc<AppState>,
    error: CacheError,
) -> Response {
    if matches!(error, CacheError::OutOfSpace) {
        state.metrics.build_cache_bypass();
        return StatusCode::OK.into_response();
    }
    cache_write_failure(state, error)
}

pub(super) fn content_type(headers: &HeaderMap) -> Option<String> {
    header_string(headers, header::CONTENT_TYPE)
}

fn insufficient_storage() -> Response {
    Response::builder()
        .status(StatusCode::INSUFFICIENT_STORAGE)
        .header(header::RETRY_AFTER, "1")
        .body(Body::empty())
        .unwrap()
}

pub(super) fn busy_response() -> Response {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header(header::RETRY_AFTER, "1")
        .body(Body::empty())
        .unwrap()
}
