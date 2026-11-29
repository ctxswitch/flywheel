mod artifacts;
mod build_cache;
mod packages;
mod references;

use crate::{
    cache::{CacheError, CacheService},
    proxy::ProxyService,
    telemetry::{
        MakeRequestUlid, Metrics, PrefetchObservation, REQUEST_ID_HEADER, metrics_response,
        observe_prefetch_body, request_id,
    },
    transport::routes::classify_route,
};
use axum::{
    Router,
    body::Body,
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use std::{borrow::Cow, sync::Arc, time::Instant};
use tower::ServiceBuilder;
use tower_http::{
    LatencyUnit,
    request_id::{PropagateRequestIdLayer, SetRequestIdLayer},
    trace::{DefaultOnFailure, DefaultOnResponse, TraceLayer},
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
        None => (
            request
                .extensions()
                .get::<MatchedPath>()
                .map_or("unmatched", MatchedPath::as_str),
            Cow::Borrowed(""),
        ),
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
    metrics_response(state.metrics.encode())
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
    let observation = PrefetchObservation::from_headers(
        request.headers(),
        Arc::clone(&metrics),
        Some(route.clone()),
    );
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

pub(super) fn busy_response() -> Response {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header(header::RETRY_AFTER, "1")
        .body(Body::empty())
        .unwrap()
}
