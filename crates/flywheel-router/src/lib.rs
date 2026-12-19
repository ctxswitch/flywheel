//! The standalone `flywheel-router` binary: DNS SRV discovery, a consistent-hash
//! ring, and one-owner request forwarding with twemproxy-style backend ejection.
//!
//! The router owns placement only. It derives a versioned routing key from each
//! request path, forwards the request to the one owner selected by the continuum,
//! and never replays a failed request. Best-effort build-cache routes fail open (a
//! miss for reads, protocol-compatible success for writes) so a backend failure
//! degrades a build's cache instead of the build.

pub mod cli;
pub mod discovery;
mod metrics;
pub mod ring;

#[cfg(test)]
mod discovery_test;
#[cfg(test)]
mod ring_test;
#[cfg(test)]
mod router_test;

use axum::{
    Json, Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use discovery::{Resolver, RingState, RingStatus};
use flywheel_common::{
    clock::{Clock, SystemClock},
    headers::request_id,
    http::{metrics_response, observe_prefetch_body, shutdown_signal, with_http_tracing},
    routes::{RouteClass, classify_route},
    telemetry::{PrefetchObservation, PrefetchOutcome},
};
use metrics::RouterMetrics;
use ring::RingMember;
use serde::Serialize;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct RouterOptions {
    /// SRV name that publishes one record per ready shard.
    pub srv: String,
    /// Upper bound on the DNS refresh interval regardless of answer TTL.
    pub refresh_max: Duration,
    /// Consecutive connect failures or send timeouts that eject a member (twemproxy
    /// `server_failure_limit`).
    pub failure_limit: u32,
    /// How long an ejected member stays out of the continuum (twemproxy
    /// `server_retry_timeout`).
    pub retry_timeout: Duration,
    /// Bound on establishing a backend connection; the primary detector for
    /// dead or blackholed backends.
    pub connect_timeout: Duration,
    /// Read-inactivity timeout: a forward fails when the backend makes no
    /// progress for this long. Deliberately not a total-transfer cap — cache
    /// bodies can be arbitrarily large and slow links must not be truncated.
    pub idle_read_timeout: Duration,
}

impl RouterOptions {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.srv.trim().is_empty(),
            "router SRV name must not be empty"
        );
        anyhow::ensure!(
            !self.refresh_max.is_zero(),
            "router refresh_max must be positive"
        );
        anyhow::ensure!(
            self.failure_limit > 0,
            "router failure_limit must be positive"
        );
        anyhow::ensure!(
            !self.retry_timeout.is_zero(),
            "router retry_timeout must be positive"
        );
        anyhow::ensure!(
            !self.connect_timeout.is_zero(),
            "router connect_timeout must be positive"
        );
        anyhow::ensure!(
            !self.idle_read_timeout.is_zero(),
            "router idle_read_timeout must be positive"
        );
        Ok(())
    }
}

#[derive(Clone)]
pub struct ShardRouter {
    state: Arc<RouterState>,
}

struct RouterState {
    options: RouterOptions,
    ring: RingState,
    resolver: Arc<dyn Resolver>,
    client: reqwest::Client,
    metrics: Arc<RouterMetrics>,
}

impl ShardRouter {
    pub fn new(
        options: RouterOptions,
        resolver: Arc<dyn Resolver>,
        clock: Arc<dyn Clock>,
    ) -> anyhow::Result<Self> {
        options.validate()?;
        // The client must behave as a transparent hop: no redirect following so
        // stored zstd bodies pass through untouched (gzip/zstd features are not
        // enabled on reqwest here). Timeouts bound progress, never total transfer
        // time: connect_timeout detects dead backends, read_timeout fails stalled
        // responses.
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(options.connect_timeout)
            .read_timeout(options.idle_read_timeout)
            .user_agent(concat!("flywheel-router/", env!("CARGO_PKG_VERSION")))
            .build()?;
        let ring = RingState::new(
            clock,
            options.failure_limit,
            options.retry_timeout.as_secs(),
        );
        Ok(Self {
            state: Arc::new(RouterState {
                options,
                ring,
                resolver,
                client,
                metrics: Arc::new(RouterMetrics::new()?),
            }),
        })
    }

    pub fn router(&self) -> Router {
        let router = Router::new()
            .route("/health/live", get(|| async { StatusCode::OK }))
            // Serving is the only readiness condition: an empty ring still answers
            // build-cache traffic with misses and write bypasses.
            .route("/health/ready", get(|| async { StatusCode::OK }))
            .route("/metrics", get(metrics_handler))
            .route("/status", get(status))
            .fallback(forward);
        with_http_tracing(router, router_request_span).with_state(Arc::clone(&self.state))
    }

    /// Runs one discovery pass; tests drive membership through this determinately.
    pub async fn refresh_once(&self) -> anyhow::Result<Duration> {
        discovery::refresh_once(
            &self.state.ring,
            self.state.resolver.as_ref(),
            &self.state.options.srv,
        )
        .await
    }

    /// The background discovery loop, cancelled on shutdown.
    pub async fn run_discovery(&self, cancellation: CancellationToken) {
        let state = Arc::clone(&self.state);
        discovery::run(
            &state.ring,
            state.resolver.as_ref(),
            &state.options.srv,
            state.options.refresh_max,
            cancellation,
        )
        .await;
    }
}

/// Entry point for the `flywheel-router` binary.
pub async fn run(arguments: crate::cli::RouterArgs) -> anyhow::Result<()> {
    let startup = Instant::now();
    let listen = arguments.listen;
    let options = arguments.options();
    options.validate()?;
    let srv = options.srv.clone();
    let failure_limit = options.failure_limit;
    let retry_timeout_seconds = options.retry_timeout.as_secs();
    let connect_timeout_seconds = options.connect_timeout.as_secs();
    let idle_read_timeout_seconds = options.idle_read_timeout.as_secs();
    let resolver = Arc::new(discovery::DnsResolver::from_system()?);
    let router = ShardRouter::new(options, resolver, Arc::new(SystemClock))?;
    // Populate initial membership before binding so fresh router pods do not
    // serve avoidable cold misses or 503s while the first SRV lookup runs.
    if let Err(error) = router.refresh_once().await {
        tracing::warn!(%error, srv = %srv, "initial DNS discovery refresh failed");
        router.state.ring.record_refresh_error(error.to_string());
    }
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let cancellation = CancellationToken::new();
    let discovery_task = tokio::spawn({
        let router = router.clone();
        let cancellation = cancellation.clone();
        async move { router.run_discovery(cancellation).await }
    });
    tracing::info!(
        component = "router",
        version = env!("CARGO_PKG_VERSION"),
        %listen,
        srv,
        failure_limit,
        retry_timeout_seconds,
        connect_timeout_seconds,
        idle_read_timeout_seconds,
        startup_ms = startup.elapsed().as_millis() as u64,
        "Flywheel router is ready"
    );
    axum::serve(listener, router.router())
        .with_graceful_shutdown(shutdown_signal("router", cancellation.clone()))
        .await?;
    cancellation.cancel();
    let _ = discovery_task.await;
    tracing::info!(component = "router", "shutdown complete");
    Ok(())
}

#[derive(Debug, Eq, PartialEq)]
struct RoutedKey {
    kind: String,
    id: String,
    class: RouteClass,
}

fn router_request_span(request: &Request) -> tracing::Span {
    let request_id = request_id(request.headers());
    let span = tracing::info_span!(
        "http_request",
        component = "router",
        %request_id,
        method = %request.method(),
        operation = tracing::field::Empty,
        key = tracing::field::Empty,
        class = tracing::field::Empty,
    );
    // Control routes have fixed static paths; every other request is classified
    // once by the forwarder, which records these fields on the span itself.
    let path = request.uri().path();
    if matches!(
        path,
        "/health/live" | "/health/ready" | "/metrics" | "/status"
    ) {
        span.record("operation", path);
        span.record("key", "");
        span.record("class", "control");
    }
    span
}

/// Derives the routing object from a request path via the shared route classifier,
/// falling back to the full path for unrecognized routes.
fn classify(method: &Method, path: &str) -> RoutedKey {
    match classify_route(method, path) {
        Some(identity) => RoutedKey {
            kind: identity.kind.to_owned(),
            id: identity.id.into_owned(),
            class: identity.class,
        },
        // No stable semantic ID: the documented fallback keys on the full path and
        // keeps the route's own failure semantics.
        None => RoutedKey {
            kind: "path".to_owned(),
            id: path.to_owned(),
            class: RouteClass::Passthrough,
        },
    }
}

async fn forward(State(state): State<Arc<RouterState>>, request: Request) -> Response {
    state.metrics.requests.inc();
    // Telemetry only: the purpose header separates speculative prefetch traffic
    // from foreground traffic in the counters and is forwarded untouched. It never
    // affects routing, admission, or the response.
    let observation =
        PrefetchObservation::from_headers(request.headers(), Arc::clone(&state.metrics), None);
    let started = Instant::now();
    let (response, outcome) = forward_request(&state, request).await;
    state
        .metrics
        .forward_duration
        .observe(started.elapsed().as_secs_f64());
    match observation {
        Some(observation) => observe_prefetch_body(response, observation, outcome),
        None => response,
    }
}

async fn forward_request(
    state: &Arc<RouterState>,
    request: Request,
) -> (Response, PrefetchOutcome) {
    let routed = classify(request.method(), request.uri().path());
    let span = tracing::Span::current();
    span.record("operation", routed.kind.as_str());
    span.record("key", routed.id.as_str());
    span.record("class", routed.class.as_str());
    let Some(position) = ring::key_position(&routed.kind, &routed.id) else {
        return (
            StatusCode::URI_TOO_LONG.into_response(),
            PrefetchOutcome::Unavailable,
        );
    };
    let ring = state.ring.ring();
    let Some(owner) = ring.owner(position) else {
        return (
            degrade(state, routed.class, true),
            PrefetchOutcome::Unavailable,
        );
    };
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or("/", |path_and_query| path_and_query.as_str());
    let url = format!("http://{}{}", owner.address, path_and_query);
    let (parts, body) = request.into_parts();
    // Axum and reqwest share one `http` crate, so the inbound method is the outbound
    // method — no textual round-trip. Avoid attaching a streamed body to bodyless
    // methods so reqwest does not add Transfer-Encoding: chunked.
    let has_body = parts.headers.contains_key(header::CONTENT_LENGTH)
        || parts.headers.contains_key(header::TRANSFER_ENCODING);
    let bodyless = matches!(parts.method, Method::GET | Method::HEAD)
        || (parts.method == Method::DELETE && !has_body);
    let hop_headers = connection_header_tokens(&parts.headers);
    let mut upstream = state.client.request(parts.method, url);
    for (name, value) in &parts.headers {
        if !skip_request_header(name.as_str(), &hop_headers) {
            upstream = upstream.header(name.as_str(), value.as_bytes());
        }
    }
    if !bodyless {
        upstream = upstream.body(reqwest::Body::wrap_stream(body.into_data_stream()));
    }
    match upstream.send().await {
        Ok(response) => {
            // Receiving response headers completes the send and proves the member is
            // reachable. Status and later body consumption do not affect ejection.
            state.ring.record_success(&owner.id);
            state.metrics.forwarded.inc();
            let outcome = PrefetchOutcome::from_status(response.status());
            (proxied_response(response), outcome)
        }
        Err(error) => {
            tracing::warn!(%error, owner = owner.id, "forwarded request failed");
            record_send_failure(state, owner, &error);
            (
                degrade(state, routed.class, false),
                PrefetchOutcome::Unavailable,
            )
        }
    }
}

/// Counts every send failure in telemetry, and counts it toward ejection only
/// when attributable to the backend (connect refused or timed out). A client
/// aborting its own upload mid-stream also fails `send()`, and that must not
/// eject a healthy shard — a genuinely dead backend produces a connect failure
/// on the very next request anyway.
fn record_send_failure(state: &RouterState, owner: &RingMember, error: &reqwest::Error) {
    state.metrics.forward_failures.inc();
    if !(error.is_connect() || error.is_timeout()) {
        return;
    }
    if state.ring.record_failure(&owner.id) {
        tracing::warn!(owner = owner.id, "backend ejected from the continuum");
        state.metrics.ejections.inc();
    }
}

/// Synthesizes the route's degraded response when no backend exchange happened:
/// the failed request is never replayed against the rebuilt continuum.
fn degrade(state: &RouterState, class: RouteClass, empty_ring: bool) -> Response {
    match class {
        RouteClass::BuildCacheRead => {
            state.metrics.synthesized_misses.inc();
            StatusCode::NOT_FOUND.into_response()
        }
        RouteClass::BuildCacheWrite => {
            state.metrics.synthesized_bypasses.inc();
            StatusCode::OK.into_response()
        }
        RouteClass::Passthrough => {
            state.metrics.unavailable.inc();
            if empty_ring {
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            } else {
                StatusCode::BAD_GATEWAY.into_response()
            }
        }
    }
}

/// Transparently streams the backend body. Backend health was already judged when
/// `send()` returned response headers, so body errors are only client-visible errors.
fn proxied_response(upstream: reqwest::Response) -> Response {
    let hop_headers = connection_header_tokens(upstream.headers());
    let mut builder = Response::builder().status(upstream.status().as_u16());
    for (name, value) in upstream.headers() {
        if !skip_response_header(name.as_str(), &hop_headers) {
            builder = builder.header(name.as_str(), value.as_bytes());
        }
    }
    builder
        .body(Body::from_stream(upstream.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

/// RFC 9110 §7.6.1: header field names listed in `Connection` are hop-by-hop and
/// must be removed before forwarding.
fn connection_header_tokens(headers: &HeaderMap) -> Vec<String> {
    let mut tokens = Vec::new();
    for value in headers.get_all(header::CONNECTION) {
        if let Ok(text) = value.to_str() {
            for token in text.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                tokens.push(token.to_ascii_lowercase());
            }
        }
    }
    tokens
}

/// Hop-by-hop request headers. `Content-Length` passes through: the inbound
/// server already enforces it on the streamed body, and shards use it to size
/// reservations up front.
fn skip_request_header(name: &str, connection_tokens: &[String]) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "expect"
    ) || connection_tokens.iter().any(|token| token == name)
}

fn skip_response_header(name: &str, connection_tokens: &[String]) -> bool {
    matches!(
        name,
        "connection" | "keep-alive" | "te" | "trailer" | "transfer-encoding" | "upgrade"
    ) || connection_tokens.iter().any(|token| token == name)
}

#[derive(Serialize)]
struct RouterStatus {
    srv: String,
    #[serde(flatten)]
    ring: RingStatus,
}

/// The operational ring view: SRV name, fingerprint, and members. Never routes,
/// addresses, or manifests — the router stays the topology boundary.
async fn status(State(state): State<Arc<RouterState>>) -> Response {
    Json(RouterStatus {
        srv: state.options.srv.clone(),
        ring: state.ring.status(),
    })
    .into_response()
}

async fn metrics_handler(State(state): State<Arc<RouterState>>) -> Response {
    let status = state.ring.status();
    let ejected = status
        .members
        .iter()
        .filter(|member| member.ejected)
        .count();
    metrics_response(state.metrics.encode(status.members.len(), ejected))
}
