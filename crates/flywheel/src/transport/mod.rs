pub mod http;
pub(crate) mod routes;

use crate::telemetry::{MakeRequestUlid, REQUEST_ID_HEADER};
use ::http::{HeaderMap, header};
use axum::{Router, extract::Request};
use tokio_util::sync::CancellationToken;
use tower::ServiceBuilder;
use tower_http::{
    LatencyUnit,
    request_id::{PropagateRequestIdLayer, SetRequestIdLayer},
    trace::{DefaultOnFailure, DefaultOnResponse, TraceLayer},
};

/// Parses a `Content-Length` header so uploads can size their reservation up front.
pub(crate) fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

/// Applies the shared request-ID assignment/propagation and HTTP tracing stack to a
/// router, parameterized only by the component's span builder.
pub(crate) fn with_http_tracing<S>(
    router: Router<S>,
    make_span: fn(&Request) -> tracing::Span,
) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(
        ServiceBuilder::new()
            .layer(SetRequestIdLayer::new(
                REQUEST_ID_HEADER.clone(),
                MakeRequestUlid,
            ))
            .layer(
                TraceLayer::new_for_http()
                    .make_span_with(make_span)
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
}

/// Waits for `SIGINT`, logs the shutdown request under `component`, and cancels the
/// shared token so background tasks wind down alongside the HTTP server.
pub async fn shutdown_signal(component: &'static str, cancellation: CancellationToken) {
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::error!(%error, "shutdown signal failed");
    }
    tracing::info!(component, "shutdown requested");
    cancellation.cancel();
}
