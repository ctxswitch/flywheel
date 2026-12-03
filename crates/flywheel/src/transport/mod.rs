pub mod http;
pub(crate) mod routes;

use crate::telemetry::{MakeRequestUlid, REQUEST_ID_HEADER};
use ::http::{
    HeaderMap,
    header::{self, AsHeaderName},
};
use axum::{Router, extract::Request};
use tokio_util::sync::CancellationToken;
use tower::ServiceBuilder;
use tower_http::{
    LatencyUnit,
    request_id::{PropagateRequestIdLayer, SetRequestIdLayer},
    trace::{DefaultOnFailure, DefaultOnResponse, TraceLayer},
};

/// Returns a header's UTF-8/ASCII string value when present and valid.
pub(crate) fn header_str(headers: &HeaderMap, name: impl AsHeaderName) -> Option<&str> {
    headers.get(name)?.to_str().ok()
}

/// Returns a header's owned string value when present and valid.
pub(crate) fn header_string(headers: &HeaderMap, name: impl AsHeaderName) -> Option<String> {
    header_str(headers, name).map(str::to_owned)
}

/// Parses a `Content-Length` header so uploads can size their reservation up front.
pub(crate) fn content_length(headers: &HeaderMap) -> Option<u64> {
    header_str(headers, header::CONTENT_LENGTH)?.parse().ok()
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

/// Waits for `SIGINT` or (on Unix) `SIGTERM`, logs the shutdown request under
/// `component`, and cancels the shared token so background tasks wind down alongside
/// the HTTP server.
pub async fn shutdown_signal(component: &'static str, cancellation: CancellationToken) {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "SIGINT handler failed");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::error!(%error, "SIGTERM handler failed");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    let signal = tokio::select! {
        () = ctrl_c => "SIGINT",
        () = terminate => "SIGTERM",
    };
    tracing::info!(component, signal, "shutdown requested");
    cancellation.cancel();
}
