//! Shared HTTP transport helpers (tracing, request IDs, Prometheus responses,
//! prefetch stream observation, and graceful shutdown signals).

use crate::{
    headers::REQUEST_ID_HEADER,
    telemetry::{PrefetchObservation, PrefetchOutcome, PrefetchRecorder},
};
use ::http::{HeaderValue, Request as HttpRequest, StatusCode, header};
use axum::{
    Router,
    body::Body,
    extract::Request,
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use tokio_util::sync::CancellationToken;
use tower::ServiceBuilder;
use tower_http::{
    LatencyUnit,
    request_id::{MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer},
    trace::{DefaultOnFailure, DefaultOnResponse, TraceLayer},
};

pub fn metrics_response(encoded: prometheus::Result<Vec<u8>>) -> Response {
    match encoded {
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

#[derive(Clone, Default)]
struct MakeRequestUlid;

impl MakeRequestId for MakeRequestUlid {
    fn make_request_id<B>(&mut self, _request: &HttpRequest<B>) -> Option<RequestId> {
        let value = ulid::Ulid::new()
            .to_string()
            .parse::<HeaderValue>()
            .expect("canonical ULID is a valid header value");
        Some(RequestId::new(value))
    }
}

/// Wraps a prefetch response body so the observation follows the bytes the client
/// actually receives. The observation lives in the stream state and is dropped with
/// it, whether the stream ends or the client goes away.
pub fn observe_prefetch_body<R>(
    response: Response,
    mut observation: PrefetchObservation<R>,
    outcome: PrefetchOutcome,
) -> Response
where
    R: PrefetchRecorder + Send + Sync + 'static,
{
    observation.record_response(response.status().as_u16(), outcome);
    let (parts, body) = response.into_parts();
    let stream = Box::pin(body.into_data_stream());
    let observed = futures_util::stream::unfold(
        (stream, observation),
        |(mut stream, mut observation)| async move {
            match stream.next().await {
                Some(Ok(bytes)) => {
                    observation.add_bytes(bytes.len());
                    Some((Ok(bytes), (stream, observation)))
                }
                Some(Err(error)) => Some((Err(error), (stream, observation))),
                None => {
                    observation.complete();
                    None
                }
            }
        },
    );
    Response::from_parts(parts, Body::from_stream(observed))
}

/// Applies the shared request-ID assignment/propagation and HTTP tracing stack to a
/// router, parameterized only by the component's span builder. Runs on `.layer(...)`
/// so every request (including fallback forwarding and unmatched 404/405 responses)
/// receives `x-request-id` and an `http_request` tracing span.
pub fn with_http_tracing<S>(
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
