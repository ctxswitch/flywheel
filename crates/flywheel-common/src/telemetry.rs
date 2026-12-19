//! Shared Prometheus registration helpers and prefetch observation plumbing
//! used by both `flywheel` (shards) and `flywheel-router`.

use crate::headers::{
    REQUEST_PREFETCH_CONCURRENCY_HEADER, REQUEST_PURPOSE_HEADER, REQUEST_PURPOSE_PREFETCH,
    REQUEST_SESSION_HEADER,
};
use http::{HeaderMap, StatusCode};
use prometheus::{
    Encoder, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
    TextEncoder, core::Collector,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

/// Classification of a prefetch response at header receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrefetchOutcome {
    Hit,
    Miss,
    Unavailable,
}

impl PrefetchOutcome {
    pub fn from_status(status: StatusCode) -> Self {
        if status.is_success() {
            Self::Hit
        } else if status == StatusCode::NOT_FOUND {
            Self::Miss
        } else {
            Self::Unavailable
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Unavailable => "unavailable",
        }
    }
}

/// How a prefetch body is counted. The shard and the router keep separate
/// registries, so an observation records against whichever handle started it.
pub trait PrefetchRecorder {
    /// Counts a started prefetch and returns the resulting in-flight count.
    fn prefetch_started(&self) -> i64;
    fn prefetch_outcome(&self, outcome: PrefetchOutcome);
    fn prefetch_finished(&self, duration: Duration, bytes: u64, completed: bool);
}

/// One prefetch response body, from its headers until the body is dropped. The
/// terminal counters are recorded in `Drop` so a client that abandons the transfer
/// is counted exactly like one that finishes it.
pub struct PrefetchObservation<R: PrefetchRecorder> {
    recorder: Arc<R>,
    started: Instant,
    /// The matched route, where the caller has one; the router forwards by ring
    /// position and never matches a route.
    route: Option<String>,
    session: Option<String>,
    configured_concurrency: Option<usize>,
    status: u16,
    bytes: u64,
    completed: bool,
}

impl<R: PrefetchRecorder> PrefetchObservation<R> {
    /// Starts an observation when the request carries the telemetry-only prefetch
    /// purpose header. Foreground traffic returns `None` without parsing the
    /// session or concurrency headers.
    pub fn from_headers(
        headers: &HeaderMap,
        recorder: Arc<R>,
        route: Option<String>,
    ) -> Option<Self> {
        let prefetch = headers
            .get(REQUEST_PURPOSE_HEADER)
            .is_some_and(|value| value.as_bytes() == REQUEST_PURPOSE_PREFETCH.as_bytes());
        prefetch.then(|| {
            let session = headers
                .get(REQUEST_SESSION_HEADER)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let configured_concurrency = headers
                .get(REQUEST_PREFETCH_CONCURRENCY_HEADER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok());
            Self::start(recorder, route, session, configured_concurrency)
        })
    }

    pub fn start(
        recorder: Arc<R>,
        route: Option<String>,
        session: Option<String>,
        configured_concurrency: Option<usize>,
    ) -> Self {
        let in_flight = recorder.prefetch_started();
        tracing::debug!(
            route = route.as_deref().unwrap_or(""),
            session_id = session.as_deref().unwrap_or(""),
            configured_concurrency,
            in_flight,
            "prefetch request started"
        );
        Self {
            recorder,
            started: Instant::now(),
            route,
            session,
            configured_concurrency,
            status: 0,
            bytes: 0,
            completed: false,
        }
    }

    pub fn record_response(&mut self, status: u16, outcome: PrefetchOutcome) {
        self.status = status;
        self.recorder.prefetch_outcome(outcome);
    }

    pub fn add_bytes(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes as u64);
    }

    /// Records successful exhaustion without triggering `unused_assignments` in the
    /// stream's terminal arm; `Drop` observes the completed state.
    pub fn complete(&mut self) {
        self.completed = true;
    }
}

impl<R: PrefetchRecorder> Drop for PrefetchObservation<R> {
    fn drop(&mut self) {
        let duration = self.started.elapsed();
        self.recorder
            .prefetch_finished(duration, self.bytes, self.completed);
        tracing::debug!(
            route = self.route.as_deref().unwrap_or(""),
            session_id = self.session.as_deref().unwrap_or(""),
            configured_concurrency = self.configured_concurrency,
            status = self.status,
            bytes = self.bytes,
            duration_ms = duration.as_millis() as u64,
            completed = self.completed,
            "prefetch request finished"
        );
    }
}

pub fn encode_registry(registry: &Registry) -> prometheus::Result<Vec<u8>> {
    let mut body = Vec::new();
    TextEncoder::new().encode(&registry.gather(), &mut body)?;
    Ok(body)
}

pub fn register<T>(registry: &Registry, metric: T) -> prometheus::Result<T>
where
    T: Collector + Clone + 'static,
{
    registry.register(Box::new(metric.clone()))?;
    Ok(metric)
}

pub fn int_counter(registry: &Registry, name: &str, help: &str) -> prometheus::Result<IntCounter> {
    register(registry, IntCounter::with_opts(Opts::new(name, help))?)
}

pub fn int_counter_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> prometheus::Result<IntCounterVec> {
    register(registry, IntCounterVec::new(Opts::new(name, help), labels)?)
}

pub fn int_gauge(registry: &Registry, name: &str, help: &str) -> prometheus::Result<IntGauge> {
    register(registry, IntGauge::with_opts(Opts::new(name, help))?)
}

pub fn histogram(
    registry: &Registry,
    name: &str,
    help: &str,
    buckets: Vec<f64>,
) -> prometheus::Result<Histogram> {
    register(
        registry,
        Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets))?,
    )
}

pub fn transfer_buckets() -> Vec<f64> {
    vec![0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0]
}

pub fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}
