use flywheel_common::telemetry::{
    PrefetchOutcome, PrefetchRecorder, encode_registry, histogram, int_counter, int_gauge,
    saturating_i64, transfer_buckets,
};
use prometheus::{Histogram, IntCounter, IntGauge, Registry};
use std::time::Duration;

pub(super) struct RouterMetrics {
    registry: Registry,
    pub(super) requests: IntCounter,
    pub(super) forwarded: IntCounter,
    pub(super) forward_duration: Histogram,
    pub(super) forward_failures: IntCounter,
    pub(super) synthesized_misses: IntCounter,
    pub(super) synthesized_bypasses: IntCounter,
    pub(super) unavailable: IntCounter,
    pub(super) ejections: IntCounter,
    prefetch_requests: IntCounter,
    prefetch_hits: IntCounter,
    prefetch_misses: IntCounter,
    prefetch_unavailable: IntCounter,
    prefetch_response_bytes: IntCounter,
    prefetch_in_flight: IntGauge,
    prefetch_completed: IntCounter,
    prefetch_cancelled: IntCounter,
    prefetch_transfer_duration: Histogram,
    ring_members: IntGauge,
    ring_ejected: IntGauge,
}

impl RouterMetrics {
    pub(super) fn new() -> prometheus::Result<Self> {
        let registry = Registry::new();
        Ok(Self {
            requests: int_counter(
                &registry,
                "flywheel_router_requests_total",
                "Requests received by the shard router.",
            )?,
            forwarded: int_counter(
                &registry,
                "flywheel_router_forwarded_total",
                "Requests forwarded to a shard.",
            )?,
            forward_duration: histogram(
                &registry,
                "flywheel_router_forward_duration_seconds",
                "Time from router request receipt until response headers are ready.",
                request_buckets(),
            )?,
            forward_failures: int_counter(
                &registry,
                "flywheel_router_forward_failures_total",
                "Shard forward send failures.",
            )?,
            synthesized_misses: int_counter(
                &registry,
                "flywheel_router_synthesized_misses_total",
                "Build-cache misses synthesized without a shard response.",
            )?,
            synthesized_bypasses: int_counter(
                &registry,
                "flywheel_router_synthesized_write_bypasses_total",
                "Build-cache write successes synthesized without storing the body.",
            )?,
            unavailable: int_counter(
                &registry,
                "flywheel_router_unavailable_total",
                "Non-build-cache requests that could not reach an owner.",
            )?,
            ejections: int_counter(
                &registry,
                "flywheel_router_ejections_total",
                "Shard ejections from the routing ring.",
            )?,
            prefetch_requests: int_counter(
                &registry,
                "flywheel_router_prefetch_requests_total",
                "Prefetch requests received by the shard router.",
            )?,
            prefetch_hits: int_counter(
                &registry,
                "flywheel_router_prefetch_hits_total",
                "Prefetch requests answered successfully by a shard.",
            )?,
            prefetch_misses: int_counter(
                &registry,
                "flywheel_router_prefetch_misses_total",
                "Prefetch requests answered with a cache miss.",
            )?,
            prefetch_unavailable: int_counter(
                &registry,
                "flywheel_router_prefetch_unavailable_total",
                "Prefetch requests unavailable because no shard produced a cache response.",
            )?,
            prefetch_response_bytes: int_counter(
                &registry,
                "flywheel_router_prefetch_response_bytes_total",
                "Prefetch response bytes actually streamed through the router.",
            )?,
            prefetch_in_flight: int_gauge(
                &registry,
                "flywheel_router_prefetch_in_flight",
                "Prefetch response bodies currently streaming through the router.",
            )?,
            prefetch_completed: int_counter(
                &registry,
                "flywheel_router_prefetch_completed_total",
                "Prefetch response bodies streamed to completion.",
            )?,
            prefetch_cancelled: int_counter(
                &registry,
                "flywheel_router_prefetch_cancelled_total",
                "Prefetch response bodies dropped before completion.",
            )?,
            prefetch_transfer_duration: histogram(
                &registry,
                "flywheel_router_prefetch_transfer_duration_seconds",
                "Prefetch response body lifetime through the router.",
                transfer_buckets(),
            )?,
            ring_members: int_gauge(
                &registry,
                "flywheel_router_ring_members",
                "Members in the current routing ring.",
            )?,
            ring_ejected: int_gauge(
                &registry,
                "flywheel_router_ring_ejected",
                "Members currently ejected from the routing ring.",
            )?,
            registry,
        })
    }

    pub(super) fn encode(&self, members: usize, ejected: usize) -> prometheus::Result<Vec<u8>> {
        self.ring_members.set(saturating_i64(members as u64));
        self.ring_ejected.set(saturating_i64(ejected as u64));
        encode_registry(&self.registry)
    }
}

impl PrefetchRecorder for RouterMetrics {
    fn prefetch_started(&self) -> i64 {
        self.prefetch_requests.inc();
        self.prefetch_in_flight.inc();
        self.prefetch_in_flight.get()
    }

    fn prefetch_outcome(&self, outcome: PrefetchOutcome) {
        match outcome {
            PrefetchOutcome::Hit => self.prefetch_hits.inc(),
            PrefetchOutcome::Miss => self.prefetch_misses.inc(),
            PrefetchOutcome::Unavailable => self.prefetch_unavailable.inc(),
        }
    }

    fn prefetch_finished(&self, duration: Duration, bytes: u64, completed: bool) {
        self.prefetch_in_flight.dec();
        self.prefetch_response_bytes.inc_by(bytes);
        self.prefetch_transfer_duration
            .observe(duration.as_secs_f64());
        if completed {
            self.prefetch_completed.inc();
        } else {
            self.prefetch_cancelled.inc();
        }
    }
}

fn request_buckets() -> Vec<f64> {
    vec![
        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
    ]
}
