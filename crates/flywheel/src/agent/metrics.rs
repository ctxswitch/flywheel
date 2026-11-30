use crate::telemetry::{
    PrefetchRecorder, encode_registry, histogram, int_counter, int_gauge, saturating_i64,
    transfer_buckets,
};
use prometheus::{Histogram, IntCounter, IntGauge, Registry};
use std::time::Duration;

pub(super) struct AgentMetrics {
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

impl AgentMetrics {
    pub(super) fn new() -> prometheus::Result<Self> {
        let registry = Registry::new();
        Ok(Self {
            requests: int_counter(
                &registry,
                "flywheel_agent_requests_total",
                "Requests received by the routing agent.",
            )?,
            forwarded: int_counter(
                &registry,
                "flywheel_agent_forwarded_total",
                "Requests forwarded to a shard.",
            )?,
            forward_duration: histogram(
                &registry,
                "flywheel_agent_forward_duration_seconds",
                "Time from agent request receipt until response headers are ready.",
                request_buckets(),
            )?,
            forward_failures: int_counter(
                &registry,
                "flywheel_agent_forward_failures_total",
                "Shard connection failures and send timeouts.",
            )?,
            synthesized_misses: int_counter(
                &registry,
                "flywheel_agent_synthesized_misses_total",
                "Build-cache misses synthesized without a shard response.",
            )?,
            synthesized_bypasses: int_counter(
                &registry,
                "flywheel_agent_synthesized_write_bypasses_total",
                "Build-cache write successes synthesized without storing the body.",
            )?,
            unavailable: int_counter(
                &registry,
                "flywheel_agent_unavailable_total",
                "Non-build-cache requests that could not reach an owner.",
            )?,
            ejections: int_counter(
                &registry,
                "flywheel_agent_ejections_total",
                "Shard ejections from the routing ring.",
            )?,
            prefetch_requests: int_counter(
                &registry,
                "flywheel_agent_prefetch_requests_total",
                "Prefetch requests received by the routing agent.",
            )?,
            prefetch_hits: int_counter(
                &registry,
                "flywheel_agent_prefetch_hits_total",
                "Prefetch requests answered successfully by a shard.",
            )?,
            prefetch_misses: int_counter(
                &registry,
                "flywheel_agent_prefetch_misses_total",
                "Prefetch requests answered with a cache miss.",
            )?,
            prefetch_unavailable: int_counter(
                &registry,
                "flywheel_agent_prefetch_unavailable_total",
                "Prefetch requests unavailable because no shard produced a cache response.",
            )?,
            prefetch_response_bytes: int_counter(
                &registry,
                "flywheel_agent_prefetch_response_bytes_total",
                "Prefetch response bytes actually streamed through the agent.",
            )?,
            prefetch_in_flight: int_gauge(
                &registry,
                "flywheel_agent_prefetch_in_flight",
                "Prefetch response bodies currently streaming through the agent.",
            )?,
            prefetch_completed: int_counter(
                &registry,
                "flywheel_agent_prefetch_completed_total",
                "Prefetch response bodies streamed to completion.",
            )?,
            prefetch_cancelled: int_counter(
                &registry,
                "flywheel_agent_prefetch_cancelled_total",
                "Prefetch response bodies dropped before completion.",
            )?,
            prefetch_transfer_duration: histogram(
                &registry,
                "flywheel_agent_prefetch_transfer_duration_seconds",
                "Prefetch response body lifetime through the agent.",
                transfer_buckets(),
            )?,
            ring_members: int_gauge(
                &registry,
                "flywheel_agent_ring_members",
                "Members in the current routing ring.",
            )?,
            ring_ejected: int_gauge(
                &registry,
                "flywheel_agent_ring_ejected",
                "Members currently ejected from the routing ring.",
            )?,
            registry,
        })
    }

    pub(super) fn record_prefetch_status(&self, status: reqwest::StatusCode) {
        if status.is_success() {
            self.prefetch_hits.inc();
        } else if status == reqwest::StatusCode::NOT_FOUND {
            self.prefetch_misses.inc();
        } else {
            self.prefetch_unavailable.inc();
        }
    }

    pub(super) fn record_prefetch_unavailable(&self) {
        self.prefetch_unavailable.inc();
    }

    pub(super) fn encode(&self, members: usize, ejected: usize) -> prometheus::Result<Vec<u8>> {
        self.ring_members.set(saturating_i64(members as u64));
        self.ring_ejected.set(saturating_i64(ejected as u64));
        encode_registry(&self.registry)
    }
}

impl PrefetchRecorder for AgentMetrics {
    fn prefetch_started(&self) -> i64 {
        self.prefetch_requests.inc();
        self.prefetch_in_flight.inc();
        self.prefetch_in_flight.get()
    }

    /// The agent classifies a prefetch where it learns the outcome — a forwarded
    /// response, an empty ring, or a send failure — because a degraded build-cache
    /// read returns `404` and must count as `unavailable`, not a shard `miss`.
    fn prefetch_response(&self, _status: u16) {}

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
