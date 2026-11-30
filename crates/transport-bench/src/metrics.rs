//! What a run measures, and the JSON report.
//!
//! CPU, memory and interface counters come from `pubsub-resources` (Linux `/proc`; `ps`
//! elsewhere, for development).

use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
pub(crate) use pubsub_resources::{Resources, Sampler, unix_ms};
use serde::Serialize;

use crate::wire::Channel;

/// A histogram of microseconds, 1 µs to 60 s at 3 significant digits.
pub(crate) fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid bounds")
}

/// Latency summary of one channel, in microseconds.
#[derive(Debug, Serialize)]
pub(crate) struct Latency {
    pub(crate) count: u64,
    pub(crate) mean_us: f64,
    pub(crate) stdev_us: f64,
    pub(crate) p50_us: u64,
    pub(crate) p90_us: u64,
    pub(crate) p95_us: u64,
    pub(crate) p99_us: u64,
    pub(crate) p999_us: u64,
    pub(crate) max_us: u64,
}

impl Latency {
    pub(crate) fn of(h: &Histogram<u64>) -> Self {
        Self {
            count: h.len(),
            mean_us: h.mean(),
            stdev_us: h.stdev(),
            p50_us: h.value_at_quantile(0.50),
            p90_us: h.value_at_quantile(0.90),
            p95_us: h.value_at_quantile(0.95),
            p99_us: h.value_at_quantile(0.99),
            p999_us: h.value_at_quantile(0.999),
            max_us: h.max(),
        }
    }
}

/// Message counts of one side, per channel.
#[derive(Debug, Default, Serialize)]
pub(crate) struct Counts {
    pub(crate) unreliable: u64,
    pub(crate) reliable: u64,
}

impl Counts {
    pub(crate) fn add(&mut self, ch: Channel, n: u64) {
        match ch {
            Channel::Unreliable => self.unreliable += n,
            Channel::Reliable => self.reliable += n,
        }
    }
}

/// The run's settings, repeated in every report.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct RunInfo {
    pub(crate) role: &'static str,
    pub(crate) transport: String,
    pub(crate) mode: String,
    pub(crate) profile: String,
    pub(crate) clients: usize,
    pub(crate) fanout: usize,
    pub(crate) payload: usize,
    pub(crate) unreliable_hz: u32,
    pub(crate) reliable_hz: u32,
    pub(crate) warmup_s: u64,
    pub(crate) duration_s: u64,
    pub(crate) threads: usize,
    /// `manual` (GNS manual poll mode) or the sleep between polls, e.g. `200us`.
    pub(crate) gns_poll: Option<String>,
    pub(crate) gns_lanes: Option<u16>,
    pub(crate) gns_send_rate_min: Option<i32>,
    pub(crate) tcp_cc: Option<String>,
    pub(crate) tcp_thin: Option<bool>,
    /// quiche: how long an ACK may wait for data to ride on (0 = acknowledge on every pass).
    pub(crate) quiche_ack_delay_ms: Option<u64>,
    pub(crate) label: String,
}

/// One process's report.
#[derive(Debug, Serialize)]
pub(crate) struct Report {
    pub(crate) run: RunInfo,
    pub(crate) host: Host,
    pub(crate) window_s: f64,
    /// Wall-clock bounds of the measured window, to cut external samplers (perf) to it.
    pub(crate) window_unix_ms: [u64; 2],
    pub(crate) resources: Resources,
    pub(crate) sent: Counts,
    pub(crate) received: Counts,
    pub(crate) app_bytes_sent: u64,
    pub(crate) app_bytes_received: u64,
    /// Client only: messages sent in the delivery window and how many came back.
    pub(crate) delivery: Option<Delivery>,
    /// Client only: messages that arrived after a later one of their channel.
    pub(crate) reordered: Option<Counts>,
    /// Client only: per channel. RTT in reflector mode, one-way delay in fan-out mode.
    pub(crate) latency_unreliable: Option<Latency>,
    pub(crate) latency_reliable: Option<Latency>,
}

/// Delivered fraction of the clients' messages: those sent in the first `window_s` seconds of
/// the measured window, and those of them received before it ended (`tail_s` later at least).
#[derive(Debug, Serialize)]
pub(crate) struct Delivery {
    pub(crate) window_s: f64,
    pub(crate) tail_s: f64,
    pub(crate) sent: Counts,
    pub(crate) delivered: Counts,
}

/// Where the run happened, for reproducibility.
#[derive(Debug, Serialize)]
pub(crate) struct Host {
    pub(crate) os: &'static str,
    pub(crate) kernel: String,
    pub(crate) cpus: usize,
}

impl Host {
    pub(crate) fn current() -> Self {
        Self {
            os: std::env::consts::OS,
            kernel: std::fs::read_to_string("/proc/sys/kernel/osrelease")
                .map(|s| s.trim().to_owned())
                .unwrap_or_default(),
            cpus: std::thread::available_parallelism().map_or(1, Into::into),
        }
    }
}

/// Runs `f` once a second until `end`, then returns.
pub(crate) async fn every_second_until(end: Instant, mut f: impl FnMut()) {
    while Instant::now() < end {
        tokio::time::sleep(Duration::from_secs(1).min(end - Instant::now())).await;
        f();
    }
}
