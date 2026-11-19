//! Broker counters, updated with relaxed atomics on the hot path and logged as per-second
//! rates on a fixed interval.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use tracing::info;

/// Counters shared by every task.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    /// Topic messages received from clients (datagram entries + stream frames).
    pub(crate) msgs_in: AtomicU64,
    /// Payload bytes received.
    pub(crate) bytes_in: AtomicU64,
    /// Messages queued to subscribers (one per subscriber).
    pub(crate) msgs_out: AtomicU64,
    /// Position updates received.
    pub(crate) positions: AtomicU64,
    /// Messages dropped: busy shard or relevancy inbox, unknown topic, wrong channel, ACL.
    pub(crate) dropped: AtomicU64,
    /// Slow consumers disconnected.
    pub(crate) kicks: AtomicU64,
    /// Connected clients (incremented after the handshake).
    pub(crate) connected: AtomicU64,
}

impl Metrics {
    pub(crate) fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Relaxed);
    }
}

/// Logs rates every `interval` until the process ends.
pub(crate) async fn log(metrics: Arc<Metrics>, interval: Duration) {
    let mut tick = tokio::time::interval(interval);
    tick.tick().await;
    let read = |m: &Metrics| {
        [
            m.msgs_in.load(Relaxed),
            m.bytes_in.load(Relaxed),
            m.msgs_out.load(Relaxed),
            m.positions.load(Relaxed),
            m.dropped.load(Relaxed),
        ]
    };
    let mut last = read(&metrics);
    let mut at = Instant::now();
    loop {
        tick.tick().await;
        let now = read(&metrics);
        let ms = u64::try_from(at.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        at = Instant::now();
        let rate = |i: usize| (now[i] - last[i]) * 1000 / ms;
        info!(
            target: "pubsub_server::metrics",
            connected = metrics.connected.load(Relaxed),
            msgs_in_per_s = rate(0),
            kib_in_per_s = rate(1) / 1024,
            msgs_out_per_s = rate(2),
            positions_per_s = rate(3),
            dropped_per_s = rate(4),
            kicks_total = metrics.kicks.load(Relaxed),
            "metrics"
        );
        last = now;
    }
}
