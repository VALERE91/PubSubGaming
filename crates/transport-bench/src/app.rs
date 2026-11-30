//! The application side, shared by every transport: the server's routing (reflect or fan-out)
//! and the clients' traffic and measurements. Transports only move bytes.

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use hdrhistogram::Histogram;

use crate::metrics::{Counts, histogram};
use crate::wire::{self, Channel, Header};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the server does with each message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Back to its sender (application-level RTT, as in the CoG study).
    Reflect,
    /// To the `k` clients after the sender (ids `sender+1 ..= sender+k`, modulo the client
    /// count): a game server broadcasting state to nearby players.
    Fanout(usize),
}

/// Warmup, measuring, done: counters and histograms only record while measuring.
///
/// The client also sets a delivery window, `[start, cut)` in its clock (µs): the messages it
/// sends in it are counted, and so are those of them that come back while measuring. The cut
/// leaves them the rest of the measured window to arrive, so the delivered fraction needs no
/// longer run, and a message later than that counts as lost (for a game it is).
#[derive(Debug, Default)]
pub(crate) struct Phase {
    state: AtomicU8,
    delivery: [AtomicU64; 2],
}

impl Phase {
    const MEASURING: u8 = 1;
    const DONE: u8 = 2;

    pub(crate) fn measuring(&self) -> bool {
        self.state.load(Ordering::Relaxed) == Self::MEASURING
    }

    pub(crate) fn done(&self) -> bool {
        self.state.load(Ordering::Relaxed) == Self::DONE
    }

    pub(crate) fn start_measuring(&self) {
        self.state.store(Self::MEASURING, Ordering::Relaxed);
    }

    pub(crate) fn finish(&self) {
        self.state.store(Self::DONE, Ordering::Relaxed);
    }

    /// Sets the delivery window (call before [`Self::start_measuring`]).
    pub(crate) fn set_delivery_window(&self, start_us: u64, cut_us: u64) {
        self.delivery[0].store(start_us, Ordering::Relaxed);
        self.delivery[1].store(cut_us, Ordering::Relaxed);
    }

    /// Whether a message sent at `sent_us` belongs to the delivery window.
    pub(crate) fn in_delivery_window(&self, sent_us: u64) -> bool {
        let cut = self.delivery[1].load(Ordering::Relaxed);
        cut > 0 && (self.delivery[0].load(Ordering::Relaxed)..cut).contains(&sent_us)
    }
}

/// Per-channel message and byte counters, cheap from any thread.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    msgs: [AtomicU64; 2],
    bytes: AtomicU64,
}

impl Counters {
    pub(crate) fn add(&self, ch: Channel, bytes: usize) {
        self.msgs[ch.index()].fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Adds `other`'s totals.
    pub(crate) fn merge(&mut self, other: &Counters) {
        for i in 0..2 {
            *self.msgs[i].get_mut() += other.msgs[i].load(Ordering::Relaxed);
        }
        *self.bytes.get_mut() += other.bytes.load(Ordering::Relaxed);
    }

    pub(crate) fn counts(&self) -> (Counts, u64) {
        let mut c = Counts::default();
        for ch in Channel::ALL {
            c.add(ch, self.msgs[ch.index()].load(Ordering::Relaxed));
        }
        (c, self.bytes.load(Ordering::Relaxed))
    }
}

/// How the server reaches one client; implemented by each transport. Must not block.
pub(crate) trait Deliver: Send + Sync + 'static {
    fn deliver(&self, ch: Channel, msg: Bytes);
}

/// Server state: who is connected, and where each message goes.
pub(crate) struct Router {
    mode: Mode,
    clients: Vec<OnceLock<Box<dyn Deliver>>>,
    connected: AtomicU64,
    pub(crate) phase: Phase,
    pub(crate) received: Counters,
    pub(crate) sent: Counters,
}

impl Router {
    pub(crate) fn new(mode: Mode, clients: usize) -> Self {
        Self {
            mode,
            clients: (0..clients).map(|_| OnceLock::new()).collect(),
            connected: AtomicU64::new(0),
            phase: Phase::default(),
            received: Counters::default(),
            sent: Counters::default(),
        }
    }

    /// Registers client `id`'s connection. False for an out-of-range or repeated id.
    pub(crate) fn connect(&self, id: u32, d: Box<dyn Deliver>) -> bool {
        let ok = self
            .clients
            .get(id as usize)
            .is_some_and(|slot| slot.set(d).is_ok());
        if ok {
            self.connected.fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    pub(crate) fn connected(&self) -> usize {
        usize::try_from(self.connected.load(Ordering::Relaxed)).unwrap_or(usize::MAX)
    }

    /// Routes one received message.
    pub(crate) fn route(&self, msg: &Bytes) {
        let Some(h) = wire::decode(msg) else {
            return;
        };
        let measuring = self.phase.measuring();
        if measuring {
            self.received.add(h.channel, msg.len());
        }
        let n = self.clients.len();
        let send = |to: usize| {
            if let Some(d) = self.clients[to].get() {
                if measuring {
                    self.sent.add(h.channel, msg.len());
                }
                d.deliver(h.channel, msg.clone());
            }
        };
        let from = h.sender as usize;
        match self.mode {
            Mode::Reflect if from < n => send(from),
            Mode::Fanout(k) if from < n => {
                for j in 1..=k.min(n.saturating_sub(1)) {
                    send((from + j) % n);
                }
            }
            _ => {}
        }
    }
}

/// Traffic of one client.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Traffic {
    pub(crate) unreliable_hz: u32,
    pub(crate) reliable_hz: u32,
    pub(crate) payload: usize,
}

/// What the clients sent: everything measured, and the part in the delivery window.
#[derive(Debug, Default)]
pub(crate) struct Sent {
    pub(crate) all: Counters,
    pub(crate) for_delivery: Counters,
}

/// How a client sends; implemented by each transport. Must not block.
pub(crate) trait Outbound: Send + Sync + 'static {
    fn send(&self, ch: Channel, msg: Bytes);
}

/// Latency histograms and the highest sequence number seen, per channel.
struct Seen {
    hist: [Histogram<u64>; 2],
    max_seq: [u64; 2],
}

/// Measurements of one client (its own lock: uncontended).
pub(crate) struct Recorder {
    seen: Mutex<Seen>,
    pub(crate) received: Counters,
    /// Messages sent in the delivery window that came back (see [`Phase`]).
    pub(crate) delivered: Counters,
    /// Messages that arrived after a later one of the same channel: the path reordered them
    /// (raw UDP and datagrams show it; ordered streams hide it from the application).
    pub(crate) reordered: Counters,
    epoch: Instant,
    phase: Arc<Phase>,
}

impl Recorder {
    pub(crate) fn new(epoch: Instant, phase: Arc<Phase>) -> Self {
        Self {
            seen: Mutex::new(Seen {
                hist: [histogram(), histogram()],
                max_seq: [0; 2],
            }),
            received: Counters::default(),
            delivered: Counters::default(),
            reordered: Counters::default(),
            epoch,
            phase,
        }
    }

    /// Called by the transport for every message this client receives.
    pub(crate) fn on_message(&self, msg: &[u8]) {
        if !self.phase.measuring() {
            return;
        }
        let Some(h) = wire::decode(msg) else {
            return;
        };
        let now = now_us(self.epoch);
        let i = h.channel.index();
        self.received.add(h.channel, msg.len());
        if self.phase.in_delivery_window(h.sent_us) {
            self.delivered.add(h.channel, msg.len());
        }
        let mut seen = lock(&self.seen);
        if h.seq < seen.max_seq[i] {
            self.reordered.add(h.channel, msg.len());
        } else {
            seen.max_seq[i] = h.seq;
        }
        let _ = seen.hist[i].record(now.saturating_sub(h.sent_us).max(1));
    }

    pub(crate) fn merge_into(&self, out: &mut [Histogram<u64>; 2]) {
        let seen = lock(&self.seen);
        for ch in Channel::ALL {
            let _ = out[ch.index()].add(&seen.hist[ch.index()]);
        }
    }
}

pub(crate) fn now_us(epoch: Instant) -> u64 {
    u64::try_from(epoch.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// Sends one client's traffic until the run is done. Ticks are offset by `phase_offset` so
/// that clients don't all send in the same instant.
pub(crate) async fn drive(
    id: u32,
    out: Arc<dyn Outbound>,
    traffic: Traffic,
    epoch: Instant,
    phase: Arc<Phase>,
    sent: Arc<Sent>,
    phase_offset: f64,
) {
    let period = |hz: u32| Duration::from_secs(1) / hz.max(1);
    let (pu, pr) = (period(traffic.unreliable_hz), period(traffic.reliable_hz));
    let start = tokio::time::Instant::now();
    let mut next = [
        start + pu.mul_f64(phase_offset),
        start + pr.mul_f64(phase_offset),
    ];
    let mut seq = [0u64; 2];
    loop {
        let ch = if next[0] <= next[1] {
            Channel::Unreliable
        } else {
            Channel::Reliable
        };
        let i = ch.index();
        tokio::time::sleep_until(next[i]).await;
        if phase.done() {
            return;
        }
        if (ch == Channel::Unreliable && traffic.unreliable_hz > 0)
            || (ch == Channel::Reliable && traffic.reliable_hz > 0)
        {
            seq[i] += 1;
            let sent_us = now_us(epoch);
            let msg = wire::encode(
                Header {
                    channel: ch,
                    sender: id,
                    seq: seq[i],
                    sent_us,
                },
                traffic.payload,
            );
            if phase.measuring() {
                sent.all.add(ch, msg.len());
            }
            // By timestamp alone, as the recorder counts it (the window opens just before
            // measuring starts).
            if phase.in_delivery_window(sent_us) {
                sent.for_delivery.add(ch, msg.len());
            }
            out.send(ch, msg);
        }
        // Fixed schedule: a late tick does not shift the next ones.
        next[i] += if i == 0 { pu } else { pr };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Log = Arc<Mutex<Vec<(usize, Channel)>>>;

    struct Sink(Log, usize);

    impl Deliver for Sink {
        fn deliver(&self, ch: Channel, _msg: Bytes) {
            lock(&self.0).push((self.1, ch));
        }
    }

    fn router(mode: Mode, n: usize) -> (Router, Log) {
        let r = Router::new(mode, n);
        let log = Arc::new(Mutex::new(Vec::new()));
        for i in 0..n {
            assert!(r.connect(u32::try_from(i).unwrap(), Box::new(Sink(log.clone(), i))));
        }
        (r, log)
    }

    fn msg(sender: u32) -> Bytes {
        wire::encode(
            Header {
                channel: Channel::Reliable,
                sender,
                seq: 1,
                sent_us: 0,
            },
            64,
        )
    }

    fn at(seq: u64, sent_us: u64) -> Bytes {
        wire::encode(
            Header {
                channel: Channel::Unreliable,
                sender: 0,
                seq,
                sent_us,
            },
            64,
        )
    }

    #[test]
    fn recorder_counts_reordering_and_the_delivery_window() {
        let phase = Arc::new(Phase::default());
        let rec = Recorder::new(Instant::now(), phase.clone());
        rec.on_message(&at(1, 150)); // before measuring: ignored
        phase.set_delivery_window(100, 200);
        phase.start_measuring();
        for (seq, sent) in [(2, 50), (3, 120), (5, 150), (4, 140), (6, 250)] {
            rec.on_message(&at(seq, sent));
        }
        let (received, _) = rec.received.counts();
        let (delivered, _) = rec.delivered.counts();
        let (reordered, _) = rec.reordered.counts();
        assert_eq!(received.unreliable, 5);
        assert_eq!(delivered.unreliable, 3, "sent at 120, 150 and 140 only");
        assert_eq!(reordered.unreliable, 1, "seq 4 after seq 5");
        assert!(!phase.in_delivery_window(200));
    }

    #[test]
    fn reflect_returns_to_sender_and_fanout_wraps() {
        let (r, log) = router(Mode::Reflect, 3);
        r.route(&msg(1));
        assert_eq!(*lock(&log), [(1, Channel::Reliable)]);

        let (r, log) = router(Mode::Fanout(2), 3);
        r.route(&msg(2));
        assert_eq!(
            *lock(&log),
            [(0, Channel::Reliable), (1, Channel::Reliable)]
        );
        // Never back to the sender, even when k >= n.
        let (r, log) = router(Mode::Fanout(5), 3);
        r.route(&msg(0));
        assert_eq!(lock(&log).len(), 2);
        assert!(!r.connect(0, Box::new(Sink(log.clone(), 0))));
        assert!(!r.connect(9, Box::new(Sink(log, 9))));
    }
}
