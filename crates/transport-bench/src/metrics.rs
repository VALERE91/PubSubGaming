//! What a run measures, and the JSON report.
//!
//! CPU and memory come from Linux `/proc` (the testbed): process and per-thread user/system
//! time, RSS sampled every second, peak RSS. On other systems only process CPU time and peak
//! RSS are reported, through `ps` (development use). Wire bytes come from an interface's
//! counters when one is named.

use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use serde::Serialize;

use crate::wire::Channel;

/// Linux reports thread and process times in clock ticks of this size (`USER_HZ`, fixed at
/// 100 by the kernel ABI on every mainstream architecture).
const TICKS_PER_SEC: f64 = 100.0;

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

/// CPU time of one thread over the measured window.
#[derive(Debug, Serialize)]
pub(crate) struct ThreadCpu {
    pub(crate) name: String,
    pub(crate) user_s: f64,
    pub(crate) system_s: f64,
}

/// Resource use over the measured window.
#[derive(Debug, Default, Serialize)]
pub(crate) struct Resources {
    /// Process CPU seconds in user and kernel mode.
    pub(crate) user_s: f64,
    pub(crate) system_s: f64,
    /// Average cores used: (user + system) / window.
    pub(crate) cores: f64,
    /// Per-thread split, grouped by thread name (Linux only).
    pub(crate) threads: Vec<ThreadCpu>,
    /// Resident memory sampled each second (Linux only), and the peak.
    pub(crate) rss_mean_kib: u64,
    pub(crate) rss_max_kib: u64,
    pub(crate) rss_peak_kib: u64,
    /// Interface counters over the window, when `--iface` names one (Linux only).
    pub(crate) iface: Option<IfaceCounters>,
}

/// Network interface counters.
#[derive(Debug, Default, Clone, Copy, Serialize)]
pub(crate) struct IfaceCounters {
    pub(crate) tx_bytes: u64,
    pub(crate) rx_bytes: u64,
    pub(crate) tx_packets: u64,
    pub(crate) rx_packets: u64,
}

/// Process CPU at an instant: total and per thread name.
#[derive(Debug, Default, Clone)]
struct CpuSnapshot {
    user_ticks: u64,
    system_ticks: u64,
    threads: Vec<(String, u64, u64)>,
    /// Non-Linux fallback: total CPU seconds from `ps`.
    ps_seconds: Option<f64>,
}

/// Samples resources between `start` and `finish`.
#[derive(Debug)]
pub(crate) struct Sampler {
    started: Instant,
    cpu: CpuSnapshot,
    iface: Option<(String, IfaceCounters)>,
    rss: Vec<u64>,
}

impl Sampler {
    /// Starts the measured window.
    pub(crate) fn start(iface: Option<&str>) -> Self {
        Self {
            started: Instant::now(),
            cpu: cpu_snapshot(),
            iface: iface.and_then(|i| Some((i.to_owned(), iface_counters(i)?))),
            rss: Vec::new(),
        }
    }

    /// Records the current resident memory (call about once a second).
    pub(crate) fn sample_rss(&mut self) {
        if let Some(kib) = status_kib("VmRSS:") {
            self.rss.push(kib);
        }
    }

    /// Ends the window.
    pub(crate) fn finish(self) -> Resources {
        let window = self.started.elapsed().as_secs_f64().max(1e-9);
        let now = cpu_snapshot();
        let (user_s, system_s) = match (self.cpu.ps_seconds, now.ps_seconds) {
            (Some(a), Some(b)) => (b - a, 0.0),
            _ => (
                ticks(now.user_ticks, self.cpu.user_ticks),
                ticks(now.system_ticks, self.cpu.system_ticks),
            ),
        };
        let threads = now
            .threads
            .iter()
            .map(|(name, u, s)| {
                let (u0, s0) = self
                    .cpu
                    .threads
                    .iter()
                    .find(|(n, ..)| n == name)
                    .map_or((0, 0), |(_, u, s)| (*u, *s));
                ThreadCpu {
                    name: name.clone(),
                    user_s: ticks(*u, u0),
                    system_s: ticks(*s, s0),
                }
            })
            .filter(|t| t.user_s + t.system_s > 0.0)
            .collect();
        let rss_mean_kib = if self.rss.is_empty() {
            0
        } else {
            self.rss.iter().sum::<u64>() / self.rss.len() as u64
        };
        let iface = self.iface.and_then(|(name, a)| {
            let b = iface_counters(&name)?;
            Some(IfaceCounters {
                tx_bytes: b.tx_bytes.saturating_sub(a.tx_bytes),
                rx_bytes: b.rx_bytes.saturating_sub(a.rx_bytes),
                tx_packets: b.tx_packets.saturating_sub(a.tx_packets),
                rx_packets: b.rx_packets.saturating_sub(a.rx_packets),
            })
        });
        Resources {
            user_s,
            system_s,
            cores: (user_s + system_s) / window,
            threads,
            rss_mean_kib,
            rss_max_kib: self.rss.iter().copied().max().unwrap_or(0),
            rss_peak_kib: status_kib("VmHWM:").or_else(ps_peak_kib).unwrap_or(0),
            iface,
        }
    }
}

#[allow(clippy::cast_precision_loss)] // tick counts stay far below 2^52
fn ticks(now: u64, then: u64) -> f64 {
    now.saturating_sub(then) as f64 / TICKS_PER_SEC
}

/// `utime` and `stime` (fields 14 and 15) of a `/proc/.../stat` line. The command name can
/// hold spaces, so fields are counted after its closing parenthesis.
fn stat_times(stat: &str) -> Option<(u64, u64)> {
    let rest = &stat[stat.rfind(')')? + 2..];
    let mut f = rest.split_whitespace().skip(11);
    Some((f.next()?.parse().ok()?, f.next()?.parse().ok()?))
}

fn cpu_snapshot() -> CpuSnapshot {
    let Some((user_ticks, system_ticks)) = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| stat_times(&s))
    else {
        return CpuSnapshot {
            ps_seconds: ps_cpu_seconds(),
            ..CpuSnapshot::default()
        };
    };
    // Per thread, summed by name (e.g. all "tokio-runtime-w" workers together).
    let mut threads: Vec<(String, u64, u64)> = Vec::new();
    if let Ok(dir) = std::fs::read_dir("/proc/self/task") {
        for t in dir.flatten() {
            let path = t.path();
            let name = std::fs::read_to_string(path.join("comm"))
                .map(|s| s.trim().to_owned())
                .unwrap_or_default();
            let Some((u, s)) = std::fs::read_to_string(path.join("stat"))
                .ok()
                .and_then(|s| stat_times(&s))
            else {
                continue;
            };
            match threads.iter_mut().find(|(n, ..)| *n == name) {
                Some(e) => {
                    e.1 += u;
                    e.2 += s;
                }
                None => threads.push((name, u, s)),
            }
        }
    }
    CpuSnapshot {
        user_ticks,
        system_ticks,
        threads,
        ps_seconds: None,
    }
}

/// A `kB` field of `/proc/self/status`.
fn status_kib(field: &str) -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = s.lines().find(|l| l.starts_with(field))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

fn iface_counters(iface: &str) -> Option<IfaceCounters> {
    let read = |name: &str| -> Option<u64> {
        std::fs::read_to_string(format!("/sys/class/net/{iface}/statistics/{name}"))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    Some(IfaceCounters {
        tx_bytes: read("tx_bytes")?,
        rx_bytes: read("rx_bytes")?,
        tx_packets: read("tx_packets")?,
        rx_packets: read("rx_packets")?,
    })
}

fn ps(field: &str) -> Option<String> {
    let out = std::process::Command::new("ps")
        .args(["-o", field, "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    Some(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// `ps` CPU time (`[[dd-]hh:]mm:ss.cc`) in seconds.
fn ps_cpu_seconds() -> Option<f64> {
    let t = ps("time=")?;
    let mut secs = 0.0;
    for part in t.replace('-', ":").split(':') {
        secs = secs * 60.0 + part.parse::<f64>().ok()?;
    }
    Some(secs)
}

fn ps_peak_kib() -> Option<u64> {
    // shortcut: macOS `ps` gives current RSS, not the peak; development use only.
    ps("rss=")?.parse().ok()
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
    pub(crate) gns_poll_us: Option<u64>,
    pub(crate) gns_lanes: Option<u16>,
    pub(crate) gns_send_rate_min: Option<i32>,
    pub(crate) label: String,
}

/// One process's report.
#[derive(Debug, Serialize)]
pub(crate) struct Report {
    pub(crate) run: RunInfo,
    pub(crate) host: Host,
    pub(crate) window_s: f64,
    pub(crate) resources: Resources,
    pub(crate) sent: Counts,
    pub(crate) received: Counts,
    pub(crate) app_bytes_sent: u64,
    pub(crate) app_bytes_received: u64,
    /// Client only: per channel. RTT in reflector mode, one-way delay in fan-out mode.
    pub(crate) latency_unreliable: Option<Latency>,
    pub(crate) latency_reliable: Option<Latency>,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_fields_after_command_name_with_spaces() {
        let line = "1234 (tokio runtime w) S 1 2 3 4 5 6 7 8 9 10 250 75 0 0 20 0";
        assert_eq!(stat_times(line), Some((250, 75)));
    }
}
