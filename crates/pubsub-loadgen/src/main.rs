//! `pubsub-loadgen`: runs the MMO-like scenario against a broker and prints latency and
//! throughput. Run it on the broker host (latency uses one clock).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use pubsub_client::{CertificateDer, Transport};
use pubsub_loadgen::{Scenario, run};

/// Load generator for the gaming PubSub broker.
#[derive(Debug, Parser)]
#[command(version)]
struct Args {
    /// Broker address (its `[gns] listen` address with `--transport gns`).
    #[arg(long, default_value = "127.0.0.1:4433")]
    server: SocketAddr,
    /// `quic`, or `gns` (needs the `gns` cargo feature and a broker GNS listener).
    #[arg(long, default_value = "quic", value_parser = ["quic", "gns"])]
    transport: String,
    /// GNS: sleep this many microseconds between polls (0 = busy polling) instead of GNS's
    /// event-driven manual poll mode (the default).
    #[arg(long)]
    gns_poll_us: Option<u64>,
    /// Broker certificate (DER), e.g. written by `pubsub-server --dev --dev-cert-out`. Required
    /// with QUIC.
    #[arg(long)]
    cert: Option<PathBuf>,
    /// Dedicated-server token (must be in the broker's `server_tokens`).
    #[arg(long, default_value = "secret")]
    token: String,
    /// Simulated players.
    #[arg(long, default_value_t = 1000)]
    players: usize,
    /// World topics.
    #[arg(long, default_value_t = 500)]
    topics: usize,
    /// World edge length.
    #[arg(long, default_value_t = 1000.0)]
    world_size: f32,
    /// Topic relevancy radius.
    #[arg(long, default_value_t = 100.0)]
    radius: f32,
    /// Player speed (units per second).
    #[arg(long, default_value_t = 10.0)]
    speed: f32,
    /// World topic publish rate (Hz).
    #[arg(long, default_value_t = 20)]
    world_hz: u32,
    /// Position update rate (Hz).
    #[arg(long, default_value_t = 10)]
    position_hz: u32,
    /// Player input rate (Hz).
    #[arg(long, default_value_t = 30)]
    input_hz: u32,
    /// Payload size (bytes, >= 8).
    #[arg(long, default_value_t = 64)]
    payload: usize,
    /// Measured seconds.
    #[arg(long, default_value_t = 20)]
    duration: u64,
    /// Warmup seconds before measuring.
    #[arg(long, default_value_t = 3)]
    warmup: u64,
    /// UDP sockets shared by the players.
    #[arg(long, default_value_t = 16)]
    endpoints: usize,
    /// Concurrent handshakes while connecting.
    #[arg(long, default_value_t = 200)]
    connect_concurrency: usize,
    /// Write a JSON report here (latency, counts, our resources, the window to cut the broker's
    /// `resource_log` with).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Free text copied into the JSON report (e.g. the netem profile).
    #[arg(long, default_value = "")]
    label: String,
    /// Broker process id, to report its CPU usage next to ours.
    #[arg(long)]
    broker_pid: Option<u32>,
}

/// CPU usage of a process as reported by `ps` (percent of one core; may exceed 100).
fn cpu(pid: u32) -> Option<String> {
    let out = std::process::Command::new("ps")
        .args(["-o", "%cpu=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    Some(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn latency(h: &hdrhistogram::Histogram<u64>) -> serde_json::Value {
    let q = |p| h.value_at_quantile(p);
    serde_json::json!({
        "count": h.len(), "mean_us": h.mean(), "stdev_us": h.stdev(),
        "p50_us": q(0.5), "p90_us": q(0.9), "p95_us": q(0.95), "p99_us": q(0.99),
        "p999_us": q(0.999), "max_us": h.max(),
    })
}

fn json_report(a: &Args, r: &pubsub_loadgen::Report) -> String {
    let v = serde_json::json!({
        "scenario": {
            "transport": a.transport, "players": a.players, "topics": a.topics,
            "world_size": a.world_size, "radius": a.radius, "speed": a.speed,
            "world_hz": a.world_hz, "position_hz": a.position_hz, "input_hz": a.input_hz,
            "payload": a.payload, "warmup_s": a.warmup, "duration_s": a.duration,
            "gns_poll_us": a.gns_poll_us, "label": a.label,
        },
        "window_unix_ms": [r.window_unix_ms.0, r.window_unix_ms.1],
        "connect_ms": r.connect_time.as_secs_f64() * 1000.0,
        "world_latency": latency(&r.world_latency),
        "input_latency": latency(&r.input_latency),
        "discovered": r.discovered, "lost": r.lost,
        "publish_errors": r.publish_errors, "disconnects": r.disconnects,
        "loadgen_resources": r.resources,
    });
    serde_json::to_string_pretty(&v).unwrap_or_default()
}

#[tokio::main]
async fn main() -> ExitCode {
    let a = Args::parse();
    #[cfg(feature = "gns")]
    pubsub_client::set_gns_poll_interval(a.gns_poll_us.map(Duration::from_micros));
    let transport = if a.transport == "gns" {
        Transport::Gns
    } else {
        Transport::Quic
    };
    let cert = match (&a.cert, transport) {
        (Some(path), _) => match std::fs::read(path) {
            Ok(der) => Some(CertificateDer::from(der)),
            Err(e) => {
                eprintln!("reading {}: {e}", path.display());
                return ExitCode::FAILURE;
            }
        },
        (None, Transport::Gns) => None,
        (None, Transport::Quic) => {
            eprintln!("--cert is required with QUIC");
            return ExitCode::FAILURE;
        }
    };
    let scenario = Scenario {
        server: a.server,
        transport,
        cert,
        token: a.token.clone().into_bytes().into(),
        players: a.players,
        topics: a.topics,
        world_size: a.world_size,
        radius: a.radius,
        speed: a.speed,
        world_hz: a.world_hz,
        position_hz: a.position_hz,
        input_hz: a.input_hz,
        payload: a.payload,
        duration: Duration::from_secs(a.duration),
        warmup: Duration::from_secs(a.warmup),
        endpoints: a.endpoints,
        connect_concurrency: a.connect_concurrency,
    };
    eprintln!(
        "{} players over {}, {} topics, world {} r {}, {} s (+{} s warmup)",
        a.players, a.transport, a.topics, a.world_size, a.radius, a.duration, a.warmup
    );
    // Sample CPU near the end of the run, while the load is still on.
    let sampler = a.broker_pid.map(|pid| {
        let at = Duration::from_secs(a.warmup + a.duration.saturating_sub(1).max(1));
        tokio::spawn(async move {
            tokio::time::sleep(at).await;
            (cpu(std::process::id()), cpu(pid))
        })
    });
    match run(scenario).await {
        Ok(report) => {
            println!("{}", report.summary());
            if let Some(path) = &a.out {
                let json = json_report(&a, &report);
                if let Err(e) = std::fs::write(path, json + "\n") {
                    eprintln!("writing {}: {e}", path.display());
                    return ExitCode::FAILURE;
                }
            }
            match sampler {
                Some(s) => {
                    if let Ok((ours, broker)) = s.await {
                        println!(
                            "cpu (ps, % of one core): loadgen {}   broker {}",
                            ours.unwrap_or_default(),
                            broker.unwrap_or_default()
                        );
                    }
                }
                None => println!(
                    "cpu (ps, % of one core): loadgen {}",
                    cpu(std::process::id()).unwrap_or_default()
                ),
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("scenario failed: {e}");
            ExitCode::FAILURE
        }
    }
}
