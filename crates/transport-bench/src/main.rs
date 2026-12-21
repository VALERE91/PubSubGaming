//! `transport-bench`: QUIC, GameNetworkingSockets, UDP and TCP under the same game-like
//! traffic, measuring latency, CPU and memory per process.
//!
//! The server and the clients are separate processes (`server` / `client` subcommands), so
//! each side's resources are attributed to it and the two can run on different hosts. Every
//! transport runs the same application code (`app`); transports only move bytes. Each process
//! waits until all clients are connected, warms up, measures for the given duration, then
//! writes a JSON report.

// "CoG" (the conference) and "GameNetworkingSockets" are prose here, not code.
#![allow(clippy::doc_markdown)]

// GNS links OpenSSL and quiche embeds BoringSSL: both export the same symbols, so one process
// would run one library's calls on the other's code. Build twice (separate target dirs).
#[cfg(all(feature = "gns", feature = "quiche"))]
compile_error!("features `gns` and `quiche` are exclusive: build one binary for each");

mod app;
#[cfg(feature = "gns")]
mod gns;
mod metrics;
mod quic;
#[cfg(feature = "quiche")]
mod quiche;
mod tcp;
mod udp;
mod wire;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Args, Parser, Subcommand, ValueEnum};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::app::{Counters, Mode, Outbound, Phase, Recorder, Router, Sent, Traffic, now_us};
use crate::metrics::{
    Delivery, Host, Latency, Report, RunInfo, Sampler, every_second_until, histogram, unix_ms,
};

/// At most this much of the measured window's end is left out of the delivery count, so that
/// the messages counted have time to arrive.
const DELIVERY_TAIL: Duration = Duration::from_secs(3);
/// Seconds past a client's whole run that the server still waits for it to connect.
const CONNECT_GRACE: u64 = 30;

#[derive(Debug, Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Run the server (reflector or fan-out).
    Server(ServerArgs),
    /// Run all clients of a run in this process.
    Client(ClientArgs),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Transport {
    /// Raw UDP datagrams (no reliability): the floor.
    Udp,
    /// One TCP connection for both channels.
    Tcp,
    /// One TCP connection per channel.
    Tcp2,
    /// QUIC (quinn): datagrams + one bidirectional stream per client.
    Quic,
    /// QUIC (Cloudflare quiche, sans-IO, over our quinn-udp sockets; needs the `quiche`
    /// feature): same mapping as `quic`.
    Quiche,
    /// Valve `GameNetworkingSockets` (needs the `gns` feature).
    Gns,
}

/// Best effort: each stack with everything it supports (GSO/GRO, several I/O threads).
/// Controlled: the CoG study's setup (no segmentation offload, one I/O thread, pin the process
/// to two cores with taskset).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Profile {
    Best,
    Controlled,
}

#[derive(Debug, Clone, Args)]
struct Common {
    #[arg(long, value_enum)]
    transport: Transport,
    #[arg(long, value_enum, default_value = "best")]
    profile: Profile,
    /// Clients in the run.
    #[arg(long, default_value_t = 1)]
    clients: usize,
    /// `reflect`, or `fanout` (to `--fanout` neighbours).
    #[arg(long, default_value = "reflect", value_parser = ["reflect", "fanout"])]
    mode: String,
    #[arg(long, default_value_t = 8)]
    fanout: usize,
    /// Seconds after all clients connected before measuring.
    #[arg(long, default_value_t = 10)]
    warmup: u64,
    /// Measured seconds.
    #[arg(long, default_value_t = 60)]
    duration: u64,
    /// Runtime worker threads (default: all cores with `best`, 2 with `controlled`).
    #[arg(long)]
    threads: Option<usize>,
    /// Network interface whose counters measure bytes on the wire (Linux).
    #[arg(long)]
    iface: Option<String>,
    /// Report path (default: stdout).
    #[arg(long)]
    out: Option<PathBuf>,
    /// GNS: sleep this many microseconds between polls (0 = busy polling) instead of GNS's
    /// event-driven manual poll mode (the default).
    #[arg(long)]
    gns_poll_us: Option<u64>,
    /// GNS: 1 lane, or 2 (reliable messages on their own lane, as in the CoG study; hits a
    /// GNS 1.6.0 bug).
    #[arg(long, default_value_t = 1)]
    gns_lanes: u16,
    /// GNS: minimum send rate per connection in bytes/s, where its pacing starts (0 = GNS
    /// default, 256 KB/s).
    #[arg(long, default_value_t = 0)]
    gns_send_rate_min: i32,
    /// quiche: how long an ACK may wait for data or a second packet, in ms (0 = acknowledge
    /// whenever packets arrived, quiche's own behaviour). quiche cannot acknowledge a gap at
    /// once (RFC 9000 13.2.1), so a delay saves ACK-only packets but slows loss recovery.
    #[arg(long, default_value_t = 0)]
    quiche_ack_delay_ms: u64,
    /// TCP: thin-stream linear retransmission timeouts (Linux `TCP_THIN_LINEAR_TIMEOUTS`).
    #[arg(long)]
    tcp_thin: bool,
    /// Free text copied into the report (e.g. the netem profile).
    #[arg(long, default_value = "")]
    label: String,
}

#[derive(Debug, Args)]
struct ServerArgs {
    #[command(flatten)]
    common: Common,
    #[arg(long, default_value = "0.0.0.0:4500")]
    listen: SocketAddr,
    /// Seconds to keep serving after the measured window, so clients finish theirs.
    #[arg(long, default_value_t = 5)]
    linger: u64,
}

#[derive(Debug, Args)]
struct ClientArgs {
    #[command(flatten)]
    common: Common,
    #[arg(long, default_value = "127.0.0.1:4500")]
    server: SocketAddr,
    /// Message size in bytes (CoG study: 1000).
    #[arg(long, default_value_t = 1000)]
    payload: usize,
    #[arg(long, default_value_t = 60)]
    unreliable_hz: u32,
    #[arg(long, default_value_t = 20)]
    reliable_hz: u32,
    /// Handshakes in flight while connecting.
    #[arg(long, default_value_t = 100)]
    connect_concurrency: usize,
}

impl Common {
    fn threads(&self) -> usize {
        self.threads.unwrap_or(match self.profile {
            Profile::Best => std::thread::available_parallelism().map_or(1, Into::into),
            Profile::Controlled => 2,
        })
    }

    fn tcp(&self) -> bool {
        matches!(self.transport, Transport::Tcp | Transport::Tcp2)
    }

    fn tcp_tune(&self) -> tcp::Tune {
        tcp::Tune {
            thin: self.tcp_thin,
        }
    }

    fn mode(&self) -> Mode {
        if self.mode == "fanout" {
            Mode::Fanout(self.fanout)
        } else {
            Mode::Reflect
        }
    }

    fn info(&self, role: &'static str, traffic: Option<Traffic>) -> RunInfo {
        let t = traffic.unwrap_or(Traffic {
            unreliable_hz: 0,
            reliable_hz: 0,
            payload: 0,
        });
        RunInfo {
            role,
            transport: format!("{:?}", self.transport).to_lowercase(),
            mode: self.mode.clone(),
            profile: format!("{:?}", self.profile).to_lowercase(),
            clients: self.clients,
            fanout: if self.mode == "fanout" {
                self.fanout
            } else {
                0
            },
            payload: t.payload,
            unreliable_hz: t.unreliable_hz,
            reliable_hz: t.reliable_hz,
            warmup_s: self.warmup,
            duration_s: self.duration,
            threads: self.threads(),
            gns_poll: (self.transport == Transport::Gns).then(|| {
                self.gns_poll_us
                    .map_or_else(|| "manual".to_owned(), |us| format!("{us}us"))
            }),
            gns_lanes: (self.transport == Transport::Gns).then_some(self.gns_lanes),
            gns_send_rate_min: (self.transport == Transport::Gns).then_some(self.gns_send_rate_min),
            quiche_ack_delay_ms: (self.transport == Transport::Quiche)
                .then_some(self.quiche_ack_delay_ms),
            tcp_cc: self.tcp().then(tcp::congestion_control).flatten(),
            tcp_thin: self.tcp().then_some(self.tcp_thin),
            label: self.label.clone(),
        }
    }
}

/// The unspecified address of `peer`'s family, port 0.
pub(crate) fn any_addr(peer: SocketAddr) -> SocketAddr {
    if peer.is_ipv4() {
        ([0, 0, 0, 0], 0).into()
    } else {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    }
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let common = match &cli.cmd {
        Cmd::Server(a) => &a.common,
        Cmd::Client(a) => &a.common,
    };
    #[cfg(feature = "gns")]
    gns::configure(
        common.gns_poll_us,
        common.gns_lanes,
        common.gns_send_rate_min,
    );
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(common.threads().max(1))
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let result = rt.block_on(async {
        match cli.cmd {
            Cmd::Server(a) => server(a).await,
            Cmd::Client(a) => client(a).await,
        }
    });
    // Background tasks (readers, writers) must not hold the exit.
    rt.shutdown_background();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

type Error = Box<dyn std::error::Error + Send + Sync>;

fn write_report(out: Option<&PathBuf>, report: &Report) -> Result<(), Error> {
    let json = serde_json::to_string_pretty(report)?;
    match out {
        Some(path) => std::fs::write(path, json + "\n")?,
        None => println!("{json}"),
    }
    Ok(())
}

async fn server(a: ServerArgs) -> Result<(), Error> {
    let c = &a.common;
    let router = Arc::new(Router::new(c.mode(), c.clients));
    let addr = match c.transport {
        Transport::Udp => udp::serve(a.listen, router.clone())?,
        Transport::Tcp | Transport::Tcp2 => {
            tcp::serve(a.listen, router.clone(), c.tcp_tune()).await?
        }
        Transport::Quic => quic::serve(a.listen, &router, c.profile == Profile::Best, c.threads())?,
        #[cfg(feature = "quiche")]
        Transport::Quiche => quiche::serve(
            a.listen,
            &router,
            c.profile == Profile::Best,
            c.quiche_ack_delay_ms,
        )?,
        #[cfg(not(feature = "quiche"))]
        Transport::Quiche => return Err("built without the quiche feature".into()),
        #[cfg(feature = "gns")]
        Transport::Gns => gns::serve(a.listen, router.clone())?,
        #[cfg(not(feature = "gns"))]
        Transport::Gns => return Err("built without the gns feature".into()),
    };
    // Scripts wait for this line.
    eprintln!("READY {addr}");
    // Without a deadline, a client whose hello never arrives (ge5/tcpt once) leaves the
    // server waiting forever after the client has finished and exited.
    let deadline = Instant::now() + Duration::from_secs(c.warmup + c.duration + CONNECT_GRACE);
    while router.connected() < c.clients {
        if Instant::now() > deadline {
            return Err(format!(
                "only {} of {} clients connected",
                router.connected(),
                c.clients
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    eprintln!(
        "all {} clients connected; warming up {} s",
        c.clients, c.warmup
    );
    tokio::time::sleep(Duration::from_secs(c.warmup)).await;
    router.phase.start_measuring();
    let mut sampler = Sampler::start(c.iface.as_deref());
    let start = Instant::now();
    let start_ms = unix_ms();
    every_second_until(start + Duration::from_secs(c.duration), || {
        sampler.sample_rss();
    })
    .await;
    router.phase.finish();
    let window = start.elapsed().as_secs_f64();
    let window_unix_ms = [start_ms, unix_ms()];
    let resources = sampler.finish();
    let (sent, app_bytes_sent) = router.sent.counts();
    let (received, app_bytes_received) = router.received.counts();
    let report = Report {
        run: c.info("server", None),
        host: Host::current(),
        window_s: window,
        window_unix_ms,
        resources,
        sent,
        received,
        app_bytes_sent,
        app_bytes_received,
        delivery: None,
        reordered: None,
        latency_unreliable: None,
        latency_reliable: None,
    };
    write_report(c.out.as_ref(), &report)?;
    tokio::time::sleep(Duration::from_secs(a.linger)).await;
    Ok(())
}

/// Shared client-side state of a transport (endpoints, polling threads).
enum Connector {
    Udp,
    Tcp {
        dual: bool,
        tune: tcp::Tune,
    },
    Quic(quic::Connector),
    #[cfg(feature = "quiche")]
    Quiche(quiche::Connector),
    #[cfg(feature = "gns")]
    Gns(gns::Connector),
}

impl Connector {
    fn new(c: &Common) -> Result<Self, Error> {
        Ok(match c.transport {
            Transport::Udp => Self::Udp,
            Transport::Tcp => Self::Tcp {
                dual: false,
                tune: c.tcp_tune(),
            },
            Transport::Tcp2 => Self::Tcp {
                dual: true,
                tune: c.tcp_tune(),
            },
            Transport::Quic => Self::Quic(quic::Connector::new(c.profile == Profile::Best)?),
            #[cfg(feature = "quiche")]
            Transport::Quiche => Self::Quiche(quiche::Connector::new(
                c.profile == Profile::Best,
                c.quiche_ack_delay_ms,
            )),
            #[cfg(not(feature = "quiche"))]
            Transport::Quiche => return Err("built without the quiche feature".into()),
            #[cfg(feature = "gns")]
            Transport::Gns => Self::Gns(gns::Connector::new()?),
            #[cfg(not(feature = "gns"))]
            Transport::Gns => return Err("built without the gns feature".into()),
        })
    }

    async fn connect(
        &self,
        server: SocketAddr,
        id: u32,
        rec: Arc<Recorder>,
    ) -> Result<Arc<dyn Outbound>, Error> {
        Ok(match self {
            Self::Udp => udp::connect(server, rec).await?,
            Self::Tcp { dual, tune } => tcp::connect(server, id, *dual, rec, *tune).await?,
            Self::Quic(q) => q.connect(server, id, rec).await?,
            #[cfg(feature = "quiche")]
            Self::Quiche(q) => q.connect(server, id, rec).await?,
            #[cfg(feature = "gns")]
            Self::Gns(g) => g.connect(server, id, rec).await?,
        })
    }
}

async fn client(a: ClientArgs) -> Result<(), Error> {
    let c = &a.common;
    let traffic = Traffic {
        unreliable_hz: a.unreliable_hz,
        reliable_hz: a.reliable_hz,
        payload: a.payload,
    };
    let epoch = Instant::now();
    let phase = Arc::new(Phase::default());
    let connector = Arc::new(Connector::new(c)?);
    let gate = Arc::new(Semaphore::new(a.connect_concurrency.max(1)));
    let mut connecting = JoinSet::new();
    for i in 0..c.clients {
        let id = u32::try_from(i)?;
        let rec = Arc::new(Recorder::new(epoch, phase.clone()));
        let (connector, gate, server) = (connector.clone(), gate.clone(), a.server);
        connecting.spawn(async move {
            let _permit = gate.acquire_owned().await?;
            let out = connector.connect(server, id, rec.clone()).await?;
            Ok::<_, Error>((id, rec, out))
        });
    }
    let started = Instant::now();
    let mut clients = Vec::with_capacity(c.clients);
    while let Some(r) = connecting.join_next().await {
        clients.push(r??);
    }
    clients.sort_by_key(|(id, ..)| *id);
    eprintln!(
        "{} clients connected in {:.2?}; warming up {} s",
        c.clients,
        started.elapsed(),
        c.warmup
    );
    let sent = Arc::new(Sent::default());
    #[allow(clippy::cast_precision_loss)] // client counts stay far below 2^52
    for (id, _, out) in &clients {
        let offset = f64::from(*id) / c.clients.max(1) as f64;
        tokio::spawn(app::drive(
            *id,
            out.clone(),
            traffic,
            epoch,
            phase.clone(),
            sent.clone(),
            offset,
        ));
    }
    tokio::time::sleep(Duration::from_secs(c.warmup)).await;
    // Messages sent in the last `tail` seconds are not counted for delivery: they may still
    // be in flight when the window ends.
    let duration = Duration::from_secs(c.duration);
    let tail = (duration / 2).min(DELIVERY_TAIL);
    let counted = duration.saturating_sub(tail);
    let delivery_from = now_us(epoch);
    let delivery_cut = delivery_from + u64::try_from(counted.as_micros()).unwrap_or(u64::MAX);
    phase.set_delivery_window(delivery_from, delivery_cut);
    phase.start_measuring();
    let mut sampler = Sampler::start(c.iface.as_deref());
    let start = Instant::now();
    let start_ms = unix_ms();
    let end = start + duration;
    every_second_until(end, || sampler.sample_rss()).await;
    phase.finish();
    let window = start.elapsed().as_secs_f64();
    let window_unix_ms = [start_ms, unix_ms()];
    let resources = sampler.finish();
    let mut hist = [histogram(), histogram()];
    let mut received = Counters::default();
    let mut delivered = Counters::default();
    let mut reordered = Counters::default();
    for (_, rec, _) in &clients {
        rec.merge_into(&mut hist);
        received.merge(&rec.received);
        delivered.merge(&rec.delivered);
        reordered.merge(&rec.reordered);
    }
    let delivery = Delivery {
        window_s: counted.as_secs_f64(),
        tail_s: tail.as_secs_f64(),
        sent: sent.for_delivery.counts().0,
        delivered: delivered.counts().0,
    };
    let (sent, app_bytes_sent) = sent.all.counts();
    let (received, app_bytes_received) = received.counts();
    let report = Report {
        run: c.info("client", Some(traffic)),
        host: Host::current(),
        window_s: window,
        window_unix_ms,
        resources,
        sent,
        received,
        app_bytes_sent,
        app_bytes_received,
        delivery: Some(delivery),
        reordered: Some(reordered.counts().0),
        latency_unreliable: Some(Latency::of(&hist[0])),
        latency_reliable: Some(Latency::of(&hist[1])),
    };
    write_report(c.out.as_ref(), &report)
}
