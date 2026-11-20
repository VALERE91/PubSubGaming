//! MMO-like load scenario against a running broker.
//!
//! - One dedicated server (two connections: a control/publisher one, and one receiving player
//!   input through an `input/#` filter).
//! - `players` players random-walking in one world; the server sends their positions at
//!   `position_hz` (datagrams, latest wins), so relevancy subscribes them to nearby topics.
//! - `topics` world topics published by the server at `world_hz` (unreliable).
//! - Each player publishes input at `input_hz` on its own reliable `input/<id>` topic.
//!
//! Every payload starts with a send timestamp (nanoseconds since the scenario's start, one
//! clock: run the loadgen on the broker host), so receivers record end-to-end latency.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use hdrhistogram::Histogram;
use pubsub_client::{
    CertificateDer, Client, ClientConfig, ClientEvent, ClientId, Position, Reliability, Request,
    Role, TopicAlias, TopicFilter, TopicName, Transport, WorldPlacement,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

/// Scenario parameters.
#[derive(Debug, Clone)]
pub struct Scenario {
    /// Broker address (its GNS listen address with [`Transport::Gns`]).
    pub server: SocketAddr,
    /// QUIC or GNS, for every client of the scenario.
    pub transport: Transport,
    /// Broker certificate to pin (DER, e.g. from `--dev-cert-out`); QUIC only.
    pub cert: Option<CertificateDer<'static>>,
    /// Dedicated-server token.
    pub token: Bytes,
    /// Simulated players.
    pub players: usize,
    /// World topics.
    pub topics: usize,
    /// World edge length (square world, z = 0).
    pub world_size: f32,
    /// Topic relevancy radius.
    pub radius: f32,
    /// Player speed, world units per second.
    pub speed: f32,
    /// World topic publish rate.
    pub world_hz: u32,
    /// Player position update rate.
    pub position_hz: u32,
    /// Player input rate.
    pub input_hz: u32,
    /// Payload size in bytes (at least 8, for the timestamp).
    pub payload: usize,
    /// Measured duration, after warmup.
    pub duration: Duration,
    /// Warmup before measuring (relevancy settles, streams open).
    pub warmup: Duration,
    /// UDP sockets shared by the players.
    pub endpoints: usize,
    /// Concurrent handshakes while connecting players.
    pub connect_concurrency: usize,
}

/// Results.
#[derive(Debug)]
pub struct Report {
    /// Time to connect every player.
    pub connect_time: Duration,
    /// Measured duration.
    pub measured: Duration,
    /// World-topic latency at players (unreliable path), microseconds.
    pub world_latency: Histogram<u64>,
    /// Input latency at the dedicated server (reliable path), microseconds.
    pub input_latency: Histogram<u64>,
    /// Topics discovered by players during the measurement.
    pub discovered: u64,
    /// Topics lost by players during the measurement.
    pub lost: u64,
    /// Publish calls refused locally.
    pub publish_errors: u64,
    /// Players disconnected before the end.
    pub disconnects: u64,
    /// Transport stats of the dedicated server's publishing connection at the end.
    pub server_path: String,
    /// The measured window in Unix milliseconds, to cut the broker's resource log.
    pub window_unix_ms: (u64, u64),
    /// This process's resource use over the measured window.
    pub resources: pubsub_resources::Resources,
}

/// Errors that abort the scenario.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Payload with a timestamp, padded to `size`.
#[must_use]
pub fn stamped(start: Instant, size: usize) -> Bytes {
    let mut b = BytesMut::with_capacity(size.max(8));
    b.put_u64_le(nanos(start));
    b.resize(size.max(8), 0);
    b.freeze()
}

/// Latency of a stamped payload, in microseconds.
#[must_use]
pub fn latency_us(start: Instant, payload: &[u8]) -> Option<u64> {
    let sent = u64::from_le_bytes(payload.get(..8)?.try_into().ok()?);
    Some(nanos(start).saturating_sub(sent) / 1000)
}

fn nanos(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Small deterministic xorshift generator (reproducible scenarios, no dependency).
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// Seeded generator (seed 0 is remapped).
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    /// Uniform in `[0, 1)`.
    pub fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        // Top 24 bits map exactly into an f32 mantissa.
        #[allow(clippy::cast_precision_loss)]
        let v = (self.0 >> 40) as f32 / (1u64 << 24) as f32;
        v
    }
}

fn histogram() -> Histogram<u64> {
    // 1 µs .. 60 s, 3 significant digits: fixed bounds, cannot fail.
    Histogram::new_with_bounds(1, 60_000_000, 3).unwrap_or_else(|_| unreachable!())
}

fn config(s: &Scenario, role: Role) -> ClientConfig {
    let mut c = ClientConfig::new(s.server, "localhost", role);
    c.transport = s.transport;
    if let Some(cert) = &s.cert {
        c = c.with_pinned_cert(cert.clone());
    }
    if role == Role::DedicatedServer {
        c.with_token(s.token.clone())
    } else {
        c
    }
}

fn period(hz: u32) -> Duration {
    Duration::from_secs(1) / hz.max(1)
}

struct PlayerStats {
    world: Histogram<u64>,
    discovered: u64,
    lost: u64,
    publish_errors: u64,
    disconnected: bool,
}

/// Runs the scenario to completion.
///
/// # Errors
/// If the dedicated server cannot connect or set up topics, or a player cannot connect.
pub async fn run(s: Scenario) -> Result<Report, Error> {
    let start = Instant::now();
    let control = Arc::new(Client::connect(config(&s, Role::DedicatedServer)).await?);
    let mut input = Client::connect(config(&s, Role::DedicatedServer)).await?;
    input
        .call(Request::Subscribe {
            filter: TopicFilter::new("input/#")?,
        })
        .await?;

    let topics = create_world_topics(&control, &s).await?;

    let connect_start = Instant::now();
    let players = connect_players(&control, &s).await?;
    let connect_time = connect_start.elapsed();

    let measure_from = Instant::now() + s.warmup;
    let end = measure_from + s.duration;
    let window_start = pubsub_resources::unix_ms() + millis(s.warmup);

    let sampler = tokio::spawn(sample_window(measure_from, end));

    // Dedicated server: world publisher and position updates.
    let mut server_tasks = JoinSet::new();
    {
        let (control, topics, payload, every) = (
            control.clone(),
            topics.clone(),
            s.payload,
            period(s.world_hz),
        );
        server_tasks.spawn(async move {
            let mut errors = 0u64;
            let mut tick = tokio::time::interval(every);
            while Instant::now() < end {
                tick.tick().await;
                for &t in &topics {
                    errors += u64::from(control.publish(t, stamped(start, payload)).is_err());
                }
            }
            errors
        });
    }
    let ids: Vec<ClientId> = players.iter().map(|(p, _)| p.id()).collect();
    server_tasks.spawn(move_players(control.clone(), ids, s.clone(), end));

    // Input receiver.
    let input_task = tokio::spawn(async move {
        let mut h = histogram();
        loop {
            let remaining = end.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining, input.next_event()).await {
                Ok(Some(ClientEvent::Message(m))) => {
                    if Instant::now() >= measure_from
                        && let Some(us) = latency_us(start, &m.payload)
                    {
                        let _ = h.record(us.max(1));
                    }
                }
                Ok(Some(ClientEvent::Disconnected { .. }) | None) | Err(_) => return h,
                Ok(Some(_)) => {}
            }
        }
    });

    // Players.
    let mut player_tasks = JoinSet::new();
    for (player, input_topic) in players {
        let (payload, every) = (s.payload, period(s.input_hz));
        player_tasks.spawn(player_loop(
            player,
            input_topic,
            start,
            measure_from,
            end,
            payload,
            every,
        ));
    }

    let mut report = Report {
        connect_time,
        measured: s.duration,
        world_latency: histogram(),
        input_latency: histogram(),
        discovered: 0,
        lost: 0,
        publish_errors: 0,
        disconnects: 0,
        server_path: String::new(),
        window_unix_ms: (window_start, window_start + millis(s.duration)),
        resources: pubsub_resources::Resources::default(),
    };
    while let Some(r) = player_tasks.join_next().await {
        let p = r?;
        report.world_latency.add(&p.world)?;
        report.discovered += p.discovered;
        report.lost += p.lost;
        report.publish_errors += p.publish_errors;
        report.disconnects += u64::from(p.disconnected);
    }
    while let Some(r) = server_tasks.join_next().await {
        report.publish_errors += r?;
    }
    report.input_latency = input_task.await?;
    report.server_path = path_stats(&control);
    report.resources = sampler.await?;
    Ok(report)
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Our own CPU and memory between `from` and `end`.
async fn sample_window(from: Instant, end: Instant) -> pubsub_resources::Resources {
    tokio::time::sleep_until(from.into()).await;
    let mut sampler = pubsub_resources::Sampler::start(None);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    while Instant::now() < end {
        tick.tick().await;
        sampler.sample_rss();
    }
    sampler.finish()
}

async fn create_world_topics(control: &Client, s: &Scenario) -> Result<Vec<TopicAlias>, Error> {
    let mut rng = Rng::new(42);
    let mut topics = Vec::with_capacity(s.topics);
    for i in 0..s.topics {
        let placement = WorldPlacement {
            position: Position {
                world: 0,
                x: rng.unit() * s.world_size,
                y: rng.unit() * s.world_size,
                z: 0.0,
            },
            radius: s.radius,
        };
        let name = TopicName::new(format!("world/t{i}"))?;
        topics.push(
            control
                .create_topic(name, Reliability::Unreliable, Some(placement))
                .await?,
        );
    }

    Ok(topics)
}

/// Connects players over a few shared sockets, a bounded number of handshakes at a time, and
/// gives each its own reliable input topic.
async fn connect_players(
    control: &Arc<Client>,
    s: &Scenario,
) -> Result<Vec<(Client, TopicAlias)>, Error> {
    let endpoints = (0..s.endpoints.max(1))
        .map(|_| pubsub_client::endpoint((std::net::Ipv4Addr::LOCALHOST, 0).into(), 8 << 20))
        .collect::<Result<Vec<_>, _>>()?;
    let gate = Arc::new(Semaphore::new(s.connect_concurrency.max(1)));
    let s_transport = s.transport;
    let mut connecting = JoinSet::new();
    for i in 0..s.players {
        let (endpoint, cfg, gate) = (
            endpoints[i % endpoints.len()].clone(),
            config(s, Role::Player),
            gate.clone(),
        );
        let control = control.clone();
        connecting.spawn(async move {
            let _permit = gate.acquire_owned().await?;
            let mut player = match s_transport {
                Transport::Quic => Client::connect_on(&endpoint, cfg).await?,
                // GNS clients share one polling thread and GNS's own sockets.
                Transport::Gns => Client::connect(cfg).await?,
            };
            let name = TopicName::new(format!("input/{}", player.id().0))?;
            let topic = control
                .create_topic(name, Reliability::Reliable, None)
                .await?;
            control
                .call(Request::SubscribeClient {
                    client: player.id(),
                    topic,
                })
                .await?;
            // The Ok reaches `control` before the player's TopicDiscovered may: wait for it, or
            // the first publishes fail with UnknownTopic.
            while player.topic(topic).is_none() {
                if player.next_event().await.is_none() {
                    break;
                }
            }
            Ok::<_, Error>((player, topic))
        });
    }
    let mut players = Vec::with_capacity(s.players);
    while let Some(r) = connecting.join_next().await {
        players.push(r??);
    }
    Ok(players)
}

/// Random-walks every player and sends their positions at `position_hz`.
async fn move_players(control: Arc<Client>, ids: Vec<ClientId>, s: Scenario, end: Instant) -> u64 {
    let every = period(s.position_hz);
    let (size, step) = (s.world_size, s.speed * every.as_secs_f32());
    let mut rng = Rng::new(7);
    let mut pos: Vec<(f32, f32)> = ids
        .iter()
        .map(|_| (rng.unit() * size, rng.unit() * size))
        .collect();
    let mut tick = tokio::time::interval(every);
    while Instant::now() < end {
        tick.tick().await;
        for (id, p) in ids.iter().zip(&mut pos) {
            p.0 = (p.0 + (rng.unit() - 0.5) * 2.0 * step).clamp(0.0, size);
            p.1 = (p.1 + (rng.unit() - 0.5) * 2.0 * step).clamp(0.0, size);
            let position = Position {
                world: 0,
                x: p.0,
                y: p.1,
                z: 0.0,
            };
            let _ = control.set_client_position(*id, position);
        }
    }
    0
}

fn path_stats(c: &Client) -> String {
    let Some(st) = c.stats() else {
        return "n/a (GNS)".into();
    };
    format!(
        "rtt {:?}  cwnd {} B  lost {} pkts  congestion events {}  datagrams sent {}",
        st.path.rtt,
        st.path.cwnd,
        st.path.lost_packets,
        st.path.congestion_events,
        st.frame_tx.datagram
    )
}

async fn player_loop(
    mut player: Client,
    input_topic: TopicAlias,
    start: Instant,
    measure_from: Instant,
    end: Instant,
    payload: usize,
    every: Duration,
) -> PlayerStats {
    let mut stats = PlayerStats {
        world: histogram(),
        discovered: 0,
        lost: 0,
        publish_errors: 0,
        disconnected: false,
    };
    let mut tick = tokio::time::interval(every);
    let deadline = tokio::time::sleep_until(end.into());
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            () = &mut deadline => return stats,
            _ = tick.tick() => {
                stats.publish_errors +=
                    u64::from(player.publish(input_topic, stamped(start, payload)).is_err());
            }
            e = player.next_event() => {
                let measuring = Instant::now() >= measure_from;
                match e {
                    Some(ClientEvent::Message(m)) if measuring => {
                        if let Some(us) = latency_us(start, &m.payload) {
                            let _ = stats.world.record(us.max(1));
                        }
                    }
                    Some(ClientEvent::TopicDiscovered { .. }) if measuring => stats.discovered += 1,
                    Some(ClientEvent::TopicLost { .. }) if measuring => stats.lost += 1,
                    Some(ClientEvent::Disconnected { .. }) | None => {
                        stats.disconnected = true;
                        return stats;
                    }
                    Some(_) => {}
                }
            }
        }
    }
}

impl Report {
    /// Human-readable summary.
    #[must_use]
    pub fn summary(&self) -> String {
        let secs = self.measured.as_secs_f64().max(f64::EPSILON);
        let line = |name: &str, h: &Histogram<u64>| {
            // Precision loss is irrelevant for a rate in a report.
            #[allow(clippy::cast_precision_loss)]
            let rate = h.len() as f64 / secs;
            format!(
                "{name:<22} {rate:>12.0} msg/s   p50 {:>7} µs   p99 {:>7} µs   p99.9 {:>7} µs   max {:>8} µs",
                h.value_at_quantile(0.5),
                h.value_at_quantile(0.99),
                h.value_at_quantile(0.999),
                h.max()
            )
        };
        format!(
            "connect: {:.2?}   measured: {:.0?}\n{}\n{}\nrelevancy: {} discovered, {} lost   publish errors: {}   disconnects: {}\nserver path: {}",
            self.connect_time,
            self.measured,
            line("world (unreliable)", &self.world_latency),
            line("input (reliable)", &self.input_latency),
            self.discovered,
            self.lost,
            self.publish_errors,
            self.disconnects,
            self.server_path
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_roundtrip_and_padding() {
        let start = Instant::now();
        let p = stamped(start, 64);
        assert_eq!(p.len(), 64);
        assert!(latency_us(start, &p).unwrap() < 1_000_000);
        assert_eq!(stamped(start, 2).len(), 8, "room for the timestamp");
        assert_eq!(latency_us(start, &[1, 2]), None);
    }

    #[test]
    fn rng_is_deterministic_and_in_range() {
        let (mut a, mut b) = (Rng::new(5), Rng::new(5));
        for _ in 0..1000 {
            let v = a.unit();
            assert!((0.0..1.0).contains(&v));
            assert!((v - b.unit()).abs() < f32::EPSILON);
        }
    }
}
