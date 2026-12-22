//! Headless bots: many players in one process, for load and for measurements.
//!
//! Each bot plays through the same topics as the windowed client: it reads the states that
//! relevancy delivers, aims at the nearest visible enemy (line of sight with the shared map),
//! wanders otherwise, and sends one input per tick. At the end it writes a JSON report with
//! the process's CPU and memory and the measured window, to cut the broker's resource log.
//! When the server stamps its states (`arena-server --stamp`), the report also gives their
//! staleness: from the server's publish to the bot's receipt, through the broker, on one
//! host's clock.
//!
//! Usage: `arena-bots [--bots 100] [--duration 60] [--warmup 5] [--out bots.json]
//!   [--label x] [--endpoints 8] [--transport quic|gns] [--broker addr] [--cert cert.der]
//!   [--tick-hz 30] [--fire 0.08] [--state-bytes 0]` (input rate; chance per tick to fire
//!   while engaged; the server's `--state-bytes`, to find the stamp after the extra state)
//!
//! `--snapshot addr` plays against `arena-snapshot-server` instead of the broker (pin its
//! certificate with `--cert snapshot-cert.der`): same bots and report, with the server's
//! snapshots in place of topics. Staleness then needs `arena-snapshot-server --stamp`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

use arena_3d::{
    Input, Obstacle, RANGE, Rng, State, TICK_HZ, TopicKind, Vec2, arena, arg, arg_or,
    client_config, forward, ray, yaw_of,
};
use arena_research::snapshot::{self, Assembler, Event};
use pubsub_client::{Client, ClientEvent, ClientId, Role, TopicAlias, Transport, quinn};
use pubsub_resources::{Resources, Sampler, unix_ms};
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::task::JoinSet;

/// Bots engage enemies this close.
const ENGAGE: f32 = 20.0;
/// Default chance per tick to fire while engaged (`--fire`): bursts, not a held trigger.
const FIRE: f32 = 0.08;

/// Staleness histogram in microseconds: 1 µs to 60 s, 3 significant digits.
fn staleness_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid bounds")
}

/// What one bot saw during the measured window.
#[derive(Debug, Default, Clone, Copy)]
struct Stats {
    states: u64,
    lives: u64,
    shots: u64,
    feed: u64,
    spawns: u64,
    bytes: u64,
    /// UDP bytes received in the window (QUIC only): wire cost, whatever the payload coding.
    udp_rx: u64,
    /// UDP datagrams received in the window (QUIC only).
    udp_rx_packets: u64,
    inputs: u64,
    discovered: u64,
    lost: u64,
    /// Sum over ticks of the number of other players visible, for the mean.
    visible_sum: u64,
    /// Same for NPCs.
    visible_npc_sum: u64,
    /// Stamped states, and the sum of their ages.
    stale_count: u64,
    stale_sum_us: u64,
    ticks: u64,
    disconnected: bool,
}

/// Counters in [`Stats::counts`].
const COUNTS: usize = 14;

impl Stats {
    /// Every counter with its name in the report.
    fn counts(&self) -> [(&'static str, u64); COUNTS] {
        [
            ("states", self.states),
            ("lives", self.lives),
            ("shots", self.shots),
            ("feed", self.feed),
            ("spawns", self.spawns),
            ("payload_bytes", self.bytes),
            ("inputs_sent", self.inputs),
            ("discovered", self.discovered),
            ("lost", self.lost),
            ("visible_players_sum", self.visible_sum),
            ("visible_npcs_sum", self.visible_npc_sum),
            ("ticks", self.ticks),
            ("staleness_count", self.stale_count),
            ("staleness_sum_us", self.stale_sum_us),
        ]
    }

    fn stale(&mut self, age_us: u64, states: u64) {
        self.stale_count += states;
        self.stale_sum_us += age_us * states;
    }

    fn add(&mut self, o: &Self) {
        self.states += o.states;
        self.lives += o.lives;
        self.shots += o.shots;
        self.feed += o.feed;
        self.spawns += o.spawns;
        self.bytes += o.bytes;
        self.udp_rx += o.udp_rx;
        self.udp_rx_packets += o.udp_rx_packets;
        self.inputs += o.inputs;
        self.discovered += o.discovered;
        self.lost += o.lost;
        self.visible_sum += o.visible_sum;
        self.visible_npc_sum += o.visible_npc_sum;
        self.ticks += o.ticks;
        self.stale_count += o.stale_count;
        self.stale_sum_us += o.stale_sum_us;
        self.disconnected |= o.disconnected;
    }
}

/// What a bot hands back at the end.
struct Outcome {
    id: u32,
    stats: Stats,
    stale: Histogram<u64>,
    seconds: Seconds,
}

/// Counter increments in each second of the measured window.
struct Seconds {
    from: Instant,
    last: Stats,
    deltas: Vec<[u64; COUNTS]>,
}

impl Seconds {
    fn new(from: Instant) -> Self {
        Self {
            from,
            last: Stats::default(),
            deltas: Vec::new(),
        }
    }

    /// Closes every second that has ended; call it at least once per second.
    fn update(&mut self, now: Instant, s: &Stats) {
        while now.saturating_duration_since(self.from).as_secs() > self.deltas.len() as u64 {
            let (new, old) = (s.counts(), self.last.counts());
            self.deltas
                .push(std::array::from_fn(|i| new[i].1 - old[i].1));
            self.last = *s;
        }
    }
}

#[tokio::main]
async fn main() {
    let bots: usize = arg_or("--bots", 100);
    let duration = Duration::from_secs(arg_or("--duration", 60));
    let warmup = Duration::from_secs(arg_or("--warmup", 5));
    let endpoints: usize = arg_or("--endpoints", 8);
    let snapshot_server: Option<SocketAddr> =
        arg("--snapshot").map(|a| a.parse().expect("--snapshot addr"));
    let quic: Vec<_> = (0..endpoints.max(1))
        .map(|_| pubsub_client::endpoint(([0, 0, 0, 0], 0).into(), 8 << 20))
        .collect::<Result<_, _>>()
        .expect("binding client sockets");
    let map: Arc<[Obstacle]> = arena().into();
    let gate = Arc::new(Semaphore::new(64));
    let t0 = Instant::now();
    let mut connecting = JoinSet::new();
    let mut snapshot_conns = Vec::new();
    if let Some(server) = snapshot_server {
        let path = arg("--cert").unwrap_or_else(|| "snapshot-cert.der".into());
        let cert = std::fs::read(&path).unwrap_or_else(|e| panic!("reading {path}: {e}"));
        let config = snapshot::client_config(pubsub_client::CertificateDer::from(cert));
        let mut tasks = JoinSet::new();
        for i in 0..bots {
            let (cfg, endpoint, gate) =
                (config.clone(), quic[i % quic.len()].clone(), gate.clone());
            tasks.spawn(async move {
                let _permit = gate.acquire_owned().await;
                endpoint
                    .connect_with(cfg, server, "localhost")?
                    .await
                    .map_err(Into::into)
            });
        }
        while let Some(r) = tasks.join_next().await {
            let r: Result<quinn::Connection, Box<dyn std::error::Error + Send + Sync>> =
                r.expect("connect task");
            snapshot_conns.push(r.expect("connecting a bot"));
        }
    }
    let config = client_config(Role::Player);
    for i in (0..bots).filter(|_| snapshot_server.is_none()) {
        let (cfg, endpoint, gate) = (config.clone(), quic[i % quic.len()].clone(), gate.clone());
        connecting.spawn(async move {
            let _permit = gate.acquire_owned().await;
            match cfg.transport {
                Transport::Quic => Client::connect_on(&endpoint, cfg).await,
                Transport::Gns => Client::connect(cfg).await,
            }
        });
    }
    let mut clients = Vec::new();
    while let Some(r) = connecting.join_next().await {
        clients.push(r.expect("connect task").expect("connecting a bot"));
    }
    eprintln!("{bots} bots connected in {:?}", t0.elapsed());
    let measure_from = Instant::now() + warmup;
    let end = measure_from + duration;
    let mut running = JoinSet::new();
    for c in clients {
        running.spawn(play(c, map.clone(), measure_from, end));
    }
    for c in snapshot_conns {
        running.spawn(play_snapshot(c, map.clone(), measure_from, end));
    }
    // Resource window = the measured window.
    tokio::time::sleep_until(measure_from.into()).await;
    let window_start = unix_ms();
    let mut sampler = Sampler::start(arg("--iface").as_deref());
    while Instant::now() < end {
        tokio::time::sleep(Duration::from_secs(1).min(end - Instant::now())).await;
        sampler.sample_rss();
    }
    let resources = sampler.finish();
    let window_end = unix_ms();
    let mut total = Stats::default();
    let mut stale = staleness_histogram();
    let mut disconnects = 0;
    let mut outcomes = Vec::new();
    while let Some(r) = running.join_next().await {
        let o = r.expect("bot task");
        disconnects += u64::from(o.stats.disconnected);
        total.add(&o.stats);
        stale.add(&o.stale).expect("same bounds");
        outcomes.push(o);
    }
    outcomes.sort_unstable_by_key(|o| o.id);
    report(
        bots,
        duration,
        (window_start, window_end),
        &total,
        disconnects,
        &resources,
        &stale,
        &outcomes,
    );
}

/// Every counter of every bot, with the quantiles of its own states' ages.
#[allow(clippy::cast_precision_loss)]
fn per_bot(outcomes: &[Outcome]) -> Vec<serde_json::Value> {
    outcomes
        .iter()
        .map(|o| {
            let mut v = serde_json::json!({
                "id": o.id, "disconnected": o.stats.disconnected,
                "udp_rx_bytes": o.stats.udp_rx, "udp_rx_packets": o.stats.udp_rx_packets,
            });
            for (name, n) in o.stats.counts() {
                v[name] = n.into();
            }
            if !o.stale.is_empty() {
                let q = |x: f64| o.stale.value_at_quantile(x) as f64 / 1000.0;
                v["staleness_ms"] = serde_json::json!({
                    "p50": q(0.5), "p99": q(0.99), "max": o.stale.max() as f64 / 1000.0,
                });
            }
            v
        })
        .collect()
}

/// Sums over the bots for each second of the window: one array per counter.
fn per_second(outcomes: &[Outcome]) -> serde_json::Value {
    let seconds = outcomes.iter().map(|o| o.seconds.deltas.len()).max();
    let mut sums = vec![[0u64; COUNTS]; seconds.unwrap_or(0)];
    for o in outcomes {
        for (sum, d) in sums.iter_mut().zip(&o.seconds.deltas) {
            for (a, b) in sum.iter_mut().zip(d) {
                *a += b;
            }
        }
    }
    let mut v = serde_json::json!({});
    for (i, (name, _)) in Stats::default().counts().iter().enumerate() {
        v[*name] = sums.iter().map(|s| s[i]).collect::<Vec<_>>().into();
    }
    v
}

#[allow(clippy::cast_precision_loss)] // counts and microseconds stay far below 2^52
#[allow(clippy::too_many_arguments)] // called once
fn report(
    bots: usize,
    duration: Duration,
    window: (u64, u64),
    t: &Stats,
    disconnects: u64,
    resources: &Resources,
    stale: &Histogram<u64>,
    outcomes: &[Outcome],
) {
    let per_bot_s = |v: u64| v as f64 / bots.max(1) as f64 / duration.as_secs_f64().max(1e-9);
    let visible = t.visible_sum as f64 / t.ticks.max(1) as f64;
    let visible_npcs = t.visible_npc_sum as f64 / t.ticks.max(1) as f64;
    let v = serde_json::json!({
        "scenario": {
            "bots": bots, "duration_s": duration.as_secs(),
            "transport": arg("--transport").unwrap_or_else(|| "quic".into()),
            "replication": if arg("--snapshot").is_some() { "snapshot" } else { "pubsub" },
            "label": arg("--label").unwrap_or_default(),
            "tick_hz": arg_or("--tick-hz", TICK_HZ), "arena": arena_3d::ARENA,
            "fire": arg_or("--fire", FIRE),
        },
        "window_unix_ms": [window.0, window.1],
        "per_bot_per_s": {
            "states": per_bot_s(t.states), "lives": per_bot_s(t.lives),
            "shots": per_bot_s(t.shots), "feed": per_bot_s(t.feed),
            "spawns": per_bot_s(t.spawns), "payload_bytes": per_bot_s(t.bytes),
            "udp_rx_bytes": per_bot_s(t.udp_rx),
            "udp_rx_packets": per_bot_s(t.udp_rx_packets),
            "inputs_sent": per_bot_s(t.inputs),
            "discovered": per_bot_s(t.discovered), "lost": per_bot_s(t.lost),
        },
        "mean_visible_players": visible,
        "mean_visible_npcs": visible_npcs,
        // Server publish to bot receipt, ms (empty unless the server ran with --stamp).
        "state_staleness_ms": (!stale.is_empty()).then(|| {
            let q = |x: f64| stale.value_at_quantile(x) as f64 / 1000.0;
            serde_json::json!({
                "count": stale.len(), "mean": stale.mean() / 1000.0,
                "p50": q(0.5), "p90": q(0.9), "p99": q(0.99), "p999": q(0.999),
                "max": stale.max() as f64 / 1000.0,
            })
        }),
        // [age µs, states] pairs, 3 significant digits: merge and take any quantile.
        "state_staleness_hist_us": stale
            .iter_recorded()
            .map(|v| [v.value_iterated_to(), v.count_at_value()])
            .collect::<Vec<_>>(),
        "disconnects": disconnects,
        "bots_resources": resources,
        "per_bot": per_bot(outcomes),
        "per_second": per_second(outcomes),
    });
    let json = serde_json::to_string_pretty(&v).unwrap_or_default();
    match arg("--out") {
        Some(path) => std::fs::write(&path, json).unwrap_or_else(|e| panic!("{path}: {e}")),
        None => println!("{json}"),
    }
}

struct Bot {
    me: ClientId,
    rng: Rng,
    topics: HashMap<TopicAlias, TopicKind>,
    input: Option<TopicAlias>,
    states: HashMap<ClientId, State>,
    seq: u32,
    wander: Vec2,
    wander_until: Instant,
    /// Chance per tick to fire while engaged.
    fire: f32,
    /// Bytes of extra state after each state (`--state-bytes`, as given to the server).
    extra: usize,
}

impl Bot {
    fn count_visible(&self, s: &mut Stats) {
        let npcs = self
            .states
            .keys()
            .filter(|&&id| arena_3d::is_npc(id))
            .count();
        s.visible_sum += self.states.len().saturating_sub(1 + npcs) as u64;
        s.visible_npc_sum += npcs as u64;
    }

    fn decide(&mut self, map: &[Obstacle], now: Instant) -> Input {
        self.seq += 1;
        let Some(me) = self.states.get(&self.me).copied() else {
            return Input {
                seq: self.seq,
                ..Input::default()
            };
        };
        if now >= self.wander_until {
            self.wander = Vec2::new(self.rng.range(-1.0, 1.0), self.rng.range(0.2, 1.0));
            self.wander_until = now + Duration::from_secs_f32(self.rng.range(1.0, 3.0));
        }
        let target = self
            .states
            .iter()
            .filter(|(id, s)| **id != self.me && !s.dead)
            .map(|(_, s)| (s.pos, s.pos.distance(me.pos)))
            .filter(|&(p, d)| {
                d < ENGAGE && d > 0.1 && ray(map, me.pos, (p - me.pos) / d, RANGE) >= d
            })
            .min_by(|a, b| a.1.total_cmp(&b.1));
        let (yaw, fire, mv) = if let Some((p, _)) = target {
            // Imperfect aim, so fights last a few seconds.
            let yaw = yaw_of(p - me.pos) + self.rng.range(-0.15, 0.15);
            // Bursts, not a held trigger: a fight lasts seconds, not one volley.
            let fire = self.rng.next_f32() < self.fire;
            (yaw, fire, Vec2::new(self.wander.x, 0.0))
        } else {
            // Turn away from walls ahead.
            let blocked = ray(map, me.pos, forward(me.yaw), 3.0) < 3.0
                || me.pos.abs().max_element() > arena_3d::ARENA / 2.0 - 3.0;
            let yaw = if blocked {
                yaw_of(-me.pos) + self.rng.range(-1.0, 1.0)
            } else {
                me.yaw + self.wander.x * 0.05
            };
            (yaw, false, Vec2::new(0.0, self.wander.y))
        };
        Input {
            seq: self.seq,
            mv,
            yaw,
            fire,
        }
    }
}

async fn play(mut c: Client, map: Arc<[Obstacle]>, measure_from: Instant, end: Instant) -> Outcome {
    let me = c.id();
    let mut bot = new_bot(me);
    let mut stats = Stats::default();
    let mut stale = staleness_histogram();
    let mut seconds = Seconds::new(measure_from);
    let mut tick =
        tokio::time::interval(Duration::from_secs_f64(1.0 / arg_or("--tick-hz", TICK_HZ)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let deadline = tokio::time::sleep_until(end.into());
    tokio::pin!(deadline);
    let udp_rx = |c: &Client| {
        c.stats()
            .map_or((0, 0), |s| (s.udp_rx.bytes, s.udp_rx.datagrams))
    };
    let mut rx0 = None;
    loop {
        let measuring = Instant::now() >= measure_from;
        if measuring && rx0.is_none() {
            rx0 = Some(udp_rx(&c));
        }
        tokio::select! {
            () = &mut deadline => break,
            _ = tick.tick() => {
                seconds.update(Instant::now(), &stats);
                let input = bot.decide(&map, Instant::now());
                if let Some(t) = bot.input
                    && c.publish(t, input.encode()).is_ok()
                    && measuring
                {
                    stats.inputs += 1;
                }
                if measuring {
                    stats.ticks += 1;
                    bot.count_visible(&mut stats);
                }
            }
            e = c.next_event() => {
                let Some(e) = e else { break };
                if !arena_3d::unpack(e).all(|e| {
                    on_event(&mut bot, e, measuring.then_some((&mut stats, &mut stale)))
                })
                {
                    stats.disconnected = true;
                    break;
                }
            }
        }
    }
    if let Some((b, d)) = rx0 {
        let (b1, d1) = udp_rx(&c);
        (stats.udp_rx, stats.udp_rx_packets) = (b1 - b, d1 - d);
    }
    c.close();
    seconds.update(end, &stats);
    Outcome {
        id: me.0,
        stats,
        stale,
        seconds,
    }
}

/// Updates the bot's view, and while measuring its stats and the staleness of stamped
/// states; returns false when disconnected.
fn on_event(
    bot: &mut Bot,
    e: ClientEvent,
    measuring: Option<(&mut Stats, &mut Histogram<u64>)>,
) -> bool {
    let mut scratch = Stats::default();
    let (s, stale) = match measuring {
        Some((s, h)) => (s, Some(h)),
        None => (&mut scratch, None),
    };
    match e {
        ClientEvent::TopicDiscovered { topic, name, .. } => {
            s.discovered += 1;
            if let Some(k) = TopicKind::parse(name.as_str()) {
                if k == TopicKind::Input(bot.me) {
                    bot.input = Some(topic);
                }
                bot.topics.insert(topic, k);
            }
        }
        ClientEvent::TopicLost { topic } => {
            s.lost += 1;
            if let Some(TopicKind::State(id)) = bot.topics.remove(&topic) {
                bot.states.remove(&id);
            }
        }
        ClientEvent::Message(m) => {
            s.bytes += m.payload.len() as u64;
            match bot.topics.get(&m.topic) {
                Some(TopicKind::State(id)) => {
                    s.states += 1;
                    if let (Some(h), Some(sent)) =
                        (stale, arena_3d::stamp_of(&m.payload, bot.extra))
                    {
                        let age = arena_3d::unix_us().saturating_sub(sent).max(1);
                        let _ = h.record(age);
                        s.stale(age, 1);
                    }
                    if let Some(st) = State::decode(&m.payload) {
                        bot.states.insert(*id, st);
                    }
                }
                Some(TopicKind::Life(_)) => s.lives += 1,
                Some(TopicKind::Shot(_)) => s.shots += 1,
                Some(TopicKind::Feed) => s.feed += 1,
                Some(TopicKind::Root(_) | TopicKind::Spawn(_)) => s.spawns += 1,
                _ => {}
            }
        }
        ClientEvent::Disconnected { reason, .. } => {
            eprintln!("bot {} disconnected: {reason}", bot.me.0);
            return false;
        }
        _ => {}
    }
    true
}

fn new_bot(me: ClientId) -> Bot {
    Bot {
        me,
        rng: Rng::new(u64::from(me.0).wrapping_mul(0x9e37_79b9_7f4a_7c15)),
        topics: HashMap::new(),
        input: None,
        states: HashMap::new(),
        seq: 0,
        wander: Vec2::ZERO,
        wander_until: Instant::now(),
        fire: arg_or("--fire", FIRE),
        extra: arg_or("--state-bytes", 0),
    }
}

/// Reads one frame of the reliable stream: the event and its size on the stream.
async fn read_frame(recv: &mut quinn::RecvStream) -> Option<(Event, u64)> {
    let mut len = [0u8; 2];
    recv.read_exact(&mut len).await.ok()?;
    let mut body = vec![0; usize::from(u16::from_le_bytes(len))];
    recv.read_exact(&mut body).await.ok()?;
    Some((Event::parse(&body)?, body.len() as u64 + 2))
}

async fn read_events(mut recv: quinn::RecvStream, tx: UnboundedSender<(Event, u64)>) {
    while let Some(e) = read_frame(&mut recv).await {
        if tx.send(e).is_err() {
            break;
        }
    }
}

/// [`play`] against `arena-snapshot-server`: inputs carry the snapshot ack, states come from
/// complete snapshots, shots and kills from the reliable stream.
#[allow(clippy::too_many_lines)] // one event loop
async fn play_snapshot(
    conn: quinn::Connection,
    map: Arc<[Obstacle]>,
    measure_from: Instant,
    end: Instant,
) -> Outcome {
    let mut stats = Stats::default();
    let mut stale = staleness_histogram();
    let mut seconds = Seconds::new(measure_from);
    let welcome = match conn.accept_uni().await {
        Ok(mut recv) => read_frame(&mut recv).await.map(|w| (w, recv)),
        Err(_) => None,
    };
    let Some(((Event::Welcome(me), _), recv)) = welcome else {
        stats.disconnected = true;
        return Outcome {
            id: 0,
            stats,
            stale,
            seconds,
        };
    };
    let (tx, mut events) = unbounded_channel();
    tokio::spawn(read_events(recv, tx));
    let mut bot = new_bot(me);
    let mut snapshots = Assembler::default();
    // Health last seen per player: a change counts as one Life message, as on the broker.
    let mut lives: HashMap<u32, arena_3d::Life> = HashMap::new();
    let mut tick =
        tokio::time::interval(Duration::from_secs_f64(1.0 / arg_or("--tick-hz", TICK_HZ)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let deadline = tokio::time::sleep_until(end.into());
    tokio::pin!(deadline);
    let mut rx0 = None;
    loop {
        let measuring = Instant::now() >= measure_from;
        if measuring && rx0.is_none() {
            rx0 = Some(conn.stats().udp_rx);
        }
        seconds.update(Instant::now(), &stats);
        let mut scratch = Stats::default();
        let s = if measuring { &mut stats } else { &mut scratch };
        tokio::select! {
            () = &mut deadline => break,
            _ = tick.tick() => {
                let input = bot.decide(&map, Instant::now());
                let d = snapshot::input_datagram(&input, snapshots.ack());
                if conn.send_datagram(d.into()).is_ok() {
                    s.inputs += 1;
                }
                s.ticks += 1;
                bot.count_visible(s);
            }
            d = conn.read_datagram() => {
                let Ok(d) = d else {
                    stats.disconnected = true;
                    break;
                };
                s.bytes += d.len() as u64;
                let Some(h) = snapshots.on_datagram(&d) else { continue };
                let view = snapshots.view().expect("just completed");
                let old = std::mem::take(&mut bot.states);
                for &(id, e) in view {
                    let id = ClientId(id);
                    let ack = if id == me { h.ack } else { 0 };
                    bot.states.insert(id, e.state(h.tick, ack));
                }
                s.states += view.len() as u64;
                let new = bot.states.keys().filter(|k| !old.contains_key(k)).count() as u64;
                s.discovered += new;
                s.spawns += new;
                for &(id, e) in view {
                    if let Some(l) = e.life
                        && lives.insert(id, l) != Some(l)
                    {
                        s.lives += 1;
                    }
                }
                s.lost += old.keys().filter(|k| !bot.states.contains_key(k)).count() as u64;
                if measuring && h.stamp != 0 {
                    let age = arena_3d::unix_us().saturating_sub(h.stamp).max(1);
                    let _ = stale.record_n(age, view.len() as u64);
                    s.stale(age, view.len() as u64);
                }
            }
            e = events.recv() => {
                let Some((e, size)) = e else {
                    stats.disconnected = true;
                    break;
                };
                s.bytes += size;
                match e {
                    Event::Shot(..) => s.shots += 1,
                    Event::Kill(_) => s.feed += 1,
                    Event::Welcome(_) => {}
                }
            }
        }
    }
    if let Some(r) = rx0 {
        let now = conn.stats().udp_rx;
        (stats.udp_rx, stats.udp_rx_packets) = (now.bytes - r.bytes, now.datagrams - r.datagrams);
    }
    conn.close(0u8.into(), b"done");
    seconds.update(end, &stats);
    Outcome {
        id: me.0,
        stats,
        stale,
        seconds,
    }
}
