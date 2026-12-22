//! Arena server with snapshot replication: the classic dedicated server, as the baseline the
//! broker is compared with. Same game as `arena-server` (rules, tick, radii); players connect
//! to it directly over QUIC, and replication runs inside it: every tick it finds each
//! client's relevant players (the broker's relevancy engine and defaults: 10 Hz evaluation,
//! hysteresis 1.1), encodes them as a delta against the last view that client acknowledged,
//! and sends datagrams ([`arena_3d::snapshot`]). Shots and kills go on a reliable stream.
//!
//! `--npcs M` and `--state-bytes B` add server-driven NPCs and extra per-entity state, as in
//! `arena-server` (same AI and changes, from `arena_3d`); NPCs are entities of the
//! snapshots, the extra state a per-chunk delta field.
//!
//! `--props N` and `--sim-rays R` add an engine's costs, also as in `arena-server`: change
//! detection over N properties, and simulation work. `--compare per-client` (default) keeps a
//! shadow copy per client and visible entity and compares for each, as engines classically
//! do; `--compare shared` compares once per entity, then each client reads its dirty mask.
//!
//! `--batch-send`: the broker's `batch_send`, up to 64 packets per system call (Linux).
//!
//! Every `--report-s` seconds (default 10) it prints one JSON line: players, NPCs, mean
//! simulation and replication time per tick, snapshot bytes per second, datagrams sent and
//! refused.
//!
//! Usage: `arena-snapshot-server [--listen 0.0.0.0:4440] [--cert-out cert.der]
//! [--no-delta] [--batch-send] [--stamp] [--view m] [--tick-hz hz] [--io-threads 2] [--npcs M]
//! [--state-bytes B] [--props N] [--compare per-client|shared] [--sim-rays R]
//! [--report-s 10]`

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use arena_3d::{
    Brain, COOLDOWN, DAMAGE, Extra, Input, Kill, Life, Obstacle, Props, RANGE, RESPAWN, Rng,
    Shadow, Spawn, TICK_HZ, Vec2, arena, arg, arg_or, flag, forward, is_npc, look_around, npc_id,
    placement_r, position, ray, ray_hits, spawn_of, spawn_point, step_dt,
};
use arena_research::snapshot::{self, Ent, Event, Header, View};
use pubsub_client::quinn;
use pubsub_client::{ClientId, TopicAlias};
use pubsub_relevancy::{ChangeKind, Relevancy};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

/// Inputs queued beyond this are dropped (oldest first), as in `arena-server`.
const MAX_QUEUED: usize = 4;
/// Relevancy evaluations per second: the broker's default.
const RELEVANCY_HZ: f64 = 10.0;

/// From the connection tasks to the game loop.
enum Net {
    Join(ClientId, quinn::Connection, UnboundedSender<Vec<u8>>),
    Input(ClientId, Input, u32),
    Leave(ClientId),
}

/// The relevancy topics of a player: its root (view radius) and its health (level of detail).
fn root(c: ClientId) -> TopicAlias {
    TopicAlias(c.0 * 2)
}

fn life_topic(c: ClientId) -> TopicAlias {
    TopicAlias(c.0 * 2 + 1)
}

/// A client's connection and its reliable stream frames.
type Link = (quinn::Connection, UnboundedSender<Vec<u8>>);

struct Player {
    /// None for NPCs.
    link: Option<Link>,
    pos: Vec2,
    yaw: f32,
    inputs: VecDeque<Input>,
    last: Input,
    moving: bool,
    life: Life,
    cooldown: f32,
    dead_for: Option<f32>,
    /// Newest snapshot tick the client completed.
    acked: u32,
    /// Views sent, newest last: the delta baselines.
    sent: VecDeque<(u32, View)>,
    /// Relevancy topics this client is subscribed to.
    relevant: HashSet<TopicAlias>,
    /// NPCs: the AI that makes their inputs.
    brain: Option<Brain>,
    extra: Extra,
    /// `--compare per-client`: the properties this client last saw, per visible entity.
    shadows: HashMap<ClientId, Shadow>,
}

/// Counters over the current report period.
#[derive(Default)]
struct Period {
    ticks: u32,
    sim: Duration,
    replication: Duration,
    /// Part of `replication`: change detection.
    compare: Duration,
    /// Client-entity pairs replicated.
    pairs: u64,
    dirty: u64,
    bytes: u64,
    datagrams: u64,
    refused: u64,
}

struct Server {
    map: Vec<Obstacle>,
    rng: Rng,
    tick: u32,
    players: HashMap<ClientId, Player>,
    spawns: HashMap<u32, Spawn>,
    relevancy: Relevancy,
    changes: Vec<pubsub_relevancy::Change>,
    view: f32,
    life_radius: f32,
    dt: f32,
    relevancy_every: u32,
    stamp: bool,
    delta: bool,
    state_bytes: usize,
    /// `--props` and `--sim-rays`.
    props_n: usize,
    sim_rays: u16,
    props: HashMap<ClientId, Props>,
    /// `--compare shared`: one shadow per entity.
    shared: Option<HashMap<ClientId, Shadow>>,
    period: Period,
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(arg_or("--io-threads", 2))
        .enable_all()
        .build()
        .expect("tokio runtime");
    let _rt = rt.enter();
    let listen: SocketAddr = arg_or("--listen", SocketAddr::from(([0, 0, 0, 0], 4440)));
    let (config, cert) = snapshot::server_config();
    let path = arg("--cert-out").unwrap_or_else(|| "snapshot-cert.der".into());
    std::fs::write(&path, &cert).unwrap_or_else(|e| panic!("{path}: {e}"));
    let endpoint =
        pubsub_net::endpoint(listen, 8 << 20, Some(config), flag("--batch-send")).expect("binding");
    let (tx, mut rx) = unbounded_channel();
    rt.spawn(accept(endpoint, tx));

    let view: f32 = arg_or("--view", arena_3d::RADIUS);
    let tick_hz: f64 = arg_or("--tick-hz", TICK_HZ);
    let mut s = Server {
        map: arena(),
        rng: Rng::new(0x5eed),
        tick: 0,
        players: HashMap::new(),
        spawns: HashMap::new(),
        relevancy: Relevancy::new(pubsub_relevancy::Config::default()).expect("valid config"),
        changes: Vec::new(),
        view,
        life_radius: view * arena_3d::LIFE_RADIUS / arena_3d::RADIUS,
        #[allow(clippy::cast_possible_truncation)]
        dt: (1.0 / tick_hz) as f32,
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        relevancy_every: (tick_hz / RELEVANCY_HZ).round().max(1.0) as u32,
        stamp: flag("--stamp"),
        delta: !flag("--no-delta"),
        state_bytes: arg_or("--state-bytes", 0),
        props_n: arg_or("--props", 0),
        sim_rays: arg_or("--sim-rays", 0),
        props: HashMap::new(),
        shared: match arg("--compare").as_deref() {
            None | Some("per-client") => None,
            Some("shared") => Some(HashMap::new()),
            Some(c) => panic!("unknown --compare {c} (per-client or shared)"),
        },
        period: Period::default(),
    };
    for i in 0..arg_or("--npcs", 0) {
        s.join(npc_id(0, i), None);
    }
    println!(
        "arena snapshot server on {listen}, cert {path}, view {view} m, {tick_hz} Hz, {}",
        if s.delta { "delta" } else { "full snapshots" }
    );
    let period = Duration::from_secs_f64(1.0 / tick_hz);
    let mut deadline = Instant::now();
    let mut report = Instant::now();
    let every = Duration::from_secs_f64(arg_or("--report-s", 10.0));
    loop {
        s.drain(&mut rx);
        let t0 = Instant::now();
        s.simulate();
        let t1 = Instant::now();
        s.replicate();
        s.period.sim += t1 - t0;
        s.period.replication += t1.elapsed();
        s.period.ticks += 1;
        if report.elapsed() >= every {
            s.report(report.elapsed());
            report = Instant::now();
        }
        deadline += period;
        match deadline.checked_duration_since(Instant::now()) {
            Some(d) => std::thread::sleep(d),
            None => deadline = Instant::now(),
        }
    }
}

/// Accepts players: assigns an id, opens the reliable stream (Welcome first), then forwards
/// input datagrams to the game loop until the connection ends.
async fn accept(endpoint: quinn::Endpoint, tx: UnboundedSender<Net>) {
    let next = Arc::new(AtomicU32::new(1));
    while let Some(incoming) = endpoint.accept().await {
        let (tx, next) = (tx.clone(), next.clone());
        tokio::spawn(async move {
            let Ok(conn) = incoming.await else { return };
            let Ok(mut stream) = conn.open_uni().await else {
                return;
            };
            let id = ClientId(next.fetch_add(1, Ordering::Relaxed));
            let (events, mut frames) = unbounded_channel::<Vec<u8>>();
            let _ = events.send(Event::Welcome(id).frame());
            tokio::spawn(async move {
                while let Some(f) = frames.recv().await {
                    if stream.write_all(&f).await.is_err() {
                        break;
                    }
                }
            });
            if tx.send(Net::Join(id, conn.clone(), events)).is_err() {
                return;
            }
            while let Ok(d) = conn.read_datagram().await {
                if let Some((input, ack)) = snapshot::read_input(&d) {
                    let _ = tx.send(Net::Input(id, input, ack));
                }
            }
            let _ = tx.send(Net::Leave(id));
        });
    }
}

impl Server {
    fn drain(&mut self, rx: &mut UnboundedReceiver<Net>) {
        while let Ok(n) = rx.try_recv() {
            match n {
                Net::Join(id, conn, events) => self.join(id, Some((conn, events))),
                Net::Input(id, i, ack) => {
                    if let Some(p) = self.players.get_mut(&id) {
                        p.acked = p.acked.max(ack);
                        if i.seq > p.inputs.back().unwrap_or(&p.last).seq {
                            p.inputs.push_back(i);
                            while p.inputs.len() > MAX_QUEUED {
                                p.inputs.pop_front();
                            }
                        }
                    }
                }
                Net::Leave(id) => self.leave(id),
            }
        }
    }

    fn join(&mut self, id: ClientId, link: Option<Link>) {
        let pos = spawn_point(&self.map, &mut self.rng);
        self.spawns.insert(id.0, spawn_of(id));
        self.props.insert(id, Props::new(self.props_n, id));
        self.players.insert(
            id,
            Player {
                link,
                pos,
                yaw: self.rng.range(0.0, std::f32::consts::TAU),
                inputs: VecDeque::new(),
                last: Input::default(),
                moving: false,
                life: Life {
                    hp: 100,
                    ..Life::default()
                },
                cooldown: 0.0,
                dead_for: None,
                acked: 0,
                sent: VecDeque::new(),
                relevant: HashSet::new(),
                brain: is_npc(id).then(|| Brain::new(id)),
                extra: Extra::new(self.state_bytes, id),
                shadows: HashMap::new(),
            },
        );
        self.place(id, pos);
    }

    /// Moves a player's relevancy topics and position (evaluated on the next relevancy tick).
    fn place(&mut self, id: ClientId, pos: Vec2) {
        let r = &mut self.relevancy;
        r.upsert_topic(root(id), placement_r(pos, self.view));
        r.upsert_topic(life_topic(id), placement_r(pos, self.life_radius));
        if !is_npc(id) {
            r.set_position(id, position(pos));
        }
    }

    fn leave(&mut self, id: ClientId) {
        if self.players.remove(&id).is_none() {
            return;
        }
        self.spawns.remove(&id.0);
        self.props.remove(&id);
        if let Some(shared) = &mut self.shared {
            shared.remove(&id);
        }
        // Removing topics emits nothing: drop them from every subscriber here.
        for t in [root(id), life_topic(id)] {
            self.relevancy.remove_topic(t);
            for p in self.players.values_mut() {
                p.relevant.remove(&t);
            }
        }
        self.relevancy.remove_client(id);
    }

    // Keep the game rules below in step with arena-server.rs: only replication may differ.
    fn simulate(&mut self) {
        self.tick += 1;
        let dt = self.dt;
        let mut shots = Vec::new();
        // What NPCs aim at: living players (not other NPCs).
        let targets: Vec<Vec2> = (self.players.values())
            .filter(|p| p.brain.is_none() && p.dead_for.is_none())
            .map(|p| p.pos)
            .collect();
        for (&id, p) in &mut self.players {
            if let Some(b) = &mut p.brain {
                p.last = b.think(&self.map, p.pos, p.yaw, &targets);
            } else if let Some(i) = p.inputs.pop_front() {
                p.last = i;
            }
            p.cooldown = (p.cooldown - dt).max(0.0);
            if let Some(t) = &mut p.dead_for {
                *t -= dt;
                p.moving = false;
                continue;
            }
            p.yaw = p.last.yaw;
            let to = step_dt(&self.map, p.pos, p.last.mv, p.yaw, dt);
            p.moving = to.distance_squared(p.pos) > 1e-6;
            p.pos = to;
            if p.last.fire && p.cooldown == 0.0 {
                p.cooldown = COOLDOWN;
                shots.push((id, p.pos, forward(p.yaw)));
            }
        }
        for (&id, p) in &mut self.players {
            p.extra.step(id, self.tick, p.moving);
            std::hint::black_box(look_around(&self.map, p.pos, self.sim_rays));
        }
        for (&id, props) in &mut self.props {
            props.step(id, self.tick);
        }
        for (shooter, from, dir) in shots {
            self.shoot(shooter, from, dir);
        }
        for p in self.players.values_mut() {
            if p.dead_for.is_some_and(|t| t <= 0.0) {
                p.dead_for = None;
                p.pos = spawn_point(&self.map, &mut self.rng);
                p.life.hp = 100;
            }
        }
    }

    // shortcut: no lag compensation, as in arena-server.
    fn shoot(&mut self, shooter: ClientId, from: Vec2, dir: Vec2) {
        let wall = ray(&self.map, from, dir, RANGE);
        let victim = self
            .players
            .iter()
            .filter(|(id, p)| **id != shooter && p.dead_for.is_none())
            .filter_map(|(id, p)| Some((*id, ray_hits(from, dir, p.pos)?)))
            .filter(|&(_, t)| t < wall)
            .min_by(|a, b| a.1.total_cmp(&b.1));
        let dist = victim.map_or(wall, |v| v.1);
        let shot = arena_3d::Shot {
            tick: self.tick,
            from,
            to: from + dir * dist,
            hit: victim.is_some(),
        };
        // Who the broker would deliver the shooter's Shot topic to: those it is relevant to.
        let frame = Event::Shot(shooter, shot).frame();
        for p in self.players.values() {
            if let Some((_, events)) = &p.link
                && p.relevant.contains(&root(shooter))
            {
                let _ = events.send(frame.clone());
            }
        }
        let Some((vid, _)) = victim else { return };
        let v = self.players.get_mut(&vid).expect("victim exists");
        v.life.hp = v.life.hp.saturating_sub(DAMAGE);
        if v.life.hp == 0 {
            v.life.deaths += 1;
            v.dead_for = Some(RESPAWN);
            self.players
                .get_mut(&shooter)
                .expect("shooter exists")
                .life
                .kills += 1;
            let frame = Event::Kill(Kill {
                killer: shooter,
                victim: vid,
            })
            .frame();
            for (_, events) in self.players.values().filter_map(|p| p.link.as_ref()) {
                let _ = events.send(frame.clone());
            }
        }
    }

    /// An engine's change detection over the properties of every relevant entity.
    fn compare(&mut self) {
        let t = Instant::now();
        if let Some(shared) = &mut self.shared {
            for (&id, props) in &self.props {
                shared.entry(id).or_default().update(props);
            }
        }
        let mut dirty = 0;
        for p in self.players.values_mut().filter(|p| p.link.is_some()) {
            let entities = (p.relevant.iter())
                .filter(|t| t.0.is_multiple_of(2))
                .map(|t| ClientId(t.0 / 2));
            if let Some(shared) = &self.shared {
                for id in entities {
                    dirty += shared.get(&id).map_or(0, |s| u64::from(s.dirty()));
                }
            } else {
                for id in entities {
                    if let Some(props) = self.props.get(&id) {
                        dirty += u64::from(p.shadows.entry(id).or_default().update(props));
                    }
                }
                // An entity out of view loses its shadow, as an engine closes its channel.
                p.shadows.retain(|&id, _| p.relevant.contains(&root(id)));
            }
        }
        self.period.dirty += dirty;
        self.period.compare += t.elapsed();
    }

    /// Relevancy, then one snapshot per client.
    fn replicate(&mut self) {
        let positions: Vec<_> = self.players.iter().map(|(&id, p)| (id, p.pos)).collect();
        for (id, pos) in positions {
            self.place(id, pos);
        }
        if self.tick.is_multiple_of(self.relevancy_every) {
            self.changes.clear();
            self.relevancy.tick(&mut self.changes);
            for c in &self.changes {
                if let Some(p) = self.players.get_mut(&c.client) {
                    match c.kind {
                        ChangeKind::Discovered => p.relevant.insert(c.topic),
                        ChangeKind::Lost => p.relevant.remove(&c.topic),
                    };
                }
            }
        }
        if self.props_n > 0 {
            self.compare();
        }
        let ents: HashMap<ClientId, Ent> = self
            .players
            .iter()
            .map(|(&id, p)| {
                let dead = p.dead_for.is_some();
                let e = Ent::new(p.pos, p.yaw, p.moving, dead, Some(p.life), p.extra);
                (id, e)
            })
            .collect();
        let stamp = if self.stamp { arena_3d::unix_us() } else { 0 };
        for p in self.players.values_mut().filter(|p| p.link.is_some()) {
            let mut view: View = p
                .relevant
                .iter()
                .filter(|t| t.0.is_multiple_of(2))
                .filter_map(|t| {
                    let other = ClientId(t.0 / 2);
                    let e = ents.get(&other)?;
                    let life = if p.relevant.contains(&life_topic(other)) {
                        e.life
                    } else {
                        None
                    };
                    Some((other.0, Ent { life, ..*e }))
                })
                .collect();
            view.sort_unstable_by_key(|e| e.0);
            self.period.pairs += view.len() as u64;
            let base = if self.delta && p.acked != 0 {
                p.sent.iter().find(|s| s.0 == p.acked)
            } else {
                None
            };
            let header = Header {
                tick: self.tick,
                baseline: base.map_or(0, |b| b.0),
                ack: p.last.seq,
                stamp,
                ..Header::default()
            };
            let Some((conn, _)) = &p.link else { continue };
            let max = conn.max_datagram_size().unwrap_or(1200);
            let parts = snapshot::encode(header, base.map(|b| &b.1), &view, &self.spawns, max);
            for d in parts {
                self.period.bytes += d.len() as u64;
                match conn.send_datagram(d.into()) {
                    Ok(()) => self.period.datagrams += 1,
                    Err(_) => self.period.refused += 1,
                }
            }
            if self.delta {
                p.sent.push_back((self.tick, view));
                if p.sent.len() > snapshot::HISTORY {
                    p.sent.pop_front();
                }
            }
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn report(&mut self, elapsed: Duration) {
        let p = std::mem::take(&mut self.period);
        let per_tick = |d: Duration| d.as_secs_f64() * 1e6 / f64::from(p.ticks.max(1));
        let line = serde_json::json!({
            "unix_ms": arena_3d::unix_us() / 1000,
            "tick": self.tick,
            "players": self.players.values().filter(|p| p.brain.is_none()).count(),
            "npcs": self.players.values().filter(|p| p.brain.is_some()).count(),
            "delta": self.delta,
            "ticks": p.ticks,
            "sim_us_per_tick": per_tick(p.sim),
            "replication_us_per_tick": per_tick(p.replication),
            "compare_us_per_tick": per_tick(p.compare),
            "pairs_per_tick": p.pairs as f64 / f64::from(p.ticks.max(1)),
            "dirty_per_tick": p.dirty as f64 / f64::from(p.ticks.max(1)),
            "snapshot_bytes_per_s": p.bytes as f64 / elapsed.as_secs_f64(),
            "datagrams": p.datagrams,
            "refused": p.refused,
        });
        println!("{line}");
    }
}
