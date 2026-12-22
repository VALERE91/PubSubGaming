//! Snapshot replication, the classic dedicated-server model, as a baseline for the broker
//! (`arena-snapshot-server`, `arena-bots --snapshot`).
//!
//! Every tick the server builds, for each client, the view of the players relevant to it and
//! sends it as a delta against the last view that client acknowledged (Quake 3 style), in
//! QUIC datagrams. The client acknowledges the newest complete snapshot in each input
//! datagram. Shots and kills, which must not be lost, go on one reliable stream per client.
//!
//! Snapshot datagram: [`Header`] (22 bytes), then records. A record is the entity id (u32),
//! a mask, and the fields the mask names, in bit order: position (2 × u16, [`arena_3d::put_pos`]), yaw (u16), flags
//! (u8: moving, dead), health ([`Life`], 5 bytes), spawn (hue u16, name length u8, name),
//! extra state ([`Extra`]: a u16 mask of the chunks that changed, then those chunks, 8 bytes
//! each; per-field delta, as Quake 3 and Unreal compare each property per client).
//! `NO_LIFE` drops health (out of its level of detail), `GONE` drops the entity. A snapshot
//! larger than a datagram is split into parts; each part holds whole records, and the client
//! uses a snapshot only once every part arrived.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use pubsub_client::CertificateDer;
use pubsub_client::quinn;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};

use arena_3d::{EXTRA_CHUNKS, Extra, Input, Kill, Life, Shot, Spawn, Vec2};
use pubsub_client::ClientId;

fn rd<const N: usize>(b: &[u8], at: usize) -> Option<[u8; N]> {
    b.get(at..at + N)?.try_into().ok()
}

/// ALPN of the snapshot protocol.
pub const ALPN: &[u8] = b"arena-snapshot";
/// Bytes of [`Header`].
pub const HEADER: usize = 22;
/// Views the server remembers per client as delta baselines, and the client keeps.
pub const HISTORY: usize = 32;

const POS: u8 = 1;
const YAW: u8 = 2;
const FLAGS: u8 = 4;
const LIFE: u8 = 8;
const NO_LIFE: u8 = 16;
const SPAWN: u8 = 32;
const GONE: u8 = 64;
const EXTRA: u8 = 128;

/// What a client knows of one player.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Ent {
    /// Position.
    pub pos: Vec2,
    /// Quantized yaw.
    pub yaw: u16,
    /// Bit 0 moving, bit 1 dead.
    pub flags: u8,
    /// Health, within its level-of-detail radius only.
    pub life: Option<Life>,
    /// Extra state (`--state-bytes`).
    pub extra: Extra,
}

impl Ent {
    /// Entity of a player.
    #[must_use]
    pub fn new(
        pos: Vec2,
        yaw: f32,
        moving: bool,
        dead: bool,
        life: Option<Life>,
        extra: Extra,
    ) -> Self {
        Self {
            pos: arena_3d::quantize_pos(pos),
            yaw: arena_3d::yaw_u16(yaw),
            flags: u8::from(moving) | u8::from(dead) << 1,
            life,
            extra,
        }
    }

    /// As the [`arena_3d::State`] the pubsub clients get.
    #[must_use]
    pub fn state(&self, tick: u32, ack: u32) -> arena_3d::State {
        arena_3d::State {
            tick,
            ack,
            pos: self.pos,
            yaw: arena_3d::u16_yaw(self.yaw),
            moving: self.flags & 1 != 0,
            dead: self.flags & 2 != 0,
        }
    }
}

/// A client's view: the relevant players, sorted by id.
pub type View = Vec<(u32, Ent)>;

/// Snapshot datagram header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Header {
    /// Server tick of the snapshot.
    pub tick: u32,
    /// Tick of the view this is a delta against; 0: none (full snapshot).
    pub baseline: u32,
    /// This part's index.
    pub part: u8,
    /// Parts in the snapshot.
    pub parts: u8,
    /// Last input of the receiving client the server applied.
    pub ack: u32,
    /// Send time (µs since the Unix epoch), 0 unless the server stamps.
    pub stamp: u64,
}

impl Header {
    fn write(&self, b: &mut Vec<u8>) {
        b.extend_from_slice(&self.tick.to_le_bytes());
        b.extend_from_slice(&self.baseline.to_le_bytes());
        b.push(self.part);
        b.push(self.parts);
        b.extend_from_slice(&self.ack.to_le_bytes());
        b.extend_from_slice(&self.stamp.to_le_bytes());
    }

    /// Parses the header of a snapshot datagram.
    #[must_use]
    pub fn read(b: &[u8]) -> Option<Self> {
        Some(Self {
            tick: u32::from_le_bytes(rd(b, 0)?),
            baseline: u32::from_le_bytes(rd(b, 4)?),
            part: *b.get(8)?,
            parts: *b.get(9)?,
            ack: u32::from_le_bytes(rd(b, 10)?),
            stamp: u64::from_le_bytes(rd(b, 14)?),
        })
    }
}

/// Appends the record that turns `old` into `new` (`None`: absent); nothing if equal.
fn record(out: &mut Vec<u8>, id: u32, old: Option<&Ent>, new: Option<&Ent>, spawn: Option<&Spawn>) {
    let Some(n) = new else {
        out.extend_from_slice(&id.to_le_bytes());
        out.push(GONE);
        return;
    };
    let mut mask = match old {
        None => POS | YAW | FLAGS | SPAWN,
        Some(o) => {
            (u8::from(o.pos != n.pos) * POS)
                | (u8::from(o.yaw != n.yaw) * YAW)
                | (u8::from(o.flags != n.flags) * FLAGS)
        }
    };
    match (old.and_then(|o| o.life), n.life) {
        (a, Some(b)) if a != Some(b) => mask |= LIFE,
        (Some(_), None) => mask |= NO_LIFE,
        _ => {}
    }
    let chunks = (0..usize::from(n.extra.n))
        .filter(|&c| old.is_none_or(|o| o.extra.chunks[c] != n.extra.chunks[c]))
        .fold(0u16, |m, c| m | 1 << c);
    if chunks != 0 {
        mask |= EXTRA;
    }
    if mask == 0 {
        return;
    }
    out.extend_from_slice(&id.to_le_bytes());
    out.push(mask);
    if mask & POS != 0 {
        arena_3d::put_pos(out, n.pos);
    }
    if mask & YAW != 0 {
        out.extend_from_slice(&n.yaw.to_le_bytes());
    }
    if mask & FLAGS != 0 {
        out.push(n.flags);
    }
    if let (true, Some(l)) = (mask & LIFE != 0, n.life) {
        out.extend_from_slice(&l.encode());
    }
    if mask & SPAWN != 0 {
        let s = spawn.cloned().unwrap_or_default();
        let name = &s.name.as_bytes()[..s.name.len().min(255)];
        out.extend_from_slice(&s.hue.to_le_bytes());
        #[allow(clippy::cast_possible_truncation)] // at most 255
        out.push(name.len() as u8);
        out.extend_from_slice(name);
    }
    if mask & EXTRA != 0 {
        out.extend_from_slice(&chunks.to_le_bytes());
        for c in (0..EXTRA_CHUNKS).filter(|c| chunks & 1 << c != 0) {
            out.extend_from_slice(&n.extra.chunks[c].to_le_bytes());
        }
    }
}

/// Encodes `view` as a delta against `base` (`None`: full), split into datagrams of at most
/// `max` bytes. There is always at least one part, so an empty view still carries the tick
/// and the ack. `header.baseline` must name `base`'s tick (0 with `None`).
///
/// # Panics
/// Never: the part list starts non-empty.
#[must_use]
#[allow(clippy::implicit_hasher)]
pub fn encode(
    header: Header,
    base: Option<&View>,
    view: &View,
    spawns: &HashMap<u32, Spawn>,
    max: usize,
) -> Vec<Vec<u8>> {
    let room = max.saturating_sub(HEADER).max(64);
    let base = base.map_or(&[][..], Vec::as_slice);
    let mut bodies = vec![Vec::new()];
    let mut rec = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < base.len() || j < view.len() {
        let (id, old, new) = match (base.get(i), view.get(j)) {
            (Some(o), Some(n)) if o.0 == n.0 => {
                i += 1;
                j += 1;
                (n.0, Some(&o.1), Some(&n.1))
            }
            (Some(o), None) => {
                i += 1;
                (o.0, Some(&o.1), None)
            }
            (Some(o), Some(n)) if o.0 < n.0 => {
                i += 1;
                (o.0, Some(&o.1), None)
            }
            (_, Some(n)) => {
                j += 1;
                (n.0, None, Some(&n.1))
            }
            (None, None) => unreachable!("loop condition"),
        };
        rec.clear();
        record(&mut rec, id, old, new, spawns.get(&id));
        let cur = bodies.last_mut().expect("never empty");
        if !cur.is_empty() && cur.len() + rec.len() > room {
            bodies.push(Vec::new());
        }
        bodies
            .last_mut()
            .expect("never empty")
            .extend_from_slice(&rec);
    }
    // shortcut: more than 255 parts (~300 KB per client per tick) are cut off; split by
    // priority if a workload ever gets there.
    bodies.truncate(255);
    #[allow(clippy::cast_possible_truncation)] // truncated above
    let parts = bodies.len() as u8;
    bodies
        .into_iter()
        .enumerate()
        .map(|(k, body)| {
            let mut b = Vec::with_capacity(HEADER + body.len());
            #[allow(clippy::cast_possible_truncation)]
            Header {
                part: k as u8,
                parts,
                ..header
            }
            .write(&mut b);
            b.extend_from_slice(&body);
            b
        })
        .collect()
}

/// Applies a part's records to `view`; new spawns go to `spawns`. `None` on a malformed part
/// (the view may then be half-updated: discard it).
fn apply(view: &mut View, spawns: &mut HashMap<u32, Spawn>, body: &[u8]) -> Option<()> {
    let mut at = 0;
    let take = |at: &mut usize, n: usize| -> Option<&[u8]> {
        let s = body.get(*at..*at + n)?;
        *at += n;
        Some(s)
    };
    while at < body.len() {
        let id = u32::from_le_bytes(take(&mut at, 4)?.try_into().ok()?);
        let mask = take(&mut at, 1)?[0];
        let idx = view.binary_search_by_key(&id, |e| e.0);
        if mask & GONE != 0 {
            if let Ok(k) = idx {
                view.remove(k);
            }
            continue;
        }
        let k = match idx {
            Ok(k) => k,
            Err(k) => {
                view.insert(k, (id, Ent::default()));
                k
            }
        };
        let e = &mut view[k].1;
        if mask & POS != 0 {
            e.pos = arena_3d::pos_at(take(&mut at, 4)?, 0)?;
        }
        if mask & YAW != 0 {
            e.yaw = u16::from_le_bytes(take(&mut at, 2)?.try_into().ok()?);
        }
        if mask & FLAGS != 0 {
            e.flags = take(&mut at, 1)?[0];
        }
        if mask & LIFE != 0 {
            e.life = Some(Life::decode(take(&mut at, 5)?)?);
        }
        if mask & NO_LIFE != 0 {
            e.life = None;
        }
        if mask & SPAWN != 0 {
            let hue = u16::from_le_bytes(take(&mut at, 2)?.try_into().ok()?);
            let len = usize::from(take(&mut at, 1)?[0]);
            let name = String::from_utf8_lossy(take(&mut at, len)?).into_owned();
            spawns.insert(id, Spawn { hue, name });
        }
        if mask & EXTRA != 0 {
            let chunks = u16::from_le_bytes(take(&mut at, 2)?.try_into().ok()?);
            for c in (0..EXTRA_CHUNKS).filter(|c| chunks & 1 << c != 0) {
                e.extra.chunks[c] = u64::from_le_bytes(take(&mut at, 8)?.try_into().ok()?);
                #[allow(clippy::cast_possible_truncation)] // below 16
                let used = c as u8 + 1;
                e.extra.n = e.extra.n.max(used);
            }
        }
    }
    Some(())
}

/// Client side: reassembles snapshot parts and keeps recent complete views as baselines.
#[derive(Debug, Default)]
pub struct Assembler {
    views: VecDeque<(u32, View)>,
    pending: Option<(Header, Vec<Option<Vec<u8>>>)>,
    /// Spawn info of every player seen.
    pub spawns: HashMap<u32, Spawn>,
}

impl Assembler {
    /// Tick of the newest complete snapshot (0: none yet): what the client acknowledges.
    #[must_use]
    pub fn ack(&self) -> u32 {
        self.views.back().map_or(0, |v| v.0)
    }

    /// The newest complete view.
    #[must_use]
    pub fn view(&self) -> Option<&View> {
        self.views.back().map(|v| &v.1)
    }

    /// Takes a snapshot datagram. Returns the header once its snapshot is complete and
    /// decoded (then [`Self::view`] is that snapshot). Older or undecodable snapshots are
    /// dropped: a later one replaces them.
    ///
    /// # Panics
    /// Never: the pending snapshot is set before it is read.
    pub fn on_datagram(&mut self, d: &[u8]) -> Option<Header> {
        let h = Header::read(d)?;
        if h.tick <= self.ack() || h.parts == 0 || h.part >= h.parts {
            return None;
        }
        match &self.pending {
            Some((p, _)) if p.tick > h.tick => return None,
            Some((p, _)) if p.tick == h.tick => {}
            _ => self.pending = Some((h, vec![None; usize::from(h.parts)])),
        }
        let (_, parts) = self.pending.as_mut().expect("set above");
        parts[usize::from(h.part)] = Some(d[HEADER..].to_vec());
        if parts.iter().any(Option::is_none) {
            return None;
        }
        let (h, parts) = self.pending.take().expect("set above");
        let mut view = if h.baseline == 0 {
            View::new()
        } else {
            self.views.iter().find(|v| v.0 == h.baseline)?.1.clone()
        };
        for body in parts.iter().flatten() {
            apply(&mut view, &mut self.spawns, body)?;
        }
        self.views.push_back((h.tick, view));
        if self.views.len() > HISTORY {
            self.views.pop_front();
        }
        Some(h)
    }
}

/// Input datagram: the input, then the newest complete snapshot tick (the ack).
#[must_use]
pub fn input_datagram(input: &Input, ack: u32) -> Vec<u8> {
    let mut b = input.encode();
    b.extend_from_slice(&ack.to_le_bytes());
    b
}

/// Parses an [`input_datagram`].
#[must_use]
pub fn read_input(b: &[u8]) -> Option<(Input, u32)> {
    Some((Input::decode(b)?, u32::from_le_bytes(rd(b, 9)?)))
}

/// A message on the reliable stream (server to client).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Event {
    /// First message: the client's id.
    Welcome(ClientId),
    /// A player fired.
    Shot(ClientId, Shot),
    /// Kill feed.
    Kill(Kill),
}

impl Event {
    /// Length-prefixed frame (u16 length, kind, body).
    #[must_use]
    pub fn frame(&self) -> Vec<u8> {
        let mut body = Vec::new();
        match self {
            Self::Welcome(c) => {
                body.push(0);
                body.extend_from_slice(&c.0.to_le_bytes());
            }
            Self::Shot(c, s) => {
                body.push(1);
                body.extend_from_slice(&c.0.to_le_bytes());
                body.extend_from_slice(&s.encode());
            }
            Self::Kill(k) => {
                body.push(2);
                body.extend_from_slice(&k.encode());
            }
        }
        #[allow(clippy::cast_possible_truncation)] // a few dozen bytes
        let mut b = (body.len() as u16).to_le_bytes().to_vec();
        b.extend_from_slice(&body);
        b
    }

    /// Parses a frame body (after the length).
    #[must_use]
    pub fn parse(b: &[u8]) -> Option<Self> {
        let id = || Some(ClientId(u32::from_le_bytes(rd(b, 1)?)));
        Some(match *b.first()? {
            0 => Self::Welcome(id()?),
            1 => Self::Shot(id()?, Shot::decode(b.get(5..)?)?),
            2 => Self::Kill(Kill::decode(b.get(1..)?)?),
            _ => return None,
        })
    }
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Server QUIC config: a fresh self-signed `localhost` certificate (returned, for clients to
/// pin) and the broker's game transport profile, so only the replication model differs.
///
/// # Panics
/// If the certificate cannot be generated.
#[must_use]
pub fn server_config() -> (quinn::ServerConfig, CertificateDer<'static>) {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("cert");
    let cert = ck.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der());
    let mut tls = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("TLS 1.3")
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key.into())
        .expect("valid cert");
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let crypto = QuicServerConfig::try_from(tls).expect("QUIC TLS config");
    let mut server = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    server.transport_config(Arc::new(pubsub_net::game_transport_config()));
    (server, cert)
}

/// Client QUIC config pinning the server's certificate.
///
/// # Panics
/// If the certificate is invalid.
#[must_use]
pub fn client_config(cert: CertificateDer<'static>) -> quinn::ClientConfig {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).expect("valid certificate");
    let mut tls = rustls::ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("TLS 1.3")
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let crypto = QuicClientConfig::try_from(tls).expect("QUIC TLS config");
    let mut client = quinn::ClientConfig::new(Arc::new(crypto));
    client.transport_config(Arc::new(pubsub_net::game_transport_config()));
    client
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ent(x: f32, hp: Option<u8>) -> Ent {
        Ent::new(
            Vec2::new(x, 1.0),
            0.5,
            true,
            false,
            hp.map(|hp| Life {
                hp,
                ..Life::default()
            }),
            Extra::default(),
        )
    }

    fn spawns(ids: &[u32]) -> HashMap<u32, Spawn> {
        ids.iter()
            .map(|&i| {
                (
                    i,
                    Spawn {
                        hue: 7,
                        name: format!("P{i}"),
                    },
                )
            })
            .collect()
    }

    /// Sends `view` (delta against the client's ack, as the server does) and returns what
    /// the client then holds.
    fn send(c: &mut Assembler, sent: &[(u32, View)], tick: u32, view: &View, max: usize) {
        let base = sent.iter().find(|s| s.0 == c.ack() && c.ack() != 0);
        let h = Header {
            tick,
            baseline: base.map_or(0, |b| b.0),
            ack: 9,
            ..Header::default()
        };
        let parts = encode(h, base.map(|b| &b.1), view, &spawns(&[1, 2, 3]), max);
        let n = parts.len();
        for (k, p) in parts.iter().enumerate() {
            let done = c.on_datagram(p);
            assert_eq!(done.is_some(), k + 1 == n, "complete on the last part");
        }
    }

    #[test]
    fn deltas_reproduce_the_view() {
        let mut c = Assembler::default();
        let v1: View = vec![(1, ent(1.0, Some(100))), (2, ent(2.0, None))];
        send(&mut c, &[], 1, &v1, 1200);
        assert_eq!(c.view(), Some(&v1));
        assert_eq!(c.spawns[&2].name, "P2");
        // 1 moves and leaves health range, 2 goes, 3 arrives.
        let v2: View = vec![(1, ent(1.5, None)), (3, ent(3.0, Some(40)))];
        let sent = vec![(1, v1.clone())];
        send(&mut c, &sent, 2, &v2, 1200);
        assert_eq!(c.view(), Some(&v2));
        assert_eq!(c.ack(), 2);
        // Unchanged view: the delta has no records.
        let h = Header {
            tick: 3,
            baseline: 2,
            ..Header::default()
        };
        let parts = encode(h, Some(&v2), &v2, &HashMap::new(), 1200);
        assert_eq!(
            parts,
            vec![{
                let mut b = Vec::new();
                Header { parts: 1, ..h }.write(&mut b);
                b
            }]
        );
        assert_eq!(c.on_datagram(&parts[0]).map(|h| h.ack), Some(0));
        assert_eq!(c.view(), Some(&v2));
    }

    #[test]
    fn extra_state_sends_only_changed_chunks() {
        let id = ClientId(1);
        let mut e = ent(1.0, None);
        e.extra = Extra::new(64, id);
        // The client starts from unused chunks at zero, as Ent::default has them.
        let mut want = e;
        want.extra.chunks[8..].fill(0);
        let mut c = Assembler::default();
        let v1: View = vec![(1, e)];
        send(&mut c, &[], 1, &v1, 1200);
        assert_eq!(c.view(), Some(&vec![(1, want)]));
        // Moving changes the animation chunk only (tick 1 changes no other chunk here).
        let mut e2 = e;
        e2.extra.chunks[0] += 1;
        let v2: View = vec![(1, e2)];
        let h = Header {
            tick: 2,
            baseline: 1,
            ..Header::default()
        };
        let parts = encode(h, Some(&v1), &v2, &HashMap::new(), 1200);
        assert_eq!(
            parts[0].len(),
            HEADER + 4 + 1 + 2 + 8,
            "id, mask, chunk mask, one chunk"
        );
        assert!(c.on_datagram(&parts[0]).is_some());
        want.extra.chunks[0] += 1;
        assert_eq!(c.view(), Some(&vec![(1, want)]));
    }

    #[test]
    fn large_snapshots_split_and_need_every_part() {
        let view: View = (1..=200u16)
            .map(|i| (u32::from(i), ent(f32::from(i), Some(90))))
            .collect();
        let parts = encode(
            Header {
                tick: 5,
                ..Header::default()
            },
            None,
            &view,
            &HashMap::new(),
            300,
        );
        assert!(parts.len() > 10 && parts.iter().all(|p| p.len() <= 300));
        // A lost part: nothing completes; the next snapshot replaces it.
        let mut c = Assembler::default();
        for p in &parts[1..] {
            assert_eq!(c.on_datagram(p), None);
        }
        assert_eq!(c.ack(), 0);
        let mut c = Assembler::default();
        let mut done = None;
        for p in parts.iter().rev() {
            done = c.on_datagram(p);
        }
        assert_eq!(done.map(|h| h.tick), Some(5));
        assert_eq!(c.view(), Some(&view));
        // Stale and malformed datagrams are ignored.
        assert_eq!(c.on_datagram(&parts[0]), None);
        assert_eq!(c.on_datagram(&[1, 2, 3]), None);
    }

    #[test]
    fn unknown_baseline_is_dropped() {
        let mut c = Assembler::default();
        let v: View = vec![(1, ent(1.0, None))];
        let h = Header {
            tick: 4,
            baseline: 3,
            ..Header::default()
        };
        let parts = encode(h, Some(&v), &v, &HashMap::new(), 1200);
        assert_eq!(c.on_datagram(&parts[0]), None);
        assert_eq!(c.ack(), 0);
    }

    #[test]
    fn inputs_and_events_round_trip() {
        let i = Input {
            seq: 77,
            fire: true,
            ..Input::default()
        };
        assert_eq!(
            read_input(&input_datagram(&i, 1234)),
            Some((i.quantized(), 1234))
        );
        for e in [
            Event::Welcome(ClientId(3)),
            Event::Shot(
                ClientId(4),
                Shot {
                    tick: 9,
                    hit: true,
                    ..Shot::default()
                },
            ),
            Event::Kill(Kill {
                killer: ClientId(1),
                victim: ClientId(2),
            }),
        ] {
            let f = e.frame();
            assert_eq!(usize::from(u16::from_le_bytes([f[0], f[1]])), f.len() - 2);
            assert_eq!(Event::parse(&f[2..]), Some(e));
        }
    }
}
