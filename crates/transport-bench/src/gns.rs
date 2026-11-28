//! Valve GameNetworkingSockets: unreliable and reliable messages, Nagle off (as in the CoG
//! study). One thread per process receives for every connection (server: the listen socket's
//! poll group; clients: one shared poll group). By default it waits in GNS's event-driven
//! manual poll mode; `--gns-poll-us N` keeps GNS's service thread and sleeps N µs between
//! empty passes instead, GNS's latency/CPU trade-off without an event to wait on.
//!
//! Lanes are off by default (one lane). `--gns-lanes N` configures N lanes: unreliable
//! messages stay on lane 0 and reliable messages rotate over lanes 1..N-1, which exercises
//! high lane numbers. GNS 1.6.0 broke every connection using lane 8 or above (mis-encoded
//! lane header, "SNP decode unreliable msgnum underflow"); the vendored copy is patched.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use pubsub_net::gns::PollGroup;
use pubsub_net::gns::gns::sys::ESteamNetworkingConfigValue as Cfg;
use pubsub_net::gns::gns::sys::ESteamNetworkingConnectionState as St;
use pubsub_net::gns::gns::{
    GnsConfig, GnsConnection, GnsGlobal, GnsLane, GnsSocket, IsClient, IsReady, IsServer, SendFlags,
};
use tokio::sync::oneshot;

use crate::app::{Deliver, Outbound, Recorder, Router};
use crate::wire::Channel;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Lane count, set once from the command line.
static LANES: AtomicU16 = AtomicU16::new(1);
/// Round-robin position of reliable messages over lanes 1..LANES-1.
static NEXT_LANE: AtomicU32 = AtomicU32::new(0);
/// `SendRateMin` in bytes/s; 0 keeps GNS's default (256 KB/s).
static SEND_RATE_MIN: OnceLock<i32> = OnceLock::new();

/// Applies the GNS options; call before `serve` or `Connector::new`.
pub(crate) fn configure(poll_us: Option<u64>, lanes: u16, send_rate_min: i32) {
    pubsub_net::gns::set_poll_interval(poll_us.map(Duration::from_micros));
    LANES.store(lanes.clamp(1, 255), Ordering::Relaxed);
    let _ = SEND_RATE_MIN.set(send_rate_min);
}

fn init() -> Result<&'static GnsGlobal, crate::Error> {
    // Also sets NagleTime 0 (immediate transmission, as in the CoG study).
    let global = pubsub_net::gns::init()?;
    // GNS paces every connection at its estimated rate, starting from SendRateMin.
    if let Some(&rate) = SEND_RATE_MIN.get().filter(|&&r| r > 0) {
        global
            .utils()
            .set_global_config_value(
                Cfg::k_ESteamNetworkingConfig_SendRateMin,
                GnsConfig::Int32(rate),
            )
            .map_err(|e| format!("GNS SendRateMin: {e:?}"))?;
    }
    Ok(global)
}

fn lanes<S: IsReady>(socket: &GnsSocket<S>, conn: GnsConnection) {
    let n = LANES.load(Ordering::Relaxed);
    if n > 1 {
        let _ = socket.configure_connection_lanes(conn, &vec![GnsLane::new(0, 1); n.into()]);
    }
}

fn send<S: IsReady>(socket: &GnsSocket<S>, conn: GnsConnection, ch: Channel, msg: &[u8]) {
    let (flags, lane) = match ch {
        Channel::Unreliable => (SendFlags::UNRELIABLE | SendFlags::NO_NAGLE, 0),
        Channel::Reliable => {
            let n = u32::from(LANES.load(Ordering::Relaxed));
            let lane = if n > 1 {
                1 + NEXT_LANE.fetch_add(1, Ordering::Relaxed) % (n - 1)
            } else {
                0
            };
            (
                SendFlags::RELIABLE | SendFlags::NO_NAGLE,
                u16::try_from(lane).unwrap_or(0),
            )
        }
    };
    let Ok(global) = GnsGlobal::get() else { return };
    let m = global
        .utils()
        .allocate_message(conn, flags, msg.to_vec())
        .set_lane(lane);
    // A failed send (connection gone, buffer full) drops the message.
    drop(socket.send_messages([m]));
}

struct Peer {
    socket: Arc<GnsSocket<IsServer>>,
    conn: GnsConnection,
}

impl Deliver for Peer {
    fn deliver(&self, ch: Channel, msg: Bytes) {
        send(&self.socket, self.conn, ch, &msg);
    }
}

/// Listens and starts the polling thread. GNS cannot listen on port 0.
pub(crate) fn serve(listen: SocketAddr, router: Arc<Router>) -> Result<SocketAddr, crate::Error> {
    if listen.port() == 0 {
        return Err("GNS cannot listen on port 0".into());
    }
    let global = init()?;
    let socket = Arc::new(
        GnsSocket::new(global)
            .listen(listen.ip(), listen.port())
            .map_err(|e| format!("GNS listen on {listen}: {e:?}"))?,
    );
    std::thread::Builder::new()
        .name("bench-gns-poll".into())
        .spawn(move || {
            // Connection -> client id, once its hello arrived.
            let mut ids: HashMap<GnsConnection, u32> = HashMap::new();
            loop {
                global.poll_callbacks();
                for event in socket.receive_events() {
                    let conn = event.connection();
                    match event.info().state() {
                        St::k_ESteamNetworkingConnectionState_Connecting => {
                            let _ = socket.accept(conn);
                        }
                        St::k_ESteamNetworkingConnectionState_Connected => lanes(&socket, conn),
                        St::k_ESteamNetworkingConnectionState_ClosedByPeer
                        | St::k_ESteamNetworkingConnectionState_ProblemDetectedLocally => {
                            ids.remove(&conn);
                            let _ = socket.close_connection(conn, 0, None, false);
                        }
                        _ => {}
                    }
                }
                let mut busy = false;
                if let Ok(msgs) = socket.receive_messages::<256>() {
                    for m in msgs {
                        busy = true;
                        let conn = m.connection();
                        match ids.entry(conn) {
                            std::collections::hash_map::Entry::Occupied(_) => {
                                router.route(&Bytes::copy_from_slice(m.payload()));
                            }
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let Ok(hello) = <[u8; 4]>::try_from(m.payload()) else {
                                    continue;
                                };
                                let id = u32::from_be_bytes(hello);
                                let peer = Peer {
                                    socket: socket.clone(),
                                    conn,
                                };
                                if router.connect(id, Box::new(peer)) {
                                    e.insert(id);
                                }
                            }
                        }
                    }
                }
                if !busy {
                    pubsub_net::gns::poll_idle();
                }
            }
        })?;
    Ok(listen)
}

struct Conn {
    socket: GnsSocket<IsClient>,
    rec: Arc<Recorder>,
    connected: Mutex<Option<oneshot::Sender<bool>>>,
}

impl Outbound for Conn {
    fn send(&self, ch: Channel, msg: Bytes) {
        send(&self.socket, self.socket.connection(), ch, &msg);
    }
}

/// Client side: every client connection in one poll group, polled by one thread that records
/// received messages directly.
pub(crate) struct Connector {
    global: &'static GnsGlobal,
    group: Arc<PollGroup>,
    conns: Arc<Mutex<HashMap<GnsConnection, Arc<Conn>>>>,
}

impl Connector {
    pub(crate) fn new() -> Result<Self, crate::Error> {
        let global = init()?;
        let group = Arc::new(PollGroup::new(global).ok_or("cannot create a GNS poll group")?);
        let conns: Arc<Mutex<HashMap<GnsConnection, Arc<Conn>>>> = Arc::default();
        let (g, c) = (group.clone(), conns.clone());
        std::thread::Builder::new()
            .name("bench-gns-poll".into())
            .spawn(move || {
                loop {
                    global.poll_callbacks();
                    let conns = lock(&c);
                    let busy = g.receive::<256>(|conn, payload| {
                        if let Some(c) = conns.get(&conn) {
                            c.rec.on_message(payload);
                        }
                    });
                    for c in conns.values() {
                        for event in c.socket.receive_events() {
                            let ok = match event.info().state() {
                                St::k_ESteamNetworkingConnectionState_Connected => true,
                                St::k_ESteamNetworkingConnectionState_ClosedByPeer
                                | St::k_ESteamNetworkingConnectionState_ProblemDetectedLocally => {
                                    tracing::warn!(
                                        reason = event.info().end_debug(),
                                        "GNS connection closed"
                                    );
                                    false
                                }
                                _ => continue,
                            };
                            if let Some(tx) = lock(&c.connected).take() {
                                let _ = tx.send(ok);
                            }
                        }
                    }
                    drop(conns);
                    if busy == 0 {
                        pubsub_net::gns::poll_idle();
                    }
                }
            })?;
        Ok(Self {
            global,
            group,
            conns,
        })
    }

    pub(crate) async fn connect(
        &self,
        server: SocketAddr,
        id: u32,
        rec: Arc<Recorder>,
    ) -> Result<Arc<dyn Outbound>, crate::Error> {
        let socket = GnsSocket::new(self.global)
            .connect(server.ip(), server.port())
            .map_err(|e| format!("GNS connect to {server}: {e:?}"))?;
        let conn = socket.connection();
        let (tx, rx) = oneshot::channel();
        let c = Arc::new(Conn {
            socket,
            rec,
            connected: Mutex::new(Some(tx)),
        });
        lock(&self.conns).insert(conn, c.clone());
        self.group.add(conn);
        if !rx.await.unwrap_or(false) {
            return Err(format!("GNS connection to {server} failed").into());
        }
        lanes(&c.socket, conn);
        send(&c.socket, conn, Channel::Reliable, &id.to_be_bytes());
        Ok(c)
    }
}
