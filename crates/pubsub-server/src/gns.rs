//! The `GameNetworkingSockets` listener, served next to QUIC with the same shards, registry and
//! relevancy.
//!
//! GNS has no async API: one thread polls connection events and incoming messages and routes
//! each message to its connection's task. The tasks parse in parallel on the runtime, as QUIC
//! connections do, and send directly (GNS calls are thread-safe).

use std::collections::HashMap;
use std::ffi::CString;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use pubsub_net::gns::gns::sys::ESteamNetworkingConnectionState as St;
use pubsub_net::gns::gns::{GnsConnection, GnsGlobal, GnsSocket, IsServer};
use pubsub_net::gns::{Received, Receiver, SendError};
use pubsub_proto::{ErrorCode, FrameReader, ServerSession};
use tokio::sync::mpsc;
use tracing::{Instrument, debug, info_span, warn};

use crate::Error;
use crate::config::GnsConfig;
use crate::connection::{
    End, HANDSHAKE_TIMEOUT, check_hello, cleanup, control, datagram, publish_reliable, register,
};
use crate::metrics::Metrics;
use crate::peer::{Link, Peer};
use crate::server::State;

/// How long the polling thread sleeps when nothing arrived. GNS has no wakeup to wait on.
/// shortcut: adds up to this much receive latency; switch to GNS's poll-group wait if the
/// bindings expose one.
const POLL_IDLE: Duration = Duration::from_micros(200);
/// Messages taken per receive call.
const RECV_BATCH: usize = 256;

/// Per-connection inboxes.
/// shortcut: unbounded, because the poll group yields every connection's messages at once
/// and reliable ones cannot be dropped; a publisher outrunning its shard grows broker memory
/// (QUIC flow control would push back). Bound it with per-connection receives before GNS
/// leaves benchmark-only use.
type Routes = Mutex<HashMap<GnsConnection, mpsc::UnboundedSender<Bytes>>>;

fn lock(routes: &Routes) -> MutexGuard<'_, HashMap<GnsConnection, mpsc::UnboundedSender<Bytes>>> {
    routes.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A peer's GNS connection.
#[derive(Clone)]
pub(crate) struct GnsLink {
    socket: Arc<GnsSocket<IsServer>>,
    conn: GnsConnection,
    routes: Arc<Routes>,
}

impl std::fmt::Debug for GnsLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("GnsLink").field(&self.conn).finish()
    }
}

impl GnsLink {
    pub(crate) fn is_closed(&self) -> bool {
        !lock(&self.routes).contains_key(&self.conn)
    }

    /// Closes the connection once; its task sees its inbox end. `linger` delivers queued
    /// reliable messages first (e.g. a reject).
    pub(crate) fn close(&self, code: ErrorCode, reason: &str, linger: bool) {
        if lock(&self.routes).remove(&self.conn).is_none() {
            return;
        }
        let reason = CString::new(reason).ok();
        let end = pubsub_net::gns::end_reason(code);
        let _ = self
            .socket
            .close_connection(self.conn, end, reason.as_deref(), linger);
    }
}

/// The running listener; stops when dropped.
#[derive(Debug)]
pub(crate) struct Listener {
    stop: Arc<AtomicBool>,
    addr: SocketAddr,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Listener {
    /// Binds the GNS listen socket and starts its polling thread. Connection tasks run on the
    /// current tokio runtime.
    pub(crate) fn start(state: Arc<State>, config: &GnsConfig) -> Result<Self, Error> {
        if !config.insecure {
            return Err(Error::Gns(
                "set insecure = true: without Steam, GNS connections are unauthenticated".into(),
            ));
        }
        if config.listen.port() == 0 {
            return Err(Error::Gns(
                "GNS cannot listen on port 0: pick a port".into(),
            ));
        }
        let global = pubsub_net::gns::init().map_err(Error::Gns)?;
        let socket = GnsSocket::new(global)
            .listen(config.listen.ip(), config.listen.port())
            .map_err(|e| Error::Gns(format!("listening on {}: {e:?}", config.listen)))?;
        let addr = socket
            .get_listen_socket_address()
            .map_or(config.listen, |(ip, port)| SocketAddr::new(ip, port));
        warn!(%addr, "GNS listener: encrypted but UNAUTHENTICATED, for benchmarks only");
        let stop = Arc::new(AtomicBool::new(false));
        let rt = tokio::runtime::Handle::current();
        let poller = Poller {
            state,
            socket: Arc::new(socket),
            routes: Arc::default(),
            rt,
        };
        let s = stop.clone();
        std::thread::Builder::new()
            .name("pubsub-gns".into())
            .spawn(move || poller.run(global, &s))?;
        Ok(Self { stop, addr })
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub(crate) fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

struct Poller {
    state: Arc<State>,
    socket: Arc<GnsSocket<IsServer>>,
    routes: Arc<Routes>,
    rt: tokio::runtime::Handle,
}

impl Poller {
    fn run(self, global: &GnsGlobal, stop: &AtomicBool) {
        while !stop.load(Ordering::Relaxed) {
            global.poll_callbacks();
            self.events();
            if self.messages() == 0 {
                std::thread::sleep(POLL_IDLE);
            }
        }
        let conns: Vec<_> = lock(&self.routes).drain().map(|(c, _)| c).collect();
        for conn in conns {
            let end = pubsub_net::gns::end_reason(ErrorCode(0));
            let _ = self
                .socket
                .close_connection(conn, end, Some(c"shutdown"), true);
        }
    }

    fn events(&self) {
        for event in self.socket.receive_events() {
            let conn = event.connection();
            let info = event.info();
            match info.state() {
                St::k_ESteamNetworkingConnectionState_Connecting => {
                    if lock(&self.routes).len() >= self.state.config.max_connections {
                        let _ = self.socket.close_connection(conn, 0, None, false);
                    } else if let Err(e) = self.socket.accept(conn) {
                        debug!("GNS accept failed: {e:?}");
                    }
                }
                St::k_ESteamNetworkingConnectionState_Connected => {
                    if let Err(e) = pubsub_net::gns::configure_lanes(&self.socket, conn) {
                        debug!("GNS lanes: {e}");
                    }
                    let (tx, rx) = mpsc::unbounded_channel();
                    lock(&self.routes).insert(conn, tx);
                    let link = GnsLink {
                        socket: self.socket.clone(),
                        conn,
                        routes: self.routes.clone(),
                    };
                    let remote = SocketAddr::new(info.remote_address(), info.remote_port());
                    let span = info_span!("gns", %remote);
                    self.rt
                        .spawn(handle(self.state.clone(), link, rx).instrument(span));
                }
                St::k_ESteamNetworkingConnectionState_ClosedByPeer
                | St::k_ESteamNetworkingConnectionState_ProblemDetectedLocally => {
                    lock(&self.routes).remove(&conn);
                    // Frees the handle; the peer already knows.
                    let _ = self.socket.close_connection(conn, 0, None, false);
                }
                _ => {}
            }
        }
    }

    fn messages(&self) -> usize {
        let Ok(msgs) = self.socket.receive_messages::<RECV_BATCH>() else {
            return 0;
        };
        let routes = lock(&self.routes);
        let mut n = 0;
        for m in msgs {
            n += 1;
            if let Some(tx) = routes.get(&m.connection()) {
                let _ = tx.send(Bytes::copy_from_slice(m.payload()));
            }
        }
        n
    }
}

async fn handle(state: Arc<State>, link: GnsLink, mut rx: mpsc::UnboundedReceiver<Bytes>) {
    let mut frames = FrameReader::new(state.limits.max_control_frame_len());
    let mut session = ServerSession::new();
    let mut recv = Receiver::new(state.limits.max_payload_len, false);
    let hello = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        loop {
            if let Some(body) = frames.next_frame()? {
                return Ok(body);
            }
            let msg = rx.recv().await.ok_or(End::Gone)?;
            if let Received::Control(b) = recv.feed(msg)? {
                frames.push(&b);
            }
        }
    })
    .await;
    let body = match hello {
        Ok(Ok(body)) => body,
        Ok(Err(end)) => return finish(&link, &end),
        Err(_) => return link.close(ErrorCode::PROTOCOL_VIOLATION, "handshake timeout", false),
    };
    let role = match check_hello(&state, &mut session, body) {
        Ok(role) => role,
        Err(End::Rejected) => {
            let _ = pubsub_net::gns::send_control(&link.socket, link.conn, &session.reject());
            return finish(&link, &End::Rejected);
        }
        Err(end) => return finish(&link, &end),
    };
    let peer = register(&state, &mut session, role, Link::Gns(link.clone()));
    let linger = Duration::from_micros(state.config.send_linger_us);
    // One task reads and sends: when either side ends, the other is dropped.
    let end = tokio::select! {
        end = serve(&state, &peer, &mut rx, &mut recv, &mut frames, &mut session) => end,
        e = pubsub_net::gns::send_loop(&*link.socket, link.conn, &peer.outbox, linger) => match e {
            SendError::Full => {
                Metrics::add(&state.metrics.kicks, 1);
                End::Close(ErrorCode::SLOW_CONSUMER, "slow consumer")
            }
            SendError::Gone => End::Gone,
        },
    };
    finish(&link, &end);
    cleanup(&state, peer.id).await;
}

fn finish(link: &GnsLink, end: &End) {
    match end.close() {
        // Lingering delivers the reject sent just before.
        Some((code, reason)) => link.close(code, reason, matches!(end, End::Rejected)),
        None => link.close(ErrorCode(0), "", false),
    }
}

async fn serve(
    state: &State,
    peer: &Arc<Peer>,
    rx: &mut mpsc::UnboundedReceiver<Bytes>,
    recv: &mut Receiver,
    frames: &mut FrameReader,
    session: &mut ServerSession,
) -> End {
    while let Some(msg) = rx.recv().await {
        let step = match recv.feed(msg) {
            Err(e) => Err(End::from(e)),
            Ok(Received::Control(b)) => {
                frames.push(&b);
                control(state, peer, frames, session).await
            }
            Ok(Received::Datagram(d)) => datagram(state, peer, d),
            Ok(Received::Topic(msgs)) => {
                for msg in msgs {
                    publish_reliable(state, peer, msg).await;
                }
                Ok(())
            }
        };
        if let Err(end) = step {
            return end;
        }
    }
    End::Gone
}
