//! `GameNetworkingSockets` backend. GNS has no async API: one process-wide thread receives
//! for every GNS client connection through one poll group (so a load generator's thousands of
//! clients share one thread and one receive call) and forwards what arrives to each client's
//! task, which parses, delivers and sends.

use std::collections::{HashMap, VecDeque};
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use pubsub_net::gns::gns::sys::ESteamNetworkingConnectionState as St;
use pubsub_net::gns::gns::{GnsConnection, GnsGlobal, GnsSocket, IsClient};
use pubsub_net::gns::{PollGroup, Received, Receiver};
use pubsub_proto::{ClientSession, ErrorCode, Event, FrameReader, ServerMessage};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

use crate::client::{
    Client, ClientEvent, Link, Shared, Stop, deliver_datagram, disconnected, handle_control, lock,
};
use crate::{ClientConfig, Error};

/// How long the polling thread sleeps when nothing arrived.
/// shortcut: adds up to this much receive latency; GNS has no wakeup to wait on.
const POLL_IDLE: Duration = Duration::from_micros(200);
/// Messages taken from the poll group per call.
const RECV_BATCH: usize = 256;
/// Messages waiting for a client's task. When full, the connection leaves the poll group:
/// GNS holds its messages, its receive buffer fills and drops packets, and the broker's send
/// buffer backs up until it kicks us as a slow consumer, as QUIC flow control would.
const INBOX: usize = 256;

/// What the polling thread forwards to a client's task.
enum Inbound {
    Connected,
    Message(Bytes),
}

/// The broker's close code and reason.
type Close = (Option<ErrorCode>, String);

struct Conn {
    socket: GnsSocket<IsClient>,
    /// `None` once closed: the task sees its inbox end, the polling thread drops the
    /// connection.
    inbox: Mutex<Option<mpsc::Sender<Inbound>>>,
    /// Messages already received while the inbox was full (at most one receive batch).
    spill: Mutex<VecDeque<Inbound>>,
    /// Out of the poll group because the inbox is full.
    paused: AtomicBool,
    /// Why the broker closed it, set before `inbox` is cleared.
    closed: Mutex<Option<Close>>,
}

impl Conn {
    /// The broker's close once the inbox ended, or a local close.
    fn close_reason(&self) -> Close {
        lock(&self.closed)
            .take()
            .unwrap_or_else(|| (None, "connection closed".into()))
    }

    /// Queues for the task; past a full inbox, spills and leaves the poll group.
    fn push(&self, msg: Inbound, group: &PollGroup) {
        let inbox = lock(&self.inbox);
        let Some(tx) = inbox.as_ref() else {
            return;
        };
        let mut spill = lock(&self.spill);
        let msg = if spill.is_empty() {
            match tx.try_send(msg) {
                Ok(()) | Err(TrySendError::Closed(_)) => return,
                Err(TrySendError::Full(m)) => m,
            }
        } else {
            msg
        };
        spill.push_back(msg);
        if !self.paused.swap(true, Ordering::Relaxed) {
            group.remove(self.socket.connection());
        }
    }

    /// Moves spilled messages to the inbox and rejoins the group once there is room.
    fn resume(&self, tx: &mpsc::Sender<Inbound>, group: &PollGroup) {
        if !self.paused.load(Ordering::Relaxed) {
            return;
        }
        let mut spill = lock(&self.spill);
        while let Some(m) = spill.pop_front() {
            if let Err(e) = tx.try_send(m) {
                if let TrySendError::Full(m) = e {
                    spill.push_front(m);
                }
                return;
            }
        }
        if tx.capacity() >= INBOX / 2 {
            self.paused.store(false, Ordering::Relaxed);
            group.add(self.socket.connection());
        }
    }
}

/// A client's GNS connection.
#[derive(Clone)]
pub(crate) struct GnsLink(Arc<Conn>);

impl std::fmt::Debug for GnsLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("GnsLink")
            .field(&self.0.socket.connection())
            .finish()
    }
}

impl GnsLink {
    /// Closes once, delivering queued reliable messages first; the client's task sees its
    /// inbox end.
    pub(crate) fn close(&self, code: ErrorCode, reason: &str) {
        if lock(&self.0.inbox).take().is_none() {
            return;
        }
        let reason = CString::new(reason).ok();
        let end = pubsub_net::gns::end_reason(code);
        let conn = self.0.socket.connection();
        let _ = self
            .0
            .socket
            .close_connection(conn, end, reason.as_deref(), true);
    }
}

struct Driver {
    group: PollGroup,
    conns: Mutex<HashMap<GnsConnection, Arc<Conn>>>,
}

/// The polling thread, started on first use.
fn driver(global: &'static GnsGlobal) -> Result<&'static Driver, Error> {
    static DRIVER: OnceLock<Option<Arc<Driver>>> = OnceLock::new();
    let d = DRIVER.get_or_init(|| {
        let d = Arc::new(Driver {
            group: PollGroup::new(global)?,
            conns: Mutex::default(),
        });
        let t = d.clone();
        // Lives as long as the process, like GNS itself.
        let _ = std::thread::Builder::new()
            .name("pubsub-gns-client".into())
            .spawn(move || poll(global, &t));
        Some(d)
    });
    d.as_deref()
        .ok_or_else(|| Error::Gns("cannot create a GNS poll group".into()))
}

fn poll(global: &GnsGlobal, d: &Driver) {
    loop {
        global.poll_callbacks();
        let mut conns = lock(&d.conns);
        // Messages first: those that arrived before a close (e.g. a reject) are delivered.
        let busy = d.group.receive::<RECV_BATCH>(|conn, payload| {
            if let Some(c) = conns.get(&conn) {
                c.push(Inbound::Message(Bytes::copy_from_slice(payload)), &d.group);
            }
        });
        conns.retain(|_, c| {
            let tx = lock(&c.inbox).clone();
            let Some(tx) = tx else {
                return false;
            };
            c.resume(&tx, &d.group);
            for event in c.socket.receive_events() {
                let info = event.info();
                match info.state() {
                    St::k_ESteamNetworkingConnectionState_Connected => {
                        c.push(Inbound::Connected, &d.group);
                    }
                    St::k_ESteamNetworkingConnectionState_ClosedByPeer
                    | St::k_ESteamNetworkingConnectionState_ProblemDetectedLocally => {
                        *lock(&c.closed) = Some((
                            pubsub_net::gns::error_code(info.end_reason()),
                            info.end_debug().to_owned(),
                        ));
                        // The task drains what is queued, then sees the inbox end.
                        *lock(&c.inbox) = None;
                        return false;
                    }
                    _ => {}
                }
            }
            true
        });
        drop(conns);
        if busy == 0 {
            std::thread::sleep(POLL_IDLE);
        }
    }
}

fn closed((code, reason): Close) -> Error {
    match code {
        Some(code) => Error::Rejected { code, reason },
        None => Error::Gns(reason),
    }
}

/// Connects over GNS and completes the handshake.
pub(crate) async fn connect(config: ClientConfig) -> Result<Client, Error> {
    let global = pubsub_net::gns::init().map_err(Error::Gns)?;
    let socket = GnsSocket::new(global)
        .connect(config.server.ip(), config.server.port())
        .map_err(|e| Error::Gns(format!("connecting to {}: {e:?}", config.server)))?;
    let driver = driver(global)?;
    let (tx, mut rx) = mpsc::channel(INBOX);
    let id = socket.connection();
    let conn = Arc::new(Conn {
        socket,
        inbox: Mutex::new(Some(tx)),
        spill: Mutex::default(),
        paused: AtomicBool::new(false),
        closed: Mutex::new(None),
    });
    lock(&driver.conns).insert(id, conn.clone());
    driver.group.add(id);
    let link = GnsLink(conn);
    match handshake(&config, &link, &mut rx).await {
        Ok((session, id, recv, frames, early)) => {
            let (shared, events, client) =
                Client::new(Link::Gns(link.clone()), session, &config, id);
            let task = Task {
                shared,
                link,
                rx,
                recv,
                frames,
                events,
            };
            tokio::spawn(task.run(early, config.send_linger));
            Ok(client)
        }
        Err(e) => {
            link.close(ErrorCode::PROTOCOL_VIOLATION, "handshake failed");
            Err(e)
        }
    }
}

type Handshake = (
    ClientSession,
    pubsub_proto::ClientId,
    Receiver,
    FrameReader,
    Vec<Received>,
);

async fn handshake(
    config: &ClientConfig,
    link: &GnsLink,
    rx: &mut mpsc::Receiver<Inbound>,
) -> Result<Handshake, Error> {
    loop {
        match rx.recv().await {
            Some(Inbound::Connected) => break,
            Some(Inbound::Message(_)) => {}
            None => return Err(closed(link.0.close_reason())),
        }
    }
    let socket = &link.0.socket;
    let conn = socket.connection();
    pubsub_net::gns::configure_lanes(socket, conn).map_err(Error::Gns)?;
    let mut session = ClientSession::new(config.role);
    pubsub_net::gns::send_control(socket, conn, &session.hello(config.token.clone()))
        .map_err(|_| Error::Closed)?;

    let mut recv = Receiver::new(config.max_payload_len, session.receives_publisher());
    let mut frames = FrameReader::new(4096);
    // Topic data may overtake the accept (other lanes): keep it for after the handshake.
    let mut early = Vec::new();
    let id = loop {
        if let Some(body) = frames.next_frame().map_err(|_| Error::Closed)? {
            let msg = ServerMessage::decode(body).map_err(|_| Error::Closed)?;
            match session.handle(msg)? {
                Event::Connected { client } => break client,
                Event::Error { code, reason, .. } => return Err(Error::Rejected { code, reason }),
                _ => return Err(Error::Closed),
            }
        }
        match rx.recv().await {
            Some(Inbound::Message(m)) => match recv.feed(m).map_err(|_| Error::Closed)? {
                Received::Control(b) => frames.push(&b),
                other => early.push(other),
            },
            Some(Inbound::Connected) => {}
            None => return Err(closed(link.0.close_reason())),
        }
    };
    Ok((session, id, recv, frames, early))
}

/// A connected client's task: reads what the polling thread forwards and drains the outbox.
struct Task {
    shared: Arc<Shared>,
    link: GnsLink,
    rx: mpsc::Receiver<Inbound>,
    recv: Receiver,
    frames: FrameReader,
    events: mpsc::Sender<ClientEvent>,
}

impl Task {
    async fn run(mut self, early: Vec<Received>, linger: Duration) {
        let link = self.link.clone();
        let shared = self.shared.clone();
        let events = self.events.clone();
        let socket = &link.0.socket;
        // One task reads and sends: when either side ends, the other is dropped.
        tokio::select! {
            () = self.read(early) => {}
            _ = pubsub_net::gns::send_loop(socket, socket.connection(), &shared.outbox, linger) => {}
        }
        link.close(ErrorCode(0), "");
        let (code, reason) = link.0.close_reason();
        disconnected(&shared, &events, code, reason).await;
    }

    /// Reads until the inbox ends (closed by either side) or we stop.
    async fn read(&mut self, early: Vec<Received>) {
        let with_publisher = lock(&self.shared.session).receives_publisher();
        if handle_control(&self.shared, &mut self.frames, &self.events)
            .await
            .is_err()
        {
            return;
        }
        for r in early {
            if self.deliver(r, with_publisher).await.is_err() {
                return;
            }
        }
        while let Some(inbound) = self.rx.recv().await {
            let Inbound::Message(m) = inbound else {
                continue;
            };
            let Ok(r) = self.recv.feed(m) else {
                self.link
                    .close(ErrorCode::PROTOCOL_VIOLATION, "malformed message");
                return;
            };
            if self.deliver(r, with_publisher).await.is_err() {
                return;
            }
        }
    }

    async fn deliver(&mut self, r: Received, with_publisher: bool) -> Result<(), Stop> {
        match r {
            Received::Control(b) => {
                self.frames.push(&b);
                handle_control(&self.shared, &mut self.frames, &self.events).await
            }
            Received::Datagram(d) => {
                deliver_datagram(d, with_publisher, &self.events);
                Ok(())
            }
            Received::Topic(msgs) => {
                for m in msgs {
                    // Waiting here stops reading this connection; GNS buffers meanwhile.
                    self.events
                        .send(ClientEvent::Message(m))
                        .await
                        .map_err(|_| Stop)?;
                }
                Ok(())
            }
        }
    }
}
