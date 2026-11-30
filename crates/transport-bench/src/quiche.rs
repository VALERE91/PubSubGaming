//! QUIC with Cloudflare's quiche, the same traffic mapping as the quinn backend: unreliable
//! messages as DATAGRAM frames (RFC 9221), reliable ones on one bidirectional stream per
//! client, a 4-byte client id then length-prefixed frames. Same game profile: BBR (quiche's
//! BBRv2), a 15 ms initial RTT, bounded windows, datagram queues of about quinn's buffers.
//!
//! quiche is sans-IO: it never touches a socket; the application moves its packets. Here they
//! go over quinn-udp sockets, with segmentation offload (GSO) under the `best` profile and
//! receive coalescing (GRO) always, as with quinn. One event loop owns one socket: the server's
//! loop holds every connection, and each client has its own socket and loop, as with quinn.
//! Because the library does not own the socket, any UDP path can sit under it (a hole-punched
//! socket, a relay) without changing quiche.
//!
//! shortcut: quiche's pacing hints (`SendInfo::at`) are ignored and packets go out at once;
//! at game rates (tens of packets per tick) bursts stay small. Honour `at` (or `SO_TXTIME`) if
//! bulk transfers are measured.

use std::collections::HashMap;
use std::io::IoSliceMut;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use quiche::{CongestionControlAlgorithm, ConnectionId};
use quinn_udp::{RecvMeta, Transmit, UdpSocketState};
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};

use crate::app::{Deliver, Outbound, Recorder, Router};
use crate::wire::{self, Channel};

const ALPN: &[u8] = b"transport-bench";
/// The client's bidirectional stream.
const STREAM: u64 = 0;
/// Largest UDP payload sent or accepted (quinn's default MTU discovery start is 1200).
const MAX_UDP: usize = 1350;
/// Read buffer for stream data and datagrams.
const APP_BUF: usize = 64 * 1024;
/// Length of the connection ids the server issues.
const SERVER_CID_LEN: usize = 16;
/// quiche acknowledges on every `send()` call and has no ACK delay of its own. With an ACK
/// delay (`--quiche-ack-delay-ms`), a connection that only received waits for data, a second
/// packet or the delay before calling `send()`, as RFC 9000 13.2.2 suggests; it must stay below
/// the 25 ms `max_ack_delay` quiche advertises. quiche hides packet numbers, so a gap cannot
/// be acknowledged at once (13.2.1, which quinn does): the delay trades loss recovery time for
/// ACK-only packets. Without it (the default), every pass that received calls `send()`.
const MAX_ACK_DELAY: Duration = Duration::from_millis(25);

type Error = crate::Error;
/// A message for connection `.0` of a loop.
type Out = (usize, Channel, Bytes);

/// The game profile of `pubsub_net::game_transport_config`, in quiche's terms.
fn config(server: bool) -> Result<quiche::Config, Error> {
    let mut c = quiche::Config::new(quiche::PROTOCOL_VERSION)?;
    c.set_application_protos(&[ALPN])?;
    c.set_max_idle_timeout(30_000);
    c.set_max_recv_udp_payload_size(MAX_UDP);
    c.set_max_send_udp_payload_size(MAX_UDP);
    c.set_cc_algorithm(CongestionControlAlgorithm::Bbr2Gcongestion);
    c.set_initial_rtt(Duration::from_millis(15));
    c.set_initial_max_data(4 << 20);
    c.set_initial_max_stream_data_bidi_local(256 << 10);
    c.set_initial_max_stream_data_bidi_remote(256 << 10);
    c.set_initial_max_streams_bidi(1);
    c.set_initial_max_streams_uni(0);
    // Queues in datagrams: about quinn's 128 KiB in and 64 KiB out at 1 KB messages.
    c.enable_dgram(true, 128, 64);
    c.set_disable_active_migration(true);
    if server {
        // quiche reads its certificate from files.
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        let (cert_path, key_path) = (
            dir.join(format!("transport-bench-{pid}.crt")),
            dir.join(format!("transport-bench-{pid}.key")),
        );
        std::fs::write(&cert_path, cert.cert.pem())?;
        std::fs::write(&key_path, cert.signing_key.serialize_pem())?;
        c.load_cert_chain_from_pem_file(&cert_path.to_string_lossy())?;
        c.load_priv_key_from_pem_file(&key_path.to_string_lossy())?;
        let _ = (
            std::fs::remove_file(cert_path),
            std::fs::remove_file(key_path),
        );
    } else {
        // As with quinn: no certificate chain check, the handshake still costs a signature.
        c.verify_peer(false);
    }
    Ok(c)
}

/// What a connection does with the messages it receives.
enum Sink {
    /// Server side: route them; register the client once its id arrived.
    Server { id: Option<u32> },
    /// Client side: record them; tell `connect` once the handshake is done.
    Client {
        rec: Arc<Recorder>,
        established: Option<oneshot::Sender<()>>,
    },
}

struct Conn {
    q: quiche::Connection,
    sink: Sink,
    /// Received stream bytes not yet framed.
    rx: BytesMut,
    /// Stream bytes quiche has not accepted yet (flow control).
    tx: std::collections::VecDeque<Bytes>,
    /// Received something, or has something to send: look at it in this pass.
    dirty: bool,
    /// Has data or a timer event to send now (an ACK alone can wait).
    send_now: bool,
    /// Packets received since the last send, and when their ACK is due.
    rx_pkts: u32,
    ack_due: Option<Instant>,
    /// quiche's next timer, read whenever the connection was processed (the loop's deadline
    /// is the earliest of these and of the ACKs due, without asking every connection).
    timeout: Option<Instant>,
}

/// One socket, its connections, and the loop that drives them.
struct Endpoint {
    socket: UdpSocket,
    state: UdpSocketState,
    local: SocketAddr,
    max_gso: usize,
    /// None: acknowledge on every pass that received.
    ack_delay: Option<Duration>,
    conns: Vec<Option<Conn>>,
    /// Server: connection by destination connection id.
    by_cid: HashMap<ConnectionId<'static>, usize>,
    /// Server: accepts new connections into this router.
    server: Option<(quiche::Config, Arc<Router>, mpsc::UnboundedSender<Out>)>,
    next_cid: u64,
    app: Vec<u8>,
    pkt: Vec<u8>,
    batch: Vec<u8>,
}

impl Endpoint {
    fn new(socket: std::net::UdpSocket, best: bool, ack_delay_ms: u64) -> Result<Self, Error> {
        let ack_delay = (ack_delay_ms > 0).then(|| Duration::from_millis(ack_delay_ms));
        if ack_delay.is_some_and(|d| d >= MAX_ACK_DELAY) {
            return Err(format!("quiche ACK delay must stay below {MAX_ACK_DELAY:?}").into());
        }
        socket.set_nonblocking(true)?;
        let state = UdpSocketState::new((&socket).into())?;
        let local = socket.local_addr()?;
        let max_gso = if best { state.max_gso_segments() } else { 1 };
        Ok(Self {
            socket: UdpSocket::from_std(socket)?,
            max_gso,
            ack_delay,
            state,
            local,
            conns: Vec::new(),
            by_cid: HashMap::new(),
            server: None,
            next_cid: 0,
            app: vec![0; APP_BUF],
            pkt: vec![0; MAX_UDP],
            batch: Vec::with_capacity(MAX_UDP * max_gso.max(1)),
        })
    }

    /// Runs until the socket fails, every sender is gone, or (client) the connection closed.
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Out>) {
        let gro = self.state.gro_segments().max(1);
        // One zeroed allocation per slot, so pages stay unresident until a read fills them
        // (as quinn's buffers): `vec![vec![..]; n]` clones, which writes every page.
        let mut bufs: Vec<Vec<u8>> = (0..quinn_udp::BATCH_SIZE)
            .map(|_| vec![0u8; MAX_UDP * gro])
            .collect();
        let mut meta = vec![RecvMeta::default(); quinn_udp::BATCH_SIZE];
        loop {
            let deadline = self
                .conns
                .iter()
                .flatten()
                .flat_map(|c| [c.timeout, c.ack_due])
                .flatten()
                .min()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(1));
            tokio::select! {
                r = self.socket.readable() => {
                    if r.is_err() {
                        return;
                    }
                    self.receive(&mut bufs, &mut meta);
                }
                m = rx.recv() => {
                    let Some(m) = m else { return };
                    self.queue(m);
                }
                () = tokio::time::sleep_until(deadline.into()) => {
                    let now = Instant::now();
                    for c in self.conns.iter_mut().flatten() {
                        if c.timeout.is_some_and(|t| t <= now) {
                            c.q.on_timeout();
                            c.dirty = true;
                            c.send_now = true;
                        }
                        if c.ack_due.is_some_and(|t| t <= now) {
                            c.dirty = true;
                            c.send_now = true;
                        }
                    }
                }
            }
            // Replies the application queued while reading (server reflection) go out in the
            // same pass.
            self.read_app();
            while let Ok(m) = rx.try_recv() {
                self.queue(m);
            }
            if !self.flush().await {
                return;
            }
        }
    }

    fn receive(&mut self, bufs: &mut [Vec<u8>], meta: &mut [RecvMeta]) {
        loop {
            let mut iovs: Vec<IoSliceMut<'_>> =
                bufs.iter_mut().map(|b| IoSliceMut::new(b)).collect();
            // WouldBlock: drained.
            let Ok(n) = self.socket.try_io(Interest::READABLE, || {
                self.state.recv((&self.socket).into(), &mut iovs, meta)
            }) else {
                return;
            };
            drop(iovs);
            for (m, buf) in meta.iter().zip(bufs.iter_mut()).take(n) {
                let stride = m.stride.max(1);
                for seg in buf[..m.len].chunks_mut(stride) {
                    self.packet(seg, m.addr);
                }
            }
        }
    }

    /// One UDP datagram: to its connection, or a new one (server, Initial packet).
    fn packet(&mut self, pkt: &mut [u8], from: SocketAddr) {
        let idx = if self.server.is_none() {
            0
        } else {
            // Short headers carry no id length: ours are all SERVER_CID_LEN long.
            let Ok(hdr) = quiche::Header::from_slice(pkt, SERVER_CID_LEN) else {
                return;
            };
            match self.by_cid.get(&hdr.dcid) {
                Some(&i) => i,
                None if hdr.ty == quiche::Type::Initial => {
                    // Unique on this socket is enough: a counter, not a secret.
                    self.next_cid += 1;
                    let mut scid = [0u8; SERVER_CID_LEN];
                    scid[..8].copy_from_slice(&self.next_cid.to_be_bytes());
                    let scid = ConnectionId::from_vec(scid.to_vec());
                    let Some((cfg, _, _)) = self.server.as_mut() else {
                        return;
                    };
                    let Ok(q) = quiche::accept(&scid, None, self.local, from, cfg) else {
                        return;
                    };
                    let i = self.add(q, Sink::Server { id: None });
                    // The client addresses its first packets to the id it chose, then to ours.
                    self.by_cid.insert(hdr.dcid.into_owned(), i);
                    self.by_cid.insert(scid, i);
                    i
                }
                None => return,
            }
        };
        if let Some(c) = self.conns.get_mut(idx).and_then(Option::as_mut) {
            let info = quiche::RecvInfo {
                from,
                to: self.local,
            };
            let _ = c.q.recv(pkt, info);
            c.dirty = true;
            c.rx_pkts += 1;
            match self.ack_delay {
                Some(d) if c.rx_pkts < 2 && c.q.is_established() => {
                    c.ack_due.get_or_insert_with(|| Instant::now() + d);
                }
                _ => c.send_now = true,
            }
        }
    }

    fn add(&mut self, q: quiche::Connection, sink: Sink) -> usize {
        self.conns.push(Some(Conn {
            q,
            sink,
            rx: BytesMut::new(),
            tx: std::collections::VecDeque::new(),
            dirty: true,
            send_now: true,
            rx_pkts: 0,
            ack_due: None,
            timeout: None,
        }));
        self.conns.len() - 1
    }

    fn queue(&mut self, (idx, ch, msg): Out) {
        let Some(c) = self.conns.get_mut(idx).and_then(Option::as_mut) else {
            return;
        };
        match ch {
            // Dropped when the queue is full or the connection gone, like quinn's datagrams.
            Channel::Unreliable => drop(c.q.dgram_send(&msg)),
            Channel::Reliable => c.tx.extend(wire::frame(&msg)),
        }
        c.dirty = true;
        c.send_now = true;
    }

    /// Delivers what the dirty connections received.
    fn read_app(&mut self) {
        for (idx, slot) in self.conns.iter_mut().enumerate() {
            let Some(c) = slot.as_mut().filter(|c| c.dirty) else {
                continue;
            };
            for s in c.q.readable() {
                while let Ok((n, _fin)) = c.q.stream_recv(s, &mut self.app) {
                    c.rx.extend_from_slice(&self.app[..n]);
                }
            }
            match &mut c.sink {
                Sink::Server { id } => {
                    let Some((_, router, out)) = self.server.as_ref() else {
                        continue;
                    };
                    if id.is_none() && c.rx.len() >= 4 {
                        let hello = c.rx.split_to(4);
                        let v = u32::from_be_bytes([hello[0], hello[1], hello[2], hello[3]]);
                        let peer = Peer {
                            out: out.clone(),
                            idx,
                        };
                        if router.connect(v, Box::new(peer)) {
                            *id = Some(v);
                        } else {
                            let _ = c.q.close(true, 1, b"bad id");
                        }
                    }
                    if id.is_some() {
                        while let Some(m) = wire::next_frame(&mut c.rx) {
                            router.route(&m);
                        }
                    }
                    while let Ok(n) = c.q.dgram_recv(&mut self.app) {
                        router.route(&Bytes::copy_from_slice(&self.app[..n]));
                    }
                }
                Sink::Client { rec, established } => {
                    if c.q.is_established()
                        && let Some(tx) = established.take()
                    {
                        let _ = tx.send(());
                    }
                    while let Some(m) = wire::next_frame(&mut c.rx) {
                        rec.on_message(&m);
                    }
                    while let Ok(n) = c.q.dgram_recv(&mut self.app) {
                        rec.on_message(&self.app[..n]);
                    }
                }
            }
        }
    }

    /// Hands queued stream bytes to quiche and sends the dirty connections' packets. False
    /// once a client's connection closed.
    async fn flush(&mut self) -> bool {
        for idx in 0..self.conns.len() {
            let Some(c) = self.conns[idx].as_mut().filter(|c| c.dirty) else {
                continue;
            };
            c.dirty = false;
            if !c.send_now {
                // Only received: the ACK waits for data, a second packet or `ack_due`.
                c.timeout = c.q.timeout_instant();
                continue;
            }
            c.send_now = false;
            c.rx_pkts = 0;
            c.ack_due = None;
            if c.q.is_established() {
                while let Some(front) = c.tx.front_mut() {
                    match c.q.stream_send(STREAM, front, false) {
                        Ok(n) if n == front.len() => drop(c.tx.pop_front()),
                        Ok(n) => {
                            bytes::Buf::advance(front, n);
                            break;
                        }
                        Err(_) => break, // No credit yet: retried on the next pass.
                    }
                }
            }
            self.send_packets(idx).await;
            if let Some(c) = self.conns[idx].as_mut() {
                c.timeout = c.q.timeout_instant();
            }
            let closed = self.conns[idx].as_ref().is_some_and(|c| c.q.is_closed());
            if closed {
                if self.server.is_none() {
                    return false;
                }
                self.conns[idx] = None;
                self.by_cid.retain(|_, i| *i != idx);
            }
        }
        true
    }

    /// Sends everything connection `idx` has to send, coalescing equal-size packets to the same
    /// peer into GSO batches (a shorter packet ends a batch).
    async fn send_packets(&mut self, idx: usize) {
        let mut seg = 0;
        let mut dest = self.local;
        loop {
            let Some(c) = self.conns[idx].as_mut() else {
                return;
            };
            // Done, or the connection failed (it then reports closed).
            let Ok((len, info)) = c.q.send(&mut self.pkt) else {
                break;
            };
            let full = seg > 0 && self.batch.len() / seg >= self.max_gso;
            if !self.batch.is_empty() && (len > seg || info.to != dest || full) {
                self.transmit(dest, seg).await;
            }
            if self.batch.is_empty() {
                seg = len;
                dest = info.to;
            }
            self.batch.extend_from_slice(&self.pkt[..len]);
            if len < seg {
                self.transmit(dest, seg).await;
            }
        }
        if !self.batch.is_empty() {
            self.transmit(dest, seg).await;
        }
    }

    async fn transmit(&mut self, dest: SocketAddr, seg: usize) {
        let t = Transmit {
            destination: dest,
            ecn: None,
            contents: &self.batch,
            segment_size: (self.batch.len() > seg).then_some(seg),
            src_ip: None,
        };
        loop {
            match self.socket.try_io(Interest::WRITABLE, || {
                self.state.send((&self.socket).into(), &t)
            }) {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if self.socket.writable().await.is_err() {
                        break;
                    }
                }
                // Sent, or a send error: QUIC treats the packets as lost.
                _ => break,
            }
        }
        self.batch.clear();
    }
}

/// The server's handle on one client: queues messages for the loop.
struct Peer {
    out: mpsc::UnboundedSender<Out>,
    idx: usize,
}

impl Deliver for Peer {
    fn deliver(&self, ch: Channel, msg: Bytes) {
        let _ = self.out.send((self.idx, ch, msg));
    }
}

impl Outbound for Peer {
    fn send(&self, ch: Channel, msg: Bytes) {
        self.deliver(ch, msg);
    }
}

/// Binds one socket and serves every client from one event loop.
pub(crate) fn serve(
    listen: SocketAddr,
    router: &Arc<Router>,
    best: bool,
    ack_delay_ms: u64,
) -> Result<SocketAddr, Error> {
    let mut ep = Endpoint::new(pubsub_net::udp_socket(listen, 8 << 20)?, best, ack_delay_ms)?;
    let addr = ep.local;
    let (tx, rx) = mpsc::unbounded_channel();
    ep.server = Some((config(true)?, router.clone(), tx));
    tokio::spawn(ep.run(rx));
    Ok(addr)
}

/// Client side: one socket and loop per client, like every other transport here.
pub(crate) struct Connector {
    best: bool,
    ack_delay_ms: u64,
}

impl Connector {
    pub(crate) fn new(best: bool, ack_delay_ms: u64) -> Self {
        Self { best, ack_delay_ms }
    }

    pub(crate) async fn connect(
        &self,
        server: SocketAddr,
        id: u32,
        rec: Arc<Recorder>,
    ) -> Result<Arc<dyn Outbound>, Error> {
        let mut ep = Endpoint::new(
            pubsub_net::udp_socket(crate::any_addr(server), 1 << 20)?,
            self.best,
            self.ack_delay_ms,
        )?;
        // Our connection id only has to be unique on our own socket.
        let mut scid = [0u8; 16];
        scid[..4].copy_from_slice(&id.to_be_bytes());
        scid[4..8].copy_from_slice(&std::process::id().to_be_bytes());
        let q = quiche::connect(
            Some("localhost"),
            &ConnectionId::from_ref(&scid),
            ep.local,
            server,
            &mut config(false)?,
        )?;
        let (done, established) = oneshot::channel();
        let idx = ep.add(
            q,
            Sink::Client {
                rec,
                established: Some(done),
            },
        );
        // The hello: the client id, raw, ahead of the first frame (as with quinn); sent once
        // the handshake completes.
        if let Some(c) = ep.conns[idx].as_mut() {
            c.tx.push_back(Bytes::copy_from_slice(&id.to_be_bytes()));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(ep.run(rx));
        established
            .await
            .map_err(|_| format!("QUIC (quiche) connection to {server} failed"))?;
        Ok(Arc::new(Peer { out: tx, idx }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::{Mode, Phase};
    use crate::wire::Header;

    /// A client's messages on both channels come back from a reflecting server, with and
    /// without segmentation offload, with and without an ACK delay.
    #[tokio::test]
    async fn reflects_both_channels() {
        for (best, ack_ms) in [(true, 0), (false, 0), (true, 20)] {
            let router = Arc::new(Router::new(Mode::Reflect, 1));
            let addr = serve("127.0.0.1:0".parse().unwrap(), &router, best, ack_ms).unwrap();
            let phase = Arc::new(Phase::default());
            phase.start_measuring();
            let rec = Arc::new(Recorder::new(Instant::now(), phase));
            let out = Connector::new(best, ack_ms)
                .connect(addr, 0, rec.clone())
                .await
                .unwrap();
            for ch in Channel::ALL {
                let h = Header {
                    channel: ch,
                    sender: 0,
                    seq: 1,
                    sent_us: 0,
                };
                out.send(ch, wire::encode(h, 1000));
            }
            let both = async {
                loop {
                    let c = rec.received.counts().0;
                    if c.unreliable == 1 && c.reliable == 1 {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(5), both)
                .await
                .expect("both messages reflected");
        }
    }
}
