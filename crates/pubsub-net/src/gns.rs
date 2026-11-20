//! Valve `GameNetworkingSockets` (GNS) transport, the counterpart of the QUIC send path.
//!
//! GNS carries messages, not streams. Every GNS message starts with a kind byte:
//! - [`CONTROL`]: control frames, reliable, lane 0 (like the QUIC control stream).
//! - [`DATAGRAM`]: a packed datagram (same format as QUIC datagrams), unreliable, lane 1.
//! - [`TOPIC`]: `[topic alias: varint]` then a chunk of that topic's stream bytes (frames, as
//!   on a QUIC topic stream), reliable, on lane `2 + topic % TOPIC_LANES`. Lanes are ordered,
//!   so each topic's chunks arrive in order and the receiver keeps one stream reader per
//!   topic; a stalled topic only blocks the topics sharing its lane.
//!
//! Lanes are off for now ([`LANES`]): GNS 1.6.0 sometimes mis-decodes unreliable messages on
//! a multi-lane connection ("SNP decode unreliable msgnum underflow") and drops it (23 of 90
//! loadgen players with lanes, 0 of 90 without). Everything then shares lane 0: one ordered
//! reliable stream, so a loss stalls every reliable topic, unlike QUIC.
//! - [`END_TOPIC`]: `[topic alias]`, on the topic's lane: the topic stream is finished.

use std::collections::HashMap;
use std::time::Duration;

pub use ::gns;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use gns::sys::ESteamNetworkingConfigValue as Cfg;
use gns::{GnsConfig, GnsConnection, GnsGlobal, GnsLane, GnsSocket, IsReady, SendFlags};
use pubsub_proto::{
    DatagramWriter, DecodeError, EncodeError, Message, TopicAlias, TopicStreamReader,
    put_frame_header, put_stream_header,
};
use tracing::debug;

use crate::{Batch, ControlFrame, Data, Outbox};

/// Control frames.
pub const CONTROL: u8 = 0;
/// A chunk of a reliable topic stream.
pub const TOPIC: u8 = 1;
/// A packed datagram.
pub const DATAGRAM: u8 = 2;
/// End of a reliable topic stream.
pub const END_TOPIC: u8 = 3;

/// Lanes for reliable topics (after the control and datagram lanes).
pub const TOPIC_LANES: u16 = 8;
/// shortcut: off until GNS fixes unreliable messages on multi-lane connections (see the
/// module doc); flip it once the bundled GNS has the fix and rerun the loadgen.
pub const LANES: bool = false;
const CONTROL_LANE: u16 = 0;
const DATAGRAM_LANE: u16 = if LANES { 1 } else { 0 };
/// Reliable bytes GNS may hold unsent before the send loop stops draining the outbox. Past
/// it the outbox fills: `publish` reports it full, and the broker kicks slow consumers, as
/// with QUIC flow control. GNS's own buffer (`SendBufferSize`) stays a hard cap above it.
const MAX_PENDING: u32 = 2 << 20;
/// How often a backed-up send loop checks GNS's queue again.
const PENDING_POLL: Duration = Duration::from_millis(1);
/// GNS refuses messages over 512 KiB: topic bytes are split into chunks of at most this.
const MAX_CHUNK: usize = 256 * 1024;
/// shortcut: fixed datagram size under GNS's default 1300-byte packet (it fragments larger
/// unreliable messages, and losing a fragment loses all); read `MTU_DataSize` if tuned.
const MAX_DATAGRAM: usize = 1100;
/// Bytes available to a packed datagram (after the kind byte).
pub const DATAGRAM_SIZE: usize = MAX_DATAGRAM - 1;

/// Starts GNS (once per process) with settings fit for a broker. Without Steam, connections
/// are encrypted but unauthenticated: anyone on the path can impersonate either side.
///
/// # Errors
/// If GNS fails to start or rejects a setting.
pub fn init() -> Result<&'static GnsGlobal, String> {
    let global = GnsGlobal::get().map_err(|e| format!("starting GNS: {e:?}"))?;
    let u = global.utils();
    for (what, value) in [
        // Defaults cap each connection at 256 KB/s, far below a dedicated server's traffic.
        (Cfg::k_ESteamNetworkingConfig_SendRateMax, 0x1000_0000),
        // Reliable bytes GNS buffers per connection before refusing sends (default 512 KiB).
        (Cfg::k_ESteamNetworkingConfig_SendBufferSize, 16 << 20),
        (Cfg::k_ESteamNetworkingConfig_RecvBufferSize, 16 << 20),
        (Cfg::k_ESteamNetworkingConfig_RecvBufferMessages, 1 << 20),
        // 2 = neither attempt nor require authentication (no certificate without Steam).
        (Cfg::k_ESteamNetworkingConfig_IP_AllowWithoutAuth, 2),
        // The send loop already batches (linger); GNS's own Nagle (5 ms by default) would only
        // delay reliable messages further.
        (Cfg::k_ESteamNetworkingConfig_NagleTime, 0),
    ] {
        u.set_global_config_value(what, GnsConfig::Int32(value))
            .map_err(|e| format!("GNS setting {what:?}: {e:?}"))?;
    }
    Ok(global)
}

/// Microseconds GNS polling threads sleep after an empty pass (0 = busy polling).
static POLL_IDLE_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(200);

/// Sets how long GNS polling threads (broker and clients) sleep after an empty pass. GNS has
/// no wakeup to wait on: a shorter interval cuts receive latency and costs idle CPU; zero
/// polls without sleeping. Default 200 µs.
pub fn set_poll_interval(interval: Duration) {
    let us = u64::try_from(interval.as_micros()).unwrap_or(u64::MAX);
    POLL_IDLE_US.store(us, std::sync::atomic::Ordering::Relaxed);
}

/// The polling interval set by [`set_poll_interval`].
#[must_use]
pub fn poll_interval() -> Duration {
    Duration::from_micros(POLL_IDLE_US.load(std::sync::atomic::Ordering::Relaxed))
}

/// What a polling thread does after an empty pass: sleep for [`poll_interval`], or spin.
pub fn poll_idle() {
    match poll_interval() {
        Duration::ZERO => std::hint::spin_loop(),
        d => std::thread::sleep(d),
    }
}

/// Declares this side's lanes on a new connection: control, datagrams, then the topic lanes.
///
/// # Errors
/// If the connection is gone.
pub fn configure_lanes<S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
) -> Result<(), String> {
    if !LANES {
        return Ok(());
    }
    let lanes = [GnsLane::new(0, 1); 2 + TOPIC_LANES as usize];
    socket
        .configure_connection_lanes(conn, &lanes)
        .map_err(|e| format!("{e:?}"))
}

fn lane(topic: TopicAlias) -> u16 {
    if !LANES {
        return CONTROL_LANE;
    }
    // The modulo keeps the value below TOPIC_LANES, so the cast never truncates.
    #[allow(clippy::cast_possible_truncation)]
    let l = (topic.0 % u32::from(TOPIC_LANES)) as u16;
    2 + l
}

/// GNS application close codes start at 1000.
const APP_MIN: u32 = 1000;

/// Our error code as a GNS end reason.
#[must_use]
pub fn end_reason(code: pubsub_proto::ErrorCode) -> u32 {
    APP_MIN + code.0.min(999)
}

/// Our error code from a GNS end reason, if the application set it.
#[must_use]
pub fn error_code(end_reason: u32) -> Option<pubsub_proto::ErrorCode> {
    (APP_MIN..APP_MIN + 1000)
        .contains(&end_reason)
        .then(|| pubsub_proto::ErrorCode(end_reason - APP_MIN))
}

/// Why GNS refused a send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    /// The connection is gone.
    Gone,
    /// The peer's send buffer is full: it does not keep up (a slow consumer).
    Full,
}

/// Sends one control message right away, outside the send loop (e.g. a reject before close).
///
/// # Errors
/// If GNS refused the send.
pub fn send_control<C: ControlFrame, S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
    msg: &C,
) -> Result<(), SendError> {
    let mut out = Vec::new();
    control_message(&mut out, conn, std::slice::from_ref(msg));
    send(socket, out)
}

/// Drains `outbox` onto a GNS connection until a send fails, and returns why. Same batching
/// as the QUIC [`crate::send_loop`]: wait for work, linger, then send everything in one call.
/// While GNS holds more than `MAX_PENDING` unsent reliable bytes the loop waits, so a slow
/// peer backs up into the outbox, as QUIC flow control does.
pub async fn send_loop<C: ControlFrame, S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
    outbox: &Outbox<C>,
    linger: Duration,
) -> SendError {
    loop {
        outbox.ready().await;
        if linger.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(linger).await;
        }
        loop {
            match socket.get_connection_real_time_status(conn, 0) {
                Ok((s, _)) if s.pending_bytes_reliable() > MAX_PENDING => {
                    tokio::time::sleep(PENDING_POLL).await;
                }
                Ok(_) => break,
                Err(_) => return SendError::Gone,
            }
        }
        // GNS messages are not Send: they are built and handed over without an await between.
        if let Err(e) = flush(socket, conn, outbox.take()) {
            debug!("GNS send loop ended: {e:?}");
            return e;
        }
    }
}

type Out = Vec<gns::GnsNetworkMessage<gns::ToSend>>;

fn flush<C: ControlFrame, S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
    batch: Batch<C>,
) -> Result<(), SendError> {
    let mut out = Vec::new();
    if !batch.control.is_empty() {
        control_message(&mut out, conn, &batch.control);
    }
    datagrams(&mut out, conn, &batch.unreliable);
    topics(&mut out, conn, batch.reliable);
    for topic in batch.finish {
        let mut b = BytesMut::new();
        b.put_u8(END_TOPIC);
        put_stream_header(&mut b, topic);
        push(&mut out, conn, b, SendFlags::RELIABLE, lane(topic));
    }
    send(socket, out)
}

fn send<S: IsReady>(socket: &GnsSocket<S>, out: Out) -> Result<(), SendError> {
    if out.is_empty() {
        return Ok(());
    }
    let mut result = Ok(());
    for outcome in socket.send_messages(out) {
        match outcome {
            gns::SendOutcome::Sent(_) | gns::SendOutcome::Skipped(_) => {}
            gns::SendOutcome::Failed(gns::sys::EResult::k_EResultLimitExceeded, _) => {
                result = Err(SendError::Full);
            }
            gns::SendOutcome::Failed(..) => return Err(SendError::Gone),
        }
    }
    result
}

fn push(out: &mut Out, conn: GnsConnection, bytes: BytesMut, flags: SendFlags, lane: u16) {
    // Only reached on a connection, so GNS is running.
    let Ok(global) = GnsGlobal::get() else { return };
    let utils = global.utils();
    // Vec::from(BytesMut) reuses the buffer: no copy.
    let msg = utils
        .allocate_message(conn, flags, Vec::from(bytes))
        .set_lane(lane);
    out.push(msg);
}

fn control_message<C: ControlFrame>(out: &mut Out, conn: GnsConnection, control: &[C]) {
    let mut b = BytesMut::new();
    b.put_u8(CONTROL);
    for m in control {
        m.encode_frame(&mut b);
    }
    push(out, conn, b, SendFlags::RELIABLE, CONTROL_LANE);
}

fn datagrams(out: &mut Out, conn: GnsConnection, data: &[Data]) {
    let mut w = DatagramWriter::new(DATAGRAM_SIZE);
    let emit = |out: &mut Out, d: Bytes| {
        let mut b = BytesMut::with_capacity(1 + d.len());
        b.put_u8(DATAGRAM);
        b.put_slice(&d);
        push(
            out,
            conn,
            b,
            SendFlags::UNRELIABLE | SendFlags::NO_NAGLE,
            DATAGRAM_LANE,
        );
    };
    for d in data {
        match w.push(d.topic, d.publisher, &d.payload) {
            Ok(true) => {}
            Ok(false) => {
                emit(out, w.take().unwrap_or_default());
                let _ = w.push(d.topic, d.publisher, &d.payload);
            }
            Err(EncodeError::PayloadTooLarge { len, max }) => {
                debug!(len, max, "dropping oversized datagram payload");
            }
        }
    }
    if let Some(d) = w.take() {
        emit(out, d);
    }
}

fn topics(out: &mut Out, conn: GnsConnection, reliable: Vec<Data>) {
    // One stream of frames per topic, in arrival order, then cut into chunks.
    let mut order: Vec<TopicAlias> = Vec::new();
    let mut streams: HashMap<TopicAlias, BytesMut> = HashMap::new();
    for d in reliable {
        let s = streams.entry(d.topic).or_insert_with(|| {
            order.push(d.topic);
            BytesMut::new()
        });
        put_frame_header(s, d.publisher, d.payload.len());
        s.put_slice(&d.payload);
    }
    for topic in order {
        let Some(mut s) = streams.remove(&topic) else {
            continue;
        };
        while !s.is_empty() {
            let chunk = s.split_to(s.len().min(MAX_CHUNK));
            let mut b = BytesMut::with_capacity(chunk.len() + 6);
            b.put_u8(TOPIC);
            put_stream_header(&mut b, topic);
            b.put_slice(&chunk);
            push(out, conn, b, SendFlags::RELIABLE, lane(topic));
        }
    }
}

/// A GNS poll group for client connections: one receive call covers all of them, instead of
/// one per connection (which contends on GNS's locks and stalls a process holding hundreds of
/// connections). gns-rs only offers poll groups to listen sockets, hence the raw calls.
#[derive(Debug)]
pub struct PollGroup(gns::sys::HSteamNetPollGroup);

// Raw GNS calls. Handles are plain integers that GNS validates; a stale one makes the call fail,
// it is never dereferenced by us.
#[allow(unsafe_code)]
impl PollGroup {
    /// Creates a poll group. `_global` proves GNS is running.
    #[must_use]
    pub fn new(_global: &'static GnsGlobal) -> Option<Self> {
        // SAFETY: GNS is initialized (GnsGlobal exists); the call takes no pointers.
        let group =
            unsafe { gns::sys::SteamAPI_ISteamNetworkingSockets_CreatePollGroup(sockets()) };
        (group != gns::sys::k_HSteamNetPollGroup_Invalid).then_some(Self(group))
    }

    /// Moves a connection into the group (its pending messages follow, in order). False if the
    /// connection is gone.
    #[allow(clippy::must_use_candidate)] // callers may ignore a gone connection
    pub fn add(&self, conn: GnsConnection) -> bool {
        set_group(conn, self.0)
    }

    /// Takes a connection out of the group: GNS keeps its messages until it is added back.
    #[allow(clippy::must_use_candidate)]
    pub fn remove(&self, conn: GnsConnection) -> bool {
        set_group(conn, gns::sys::k_HSteamNetPollGroup_Invalid)
    }

    /// Hands up to `N` received messages to `f`, then releases them. Returns how many.
    pub fn receive<const N: usize>(&self, mut f: impl FnMut(GnsConnection, &[u8])) -> usize {
        let mut msgs = [std::ptr::null_mut::<gns::sys::SteamNetworkingMessage_t>(); N];
        let max = i32::try_from(N).unwrap_or(i32::MAX);
        // SAFETY: `msgs` has room for `max` pointers; GNS fills the first `n`.
        let n = unsafe {
            gns::sys::SteamAPI_ISteamNetworkingSockets_ReceiveMessagesOnPollGroup(
                sockets(),
                self.0,
                msgs.as_mut_ptr(),
                max,
            )
        };
        let n = usize::try_from(n).unwrap_or(0).min(N);
        for &m in &msgs[..n] {
            // SAFETY: GNS returned `n` valid messages that we own until released below; the
            // payload is `m_cbSize` bytes at `m_pData` (null only when empty).
            unsafe {
                let msg = &*m;
                let len = usize::try_from(msg.m_cbSize).unwrap_or(0);
                let payload = if len == 0 || msg.m_pData.is_null() {
                    &[][..]
                } else {
                    std::slice::from_raw_parts(msg.m_pData.cast::<u8>(), len)
                };
                f(GnsConnection::from_raw(msg.m_conn), payload);
                gns::sys::SteamAPI_SteamNetworkingMessage_t_Release(m);
            }
        }
        n
    }
}

#[allow(unsafe_code)]
impl Drop for PollGroup {
    fn drop(&mut self) {
        // SAFETY: plain handle, validated by GNS.
        unsafe {
            gns::sys::SteamAPI_ISteamNetworkingSockets_DestroyPollGroup(sockets(), self.0);
        }
    }
}

#[allow(unsafe_code)]
fn set_group(conn: GnsConnection, group: gns::sys::HSteamNetPollGroup) -> bool {
    // SAFETY: plain handles, validated by GNS.
    unsafe {
        gns::sys::SteamAPI_ISteamNetworkingSockets_SetConnectionPollGroup(
            sockets(),
            raw(conn),
            group,
        )
    }
}

#[allow(unsafe_code)]
fn sockets() -> *mut gns::sys::ISteamNetworkingSockets {
    // SAFETY: returns the global interface pointer; callers hold a GnsGlobal, so GNS is up.
    unsafe { gns::sys::SteamAPI_SteamNetworkingSockets_v009() }
}

#[allow(unsafe_code)]
fn raw(conn: GnsConnection) -> gns::sys::HSteamNetConnection {
    // SAFETY: GnsConnection is #[repr(transparent)] over HSteamNetConnection; gns-rs has a
    // from_raw constructor but no getter.
    unsafe { std::mem::transmute::<GnsConnection, gns::sys::HSteamNetConnection>(conn) }
}

/// One decoded GNS message.
#[derive(Debug)]
pub enum Received {
    /// Bytes of the control stream (whole frames from our senders).
    Control(Bytes),
    /// A packed datagram.
    Datagram(Bytes),
    /// Topic messages completed by this chunk (possibly none).
    Topic(Vec<Message>),
}

/// Reassembles topic streams from [`TOPIC`] chunks.
#[derive(Debug)]
pub struct Receiver {
    topics: HashMap<TopicAlias, TopicStreamReader>,
    max_payload_len: usize,
    with_publisher: bool,
}

impl Receiver {
    /// See [`TopicStreamReader::new`] for the arguments.
    #[must_use]
    pub fn new(max_payload_len: usize, with_publisher: bool) -> Self {
        Self {
            topics: HashMap::new(),
            max_payload_len,
            with_publisher,
        }
    }

    /// Decodes one GNS message.
    ///
    /// # Errors
    /// If the message is empty, of an unknown kind, or carries a malformed topic stream.
    pub fn feed(&mut self, mut msg: Bytes) -> Result<Received, DecodeError> {
        if msg.is_empty() {
            return Err(DecodeError::UnexpectedEnd);
        }
        let kind = msg.get_u8();
        match kind {
            CONTROL => Ok(Received::Control(msg)),
            DATAGRAM => Ok(Received::Datagram(msg)),
            TOPIC | END_TOPIC => {
                // The chunk repeats the stream header: a new reader consumes it, an existing
                // one gets only the bytes after it.
                let mut body = msg.clone();
                let alias = pubsub_proto::varint::get(&mut body)?;
                let topic = u32::try_from(alias).map(TopicAlias).map_err(|_| {
                    DecodeError::InvalidValue {
                        what: "topic alias",
                        value: alias,
                    }
                })?;
                if kind == END_TOPIC {
                    self.topics.remove(&topic);
                    return Ok(Received::Topic(Vec::new()));
                }
                let reader = match self.topics.entry(topic) {
                    std::collections::hash_map::Entry::Occupied(e) => {
                        let r = e.into_mut();
                        r.push(&body);
                        r
                    }
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let r = e.insert(TopicStreamReader::new(
                            self.max_payload_len,
                            self.with_publisher,
                        ));
                        r.push(&msg);
                        r
                    }
                };
                let mut out = Vec::new();
                while let Some(m) = reader.next_message()? {
                    out.push(m);
                }
                Ok(Received::Topic(out))
            }
            _ => Err(DecodeError::InvalidValue {
                what: "GNS message kind",
                value: kind.into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(kind: u8, topic: u32, body: &[u8]) -> Bytes {
        let mut b = BytesMut::new();
        b.put_u8(kind);
        put_stream_header(&mut b, TopicAlias(topic));
        b.put_slice(body);
        b.freeze()
    }

    #[test]
    fn topic_stream_survives_chunking_and_end() {
        let mut frames = BytesMut::new();
        for p in [&b"hello"[..], b"world"] {
            put_frame_header(&mut frames, None, p.len());
            frames.put_slice(p);
        }
        let (a, b) = frames.split_at(3);
        let mut r = Receiver::new(1024, false);
        let Received::Topic(m) = r.feed(chunk(TOPIC, 7, a)).unwrap() else {
            panic!()
        };
        assert_eq!(m.len(), 0);
        let Received::Topic(m) = r.feed(chunk(TOPIC, 7, b)).unwrap() else {
            panic!()
        };
        let got: Vec<_> = m.iter().map(|m| (m.topic, m.payload.clone())).collect();
        assert_eq!(
            got,
            [
                (TopicAlias(7), Bytes::from_static(b"hello")),
                (TopicAlias(7), Bytes::from_static(b"world"))
            ]
        );
        // After END_TOPIC a new chunk starts a fresh stream.
        r.feed(chunk(END_TOPIC, 7, b"")).unwrap();
        assert!(r.topics.is_empty());
        assert!(r.feed(Bytes::new()).is_err());
        assert!(r.feed(Bytes::from_static(&[9])).is_err());
    }

    #[test]
    fn end_reasons_round_trip() {
        let c = pubsub_proto::ErrorCode::SLOW_CONSUMER;
        assert_eq!(error_code(end_reason(c)), Some(c));
        assert_eq!(error_code(5008), None);
    }
}
