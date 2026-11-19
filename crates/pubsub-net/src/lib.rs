//! QUIC plumbing shared by the broker and the client library: a per-connection outbox and the
//! send task that drains it.
//!
//! Producers push from any task without blocking. One send task per connection drains the
//! whole outbox in a single pass: control frames, packed datagrams, and one batched write per
//! reliable topic stream (payloads are never copied).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::{Bytes, BytesMut};
use pubsub_proto::{
    ClientId, ClientMessage, DatagramWriter, EncodeError, Reliability, ServerMessage, TopicAlias,
    put_frame_header, put_stream_header,
};
use tokio::sync::Notify;
use tracing::{debug, info};

/// Binds a UDP socket with kernel buffers as close to `buffer_bytes` as the OS allows.
/// Default buffers (under 1 MiB) overflow under load and the losses throttle QUIC congestion
/// control. Some systems refuse sizes above their cap instead of clamping, so the size is
/// halved until accepted.
///
/// # Errors
/// If the socket cannot be created or bound.
pub fn udp_socket(addr: SocketAddr, buffer_bytes: usize) -> std::io::Result<std::net::UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    for set in [Socket::set_recv_buffer_size, Socket::set_send_buffer_size] {
        let mut size = buffer_bytes;
        while size >= 64 * 1024 && set(&socket, size).is_err() {
            size /= 2;
        }
    }
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

/// A quinn endpoint on a [`udp_socket`], as a server (`Some` config) or client-only (`None`).
///
/// # Errors
/// If the socket cannot be bound. Must be called inside a tokio runtime.
pub fn endpoint(
    addr: SocketAddr,
    buffer_bytes: usize,
    server: Option<quinn::ServerConfig>,
) -> std::io::Result<quinn::Endpoint> {
    let socket = udp_socket(addr, buffer_bytes)?;
    // quinn-udp silently falls back to one datagram per syscall where the OS or NIC refuses
    // segmentation offload (common in VMs and containers): say what this host granted.
    if let Ok(s) = quinn_udp::UdpSocketState::new((&socket).into()) {
        let (gso, gro) = (s.max_gso_segments(), s.gro_segments());
        if server.is_some() {
            info!(
                gso,
                gro,
                "UDP offload: datagrams per send syscall (gso), per receive buffer (gro); 1 = none"
            );
        } else {
            debug!(
                gso,
                gro,
                "UDP offload: datagrams per send syscall (gso), per receive buffer (gro); 1 = none"
            );
        }
    }
    quinn::Endpoint::new(
        quinn::EndpointConfig::default(),
        server,
        socket,
        Arc::new(quinn::TokioRuntime),
    )
}

/// A control message that can be written as a frame on the control stream.
pub trait ControlFrame {
    /// Appends the frame to `buf`.
    fn encode_frame(&self, buf: &mut BytesMut);
}

impl ControlFrame for ServerMessage {
    fn encode_frame(&self, buf: &mut BytesMut) {
        self.encode(buf);
    }
}

impl ControlFrame for ClientMessage {
    fn encode_frame(&self, buf: &mut BytesMut) {
        self.encode(buf);
    }
}

/// One topic message to send.
#[derive(Debug, Clone)]
pub struct Data {
    /// Topic alias (or [`TopicAlias::POSITIONS`]).
    pub topic: TopicAlias,
    /// Publisher id written on the wire (only toward dedicated servers).
    pub publisher: Option<ClientId>,
    /// Unreliable messages with the same `(topic, key)` replace each other while queued
    /// (e.g. key = publisher id on the broker, entity on position updates).
    pub key: u64,
    /// Payload, sent without copying on streams.
    pub payload: Bytes,
}

/// Everything queued since the last drain.
#[derive(Debug)]
pub struct Batch<C> {
    /// Control messages, in order.
    pub control: Vec<C>,
    /// Unreliable messages, latest per `(topic, key)`.
    pub unreliable: Vec<Data>,
    /// Reliable messages, in order.
    pub reliable: Vec<Data>,
    /// Reliable topic streams to close after the messages above.
    pub finish: Vec<TopicAlias>,
}

impl<C> Default for Batch<C> {
    fn default() -> Self {
        Self {
            control: Vec::new(),
            unreliable: Vec::new(),
            reliable: Vec::new(),
            finish: Vec::new(),
        }
    }
}

/// The reliable backlog would exceed the byte limit; the message was not queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Overflow;

#[derive(Debug)]
struct State<C> {
    batch: Batch<C>,
    latest: HashMap<(TopicAlias, u64), usize>,
    reliable_bytes: usize,
}

/// Pending output for one connection.
#[derive(Debug)]
pub struct Outbox<C> {
    state: Mutex<State<C>>,
    notify: Notify,
    max_reliable_bytes: usize,
}

impl<C> Outbox<C> {
    /// An outbox refusing reliable messages beyond `max_reliable_bytes` queued.
    #[must_use]
    pub fn new(max_reliable_bytes: usize) -> Self {
        Self {
            state: Mutex::new(State {
                batch: Batch::default(),
                latest: HashMap::new(),
                reliable_bytes: 0,
            }),
            notify: Notify::new(),
            max_reliable_bytes,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<C>> {
        // Every critical section leaves the state consistent, so a poisoned lock is usable.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues a control message.
    pub fn push_control(&self, msg: C) {
        self.lock().batch.control.push(msg);
        self.notify.notify_one();
    }

    /// Queues a topic message.
    ///
    /// # Errors
    /// [`Overflow`] if a reliable message would exceed the byte limit (it is not queued).
    pub fn push_data(&self, reliability: Reliability, data: Data) -> Result<(), Overflow> {
        let mut s = self.lock();
        match reliability {
            Reliability::Unreliable => {
                let key = (data.topic, data.key);
                if let Some(&i) = s.latest.get(&key) {
                    s.batch.unreliable[i] = data;
                } else {
                    let i = s.batch.unreliable.len();
                    s.latest.insert(key, i);
                    s.batch.unreliable.push(data);
                }
            }
            Reliability::Reliable => {
                let bytes = s.reliable_bytes + data.payload.len();
                if bytes > self.max_reliable_bytes {
                    return Err(Overflow);
                }
                s.reliable_bytes = bytes;
                s.batch.reliable.push(data);
            }
        }
        drop(s);
        self.notify.notify_one();
        Ok(())
    }

    /// Asks the send task to close a reliable topic stream after what is already queued.
    pub fn finish_topic(&self, topic: TopicAlias) {
        self.lock().batch.finish.push(topic);
        self.notify.notify_one();
    }

    /// Takes everything queued. Reliable bytes are released here: once taken they are bounded
    /// by QUIC flow control instead.
    pub fn take(&self) -> Batch<C> {
        let mut s = self.lock();
        s.latest.clear();
        s.reliable_bytes = 0;
        std::mem::take(&mut s.batch)
    }

    /// Waits until something is queued (returns at once if a push happened since the last wait).
    pub async fn ready(&self) {
        self.notify.notified().await;
    }
}

/// Drains `outbox` onto `conn` until the connection ends or a write fails.
///
/// After a wakeup the task waits `linger` (or yields once if zero) before draining, so
/// messages produced in the same instant by different tasks (e.g. one tick fanned out by
/// several shards) leave in the same packets. Fewer, fuller packets is what makes the send
/// path cheap: each packet costs a system call.
pub async fn send_loop<C: ControlFrame>(
    conn: quinn::Connection,
    outbox: &Outbox<C>,
    mut control: quinn::SendStream,
    linger: std::time::Duration,
) {
    let mut streams: HashMap<TopicAlias, quinn::SendStream> = HashMap::new();
    let mut buf = BytesMut::new();
    loop {
        tokio::select! {
            () = outbox.ready() => {}
            _ = conn.closed() => return,
        }
        if linger.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(linger).await;
        }
        let batch = outbox.take();
        if let Err(e) = flush(&conn, batch, &mut control, &mut streams, &mut buf).await {
            debug!("send loop ended: {e}");
            return;
        }
    }
}

async fn flush<C: ControlFrame>(
    conn: &quinn::Connection,
    batch: Batch<C>,
    control: &mut quinn::SendStream,
    streams: &mut HashMap<TopicAlias, quinn::SendStream>,
    buf: &mut BytesMut,
) -> Result<(), quinn::WriteError> {
    if !batch.control.is_empty() {
        for m in &batch.control {
            m.encode_frame(buf);
        }
        control.write_all(&buf.split()).await?;
    }

    if !batch.unreliable.is_empty() {
        send_datagrams(conn, &batch.unreliable);
    }

    // One write per topic, in arrival order within each topic. Headers are zero-copy slices of
    // one buffer; payloads are the publisher's buffers.
    // shortcut: topics are written one after another, so a topic stalled on its stream window
    // delays the others; spawn per-topic writers if that shows up under load.
    let mut order: Vec<TopicAlias> = Vec::new();
    let mut chunks: HashMap<TopicAlias, Vec<Bytes>> = HashMap::new();
    for d in batch.reliable {
        let c = chunks.entry(d.topic).or_insert_with(|| {
            order.push(d.topic);
            Vec::new()
        });
        put_frame_header(buf, d.publisher, d.payload.len());
        c.push(buf.split().freeze());
        c.push(d.payload);
    }
    for topic in order {
        let mut c = chunks.remove(&topic).unwrap_or_default();
        if let std::collections::hash_map::Entry::Vacant(e) = streams.entry(topic) {
            let s = conn
                .open_uni()
                .await
                .map_err(quinn::WriteError::ConnectionLost)?;
            put_stream_header(buf, topic);
            c.insert(0, buf.split().freeze());
            e.insert(s);
        }
        let Some(stream) = streams.get_mut(&topic) else {
            continue;
        };
        if let Err(e) = stream.write_all_chunks(&mut c).await {
            match e {
                quinn::WriteError::ConnectionLost(_) => return Err(e),
                // The peer stopped this topic stream: drop it, the next message reopens one.
                _ => {
                    streams.remove(&topic);
                }
            }
        }
    }

    for topic in batch.finish {
        if let Some(mut s) = streams.remove(&topic) {
            let _ = s.finish();
        }
    }
    Ok(())
}

fn send_datagrams(conn: &quinn::Connection, data: &[Data]) {
    let Some(max) = conn.max_datagram_size() else {
        debug!("peer does not accept datagrams");
        return;
    };
    let mut w = DatagramWriter::new(max);
    let send = |d: Bytes| {
        // Only fails if the connection is gone or datagrams are disabled: nothing to recover.
        let _ = conn.send_datagram(d);
    };
    for d in data {
        match w.push(d.topic, d.publisher, &d.payload) {
            Ok(true) => {}
            Ok(false) => {
                send(w.take().unwrap_or_default());
                // Fits in an empty datagram: push() only says no when the current one is full.
                let _ = w.push(d.topic, d.publisher, &d.payload);
            }
            Err(EncodeError::PayloadTooLarge { len, max }) => {
                debug!(len, max, "dropping oversized datagram payload");
            }
        }
    }
    if let Some(d) = w.take() {
        send(d);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(topic: u32, key: u64, payload: &'static [u8]) -> Data {
        Data {
            topic: TopicAlias(topic),
            publisher: None,
            key,
            payload: Bytes::from_static(payload),
        }
    }

    #[test]
    fn udp_socket_gets_bigger_buffers() {
        let s = udp_socket("127.0.0.1:0".parse().unwrap(), 4 << 20).unwrap();
        let s = socket2::Socket::from(s);
        // Whatever the OS cap, we end up well above the usual sub-megabyte default.
        assert!(s.recv_buffer_size().unwrap() >= 1 << 20);
    }

    #[test]
    fn unreliable_conflates_per_topic_and_key() {
        let o = Outbox::<ServerMessage>::new(100);
        for d in [
            data(1, 1, b"a"),
            data(1, 2, b"b"),
            data(1, 1, b"c"),
            data(2, 1, b"d"),
        ] {
            o.push_data(Reliability::Unreliable, d).unwrap();
        }
        let got: Vec<_> = o
            .take()
            .unreliable
            .iter()
            .map(|d| d.payload.clone())
            .collect();
        assert_eq!(got, [&b"c"[..], b"b", b"d"]);
        assert!(o.take().unreliable.is_empty());
    }

    #[test]
    fn reliable_keeps_order_and_refuses_past_limit() {
        let o = Outbox::<ServerMessage>::new(4);
        o.push_data(Reliability::Reliable, data(1, 0, b"ab"))
            .unwrap();
        o.push_data(Reliability::Reliable, data(1, 0, b"cd"))
            .unwrap();
        assert_eq!(
            o.push_data(Reliability::Reliable, data(1, 0, b"e")),
            Err(Overflow)
        );
        let b = o.take();
        assert_eq!(b.reliable.len(), 2, "refused message was not queued");
        // Taking releases the budget.
        o.push_data(Reliability::Reliable, data(1, 0, b"abcd"))
            .unwrap();
    }
}
