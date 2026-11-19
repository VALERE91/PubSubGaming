//! A connected client and its outbox. Shards and control handlers push into the outbox from
//! any task; one send task per peer drains it in a single pass and writes everything out:
//! control frames, packed datagrams, and one batched write per reliable topic stream.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use bytes::{Bytes, BytesMut};
use pubsub_proto::{
    ClientId, DatagramWriter, EncodeError, ErrorCode, Reliability, Role, ServerMessage, TopicAlias,
    put_frame_header, put_stream_header,
};
use tokio::sync::Notify;
use tracing::debug;

/// One topic message queued for a peer.
#[derive(Debug, Clone)]
pub(crate) struct Data {
    pub(crate) topic: TopicAlias,
    pub(crate) publisher: ClientId,
    pub(crate) payload: Bytes,
}

/// Everything queued since the last drain.
#[derive(Debug, Default)]
pub(crate) struct Batch {
    pub(crate) control: Vec<ServerMessage>,
    pub(crate) unreliable: Vec<Data>,
    pub(crate) reliable: Vec<Data>,
    pub(crate) finish: Vec<TopicAlias>,
}

/// The reliable backlog exceeded the per-client byte limit.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Overflow;

#[derive(Debug, Default)]
struct OutboxState {
    batch: Batch,
    /// Index into `batch.unreliable` per (topic, publisher): only the latest value is kept.
    latest: HashMap<(TopicAlias, ClientId), usize>,
    reliable_bytes: usize,
    overflowed: bool,
}

/// Pending output for one peer. Pure data structure: no I/O.
#[derive(Debug)]
pub(crate) struct Outbox {
    state: Mutex<OutboxState>,
    notify: Notify,
    max_reliable_bytes: usize,
}

impl Outbox {
    pub(crate) fn new(max_reliable_bytes: usize) -> Self {
        Self {
            state: Mutex::default(),
            notify: Notify::new(),
            max_reliable_bytes,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, OutboxState> {
        // The state stays consistent at every await-free step, so a poisoned lock is usable.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn push_control(&self, msg: ServerMessage) {
        self.lock().batch.control.push(msg);
        self.notify.notify_one();
    }

    /// Queues a message. Unreliable messages replace any undelivered one with the same topic and
    /// publisher (state semantics); reliable ones queue in order up to the byte limit.
    pub(crate) fn push_data(&self, reliability: Reliability, data: Data) -> Result<(), Overflow> {
        let mut s = self.lock();
        if s.overflowed {
            return Err(Overflow);
        }
        match reliability {
            Reliability::Unreliable => {
                let key = (data.topic, data.publisher);
                if let Some(&i) = s.latest.get(&key) {
                    s.batch.unreliable[i] = data;
                } else {
                    let i = s.batch.unreliable.len();
                    s.latest.insert(key, i);
                    s.batch.unreliable.push(data);
                }
            }
            Reliability::Reliable => {
                s.reliable_bytes += data.payload.len();
                if s.reliable_bytes > self.max_reliable_bytes {
                    s.overflowed = true;
                    return Err(Overflow);
                }
                s.batch.reliable.push(data);
            }
        }
        drop(s);
        self.notify.notify_one();
        Ok(())
    }

    /// Asks the send task to close a reliable topic stream after what is already queued.
    pub(crate) fn finish_topic(&self, topic: TopicAlias) {
        self.lock().batch.finish.push(topic);
        self.notify.notify_one();
    }

    /// Takes everything queued. Reliable bytes are released here: once taken, they are bounded
    /// by QUIC flow control instead.
    pub(crate) fn take(&self) -> Batch {
        let mut s = self.lock();
        s.latest.clear();
        s.reliable_bytes = 0;
        std::mem::take(&mut s.batch)
    }

    /// Waits until something is queued (returns at once if a push happened since the last wait).
    pub(crate) async fn ready(&self) {
        self.notify.notified().await;
    }
}

/// A connected, authenticated client.
#[derive(Debug)]
pub(crate) struct Peer {
    pub(crate) id: ClientId,
    pub(crate) role: Role,
    pub(crate) conn: quinn::Connection,
    pub(crate) outbox: Outbox,
}

impl Peer {
    pub(crate) fn new(id: ClientId, role: Role, conn: quinn::Connection, max_bytes: usize) -> Self {
        Self {
            id,
            role,
            conn,
            outbox: Outbox::new(max_bytes),
        }
    }

    /// Queues a topic message; disconnects the peer if its reliable backlog overflows.
    pub(crate) fn send_data(&self, reliability: Reliability, data: Data) {
        if self.outbox.push_data(reliability, data).is_err() {
            self.close(ErrorCode::SLOW_CONSUMER, "slow consumer");
        }
    }

    pub(crate) fn close(&self, code: ErrorCode, reason: &str) {
        self.conn.close(code.0.into(), reason.as_bytes());
    }
}

/// Drains the peer's outbox until the connection ends.
pub(crate) async fn send_loop(peer: std::sync::Arc<Peer>, mut control: quinn::SendStream) {
    let mut streams: HashMap<TopicAlias, quinn::SendStream> = HashMap::new();
    let mut buf = BytesMut::new();
    loop {
        tokio::select! {
            () = peer.outbox.ready() => {}
            _ = peer.conn.closed() => return,
        }
        let batch = peer.outbox.take();
        if let Err(e) = flush(&peer, batch, &mut control, &mut streams, &mut buf).await {
            debug!(client = peer.id.0, "send loop ended: {e}");
            return;
        }
    }
}

async fn flush(
    peer: &Peer,
    batch: Batch,
    control: &mut quinn::SendStream,
    streams: &mut HashMap<TopicAlias, quinn::SendStream>,
    buf: &mut BytesMut,
) -> Result<(), quinn::WriteError> {
    let with_publisher = peer.role == Role::DedicatedServer;
    let publisher = |d: &Data| with_publisher.then_some(d.publisher);

    if !batch.control.is_empty() {
        for m in &batch.control {
            m.encode(buf);
        }
        control.write_all(&buf.split()).await?;
    }

    if !batch.unreliable.is_empty() {
        send_datagrams(peer, &batch.unreliable, publisher);
    }

    // One write per topic, in arrival order within each topic. Headers are zero-copy slices of
    // one buffer; payloads are the publisher's buffers, never copied.
    // shortcut: topics are written one after another, so a topic stalled on its stream window
    // delays the others; spawn per-topic writers if that shows up under load.
    let mut order: Vec<TopicAlias> = Vec::new();
    let mut chunks: HashMap<TopicAlias, Vec<Bytes>> = HashMap::new();
    for d in batch.reliable {
        let c = chunks.entry(d.topic).or_insert_with(|| {
            order.push(d.topic);
            Vec::new()
        });
        put_frame_header(buf, publisher(&d), d.payload.len());
        c.push(buf.split().freeze());
        c.push(d.payload);
    }
    for topic in order {
        let mut c = chunks.remove(&topic).unwrap_or_default();
        if let std::collections::hash_map::Entry::Vacant(e) = streams.entry(topic) {
            let s = peer
                .conn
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

fn send_datagrams(peer: &Peer, data: &[Data], publisher: impl Fn(&Data) -> Option<ClientId>) {
    let Some(max) = peer.conn.max_datagram_size() else {
        debug!(client = peer.id.0, "peer does not accept datagrams");
        return;
    };
    let mut w = DatagramWriter::new(max);
    let send = |d: Bytes| {
        // Only fails if the connection is gone or datagrams are disabled: nothing to recover.
        let _ = peer.conn.send_datagram(d);
    };
    for d in data {
        match w.push(d.topic, publisher(d), &d.payload) {
            Ok(true) => {}
            Ok(false) => {
                send(w.take().unwrap_or_default());
                // Fits in an empty datagram: push() only says no when the current one is full.
                let _ = w.push(d.topic, publisher(d), &d.payload);
            }
            Err(EncodeError::PayloadTooLarge { len, max }) => {
                debug!(
                    client = peer.id.0,
                    len, max, "dropping oversized datagram payload"
                );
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

    fn data(topic: u32, publisher: u32, payload: &'static [u8]) -> Data {
        Data {
            topic: TopicAlias(topic),
            publisher: ClientId(publisher),
            payload: Bytes::from_static(payload),
        }
    }

    #[test]
    fn unreliable_conflates_per_topic_and_publisher() {
        let o = Outbox::new(100);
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
    fn reliable_keeps_order_and_overflows_past_limit() {
        let o = Outbox::new(4);
        o.push_data(Reliability::Reliable, data(1, 1, b"ab"))
            .unwrap();
        o.push_data(Reliability::Reliable, data(1, 1, b"cd"))
            .unwrap();
        assert_eq!(o.take().reliable.len(), 2);
        // Taking releases the budget.
        o.push_data(Reliability::Reliable, data(1, 1, b"abcd"))
            .unwrap();
        assert_eq!(
            o.push_data(Reliability::Reliable, data(1, 1, b"e")),
            Err(Overflow)
        );
        // Once overflowed, the peer is being kicked: everything is refused.
        assert_eq!(
            o.push_data(Reliability::Unreliable, data(1, 1, b"e")),
            Err(Overflow)
        );
    }
}
