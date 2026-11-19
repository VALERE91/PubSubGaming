//! A connected, authenticated client. Its outbox and send task come from `pubsub-net`.

use bytes::Bytes;
use pubsub_net::{Data, Outbox};
use pubsub_proto::{ClientId, ErrorCode, Reliability, Role, ServerMessage, TopicAlias};

#[derive(Debug)]
pub(crate) struct Peer {
    pub(crate) id: ClientId,
    pub(crate) role: Role,
    pub(crate) conn: quinn::Connection,
    pub(crate) outbox: Outbox<ServerMessage>,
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

    /// Queues a message published by `from`. Dedicated servers get the publisher id on the
    /// wire. Unreliable values are conflated per (topic, publisher). Disconnects the peer if its
    /// reliable backlog overflows.
    pub(crate) fn send_data(
        &self,
        reliability: Reliability,
        topic: TopicAlias,
        from: ClientId,
        payload: Bytes,
    ) {
        let data = Data {
            topic,
            publisher: (self.role == Role::DedicatedServer).then_some(from),
            key: from.0.into(),
            payload,
        };
        if self.outbox.push_data(reliability, data).is_err() {
            self.close(ErrorCode::SLOW_CONSUMER, "slow consumer");
        }
    }

    pub(crate) fn close(&self, code: ErrorCode, reason: &str) {
        self.conn.close(code.0.into(), reason.as_bytes());
    }
}
