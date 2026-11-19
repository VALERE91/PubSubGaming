//! Topic shards: each task owns the topics with `alias % N == shard`, so the data path takes no
//! lock. A shard's channel is the inbox of its topics. Publishing fans the payload out to every
//! subscriber's outbox as a ref-counted `Bytes` (no copy).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use pubsub_proto::{ClientId, Reliability, Role, ServerMessage, TopicAlias, TopicName};
use tokio::sync::mpsc;
use tracing::trace;

use crate::metrics::Metrics;
use crate::peer::Peer;

/// Commands a shard executes, in order.
#[derive(Debug)]
pub(crate) enum ShardCmd {
    Create {
        topic: TopicAlias,
        name: TopicName,
        reliability: Reliability,
    },
    Delete {
        topic: TopicAlias,
    },
    Publish {
        topic: TopicAlias,
        /// Channel the message arrived on; must match the topic's reliability.
        channel: Reliability,
        from: ClientId,
        role: Role,
        payload: Bytes,
    },
    Subscribe {
        topic: TopicAlias,
        peer: Arc<Peer>,
    },
    Unsubscribe {
        topic: TopicAlias,
        client: ClientId,
    },
    RemoveClient {
        client: ClientId,
    },
}

/// Senders to every shard.
#[derive(Debug, Clone)]
pub(crate) struct Shards(Vec<mpsc::Sender<ShardCmd>>);

impl Shards {
    /// Spawns `n` shard tasks with `capacity`-deep inboxes.
    pub(crate) fn spawn(n: usize, capacity: usize, metrics: &Arc<Metrics>) -> Self {
        Self(
            (0..n)
                .map(|_| {
                    let (tx, rx) = mpsc::channel(capacity);
                    tokio::spawn(run(rx, metrics.clone()));
                    tx
                })
                .collect(),
        )
    }

    pub(crate) fn of(&self, topic: TopicAlias) -> &mpsc::Sender<ShardCmd> {
        // u32 -> usize is lossless on every supported target.
        &self.0[topic.0 as usize % self.0.len()]
    }

    /// Sends to the shard owning `topic`, waiting if its inbox is full.
    pub(crate) async fn send(&self, topic: TopicAlias, cmd: ShardCmd) {
        // Shards only stop when the runtime shuts down.
        let _ = self.of(topic).send(cmd).await;
    }

    pub(crate) async fn remove_client(&self, client: ClientId) {
        for s in &self.0 {
            let _ = s.send(ShardCmd::RemoveClient { client }).await;
        }
    }
}

#[derive(Debug)]
struct Topic {
    name: TopicName,
    reliability: Reliability,
    subscribers: HashMap<ClientId, Arc<Peer>>,
    /// Last published value and its publisher, delivered to new subscribers.
    retained: Option<(ClientId, Bytes)>,
}

#[derive(Debug)]
struct Shard {
    metrics: Arc<Metrics>,
    topics: HashMap<TopicAlias, Topic>,
    /// Reverse index so a disconnect costs O(its subscriptions), not O(topics).
    by_client: HashMap<ClientId, HashSet<TopicAlias>>,
}

async fn run(mut rx: mpsc::Receiver<ShardCmd>, metrics: Arc<Metrics>) {
    let mut shard = Shard {
        metrics,
        topics: HashMap::new(),
        by_client: HashMap::new(),
    };
    let mut cmds = Vec::with_capacity(256);
    while rx.recv_many(&mut cmds, 256).await > 0 {
        for cmd in cmds.drain(..) {
            shard.handle(cmd);
        }
    }
}

impl Shard {
    fn handle(&mut self, cmd: ShardCmd) {
        match cmd {
            ShardCmd::Create {
                topic,
                name,
                reliability,
            } => {
                self.topics.entry(topic).or_insert(Topic {
                    name,
                    reliability,
                    subscribers: HashMap::new(),
                    retained: None,
                });
            }
            ShardCmd::Delete { topic } => {
                let Some(t) = self.topics.remove(&topic) else {
                    return;
                };
                for (c, peer) in t.subscribers {
                    if let Some(s) = self.by_client.get_mut(&c) {
                        s.remove(&topic);
                    }
                    lost(&peer, topic, t.reliability);
                }
            }
            ShardCmd::Publish {
                topic,
                channel,
                from,
                role,
                payload,
            } => self.publish(topic, channel, from, role, payload),
            ShardCmd::Subscribe { topic, peer } => {
                let Some(t) = self.topics.get_mut(&topic) else {
                    return;
                };
                if t.subscribers.contains_key(&peer.id) {
                    return;
                }
                peer.outbox.push_control(ServerMessage::TopicDiscovered {
                    topic,
                    name: t.name.clone(),
                    reliability: t.reliability,
                });
                if let Some((publisher, payload)) = &t.retained
                    && *publisher != peer.id
                    && peer.send_data(t.reliability, topic, *publisher, payload.clone())
                {
                    Metrics::add(&self.metrics.kicks, 1);
                }
                self.by_client.entry(peer.id).or_default().insert(topic);
                t.subscribers.insert(peer.id, peer);
            }
            ShardCmd::Unsubscribe { topic, client } => {
                if let Some(t) = self.topics.get_mut(&topic)
                    && let Some(peer) = t.subscribers.remove(&client)
                {
                    if let Some(s) = self.by_client.get_mut(&client) {
                        s.remove(&topic);
                    }
                    lost(&peer, topic, t.reliability);
                }
            }
            ShardCmd::RemoveClient { client } => {
                for topic in self.by_client.remove(&client).unwrap_or_default() {
                    if let Some(t) = self.topics.get_mut(&topic) {
                        t.subscribers.remove(&client);
                    }
                }
            }
        }
    }

    fn publish(
        &mut self,
        topic: TopicAlias,
        channel: Reliability,
        from: ClientId,
        role: Role,
        payload: Bytes,
    ) {
        let m = &self.metrics;
        let Some(t) = self.topics.get_mut(&topic) else {
            trace!(topic = topic.0, "publish to unknown topic dropped");
            return Metrics::add(&m.dropped, 1);
        };
        if t.reliability != channel {
            trace!(topic = topic.0, "publish on the wrong channel dropped");
            return Metrics::add(&m.dropped, 1);
        }
        // Players may only publish to topics they are subscribed to.
        if role == Role::Player && !t.subscribers.contains_key(&from) {
            trace!(
                topic = topic.0,
                client = from.0,
                "unsubscribed player publish dropped"
            );
            return Metrics::add(&m.dropped, 1);
        }
        let (mut sent, mut kicks) = (0, 0);
        for (id, peer) in &t.subscribers {
            if *id != from {
                sent += 1;
                kicks += u64::from(peer.send_data(t.reliability, topic, from, payload.clone()));
            }
        }
        Metrics::add(&m.msgs_out, sent);
        Metrics::add(&m.kicks, kicks);
        t.retained = Some((from, payload));
    }
}

fn lost(peer: &Peer, topic: TopicAlias, reliability: Reliability) {
    peer.outbox.push_control(ServerMessage::TopicLost { topic });
    if reliability == Reliability::Reliable {
        peer.outbox.finish_topic(topic);
    }
}
