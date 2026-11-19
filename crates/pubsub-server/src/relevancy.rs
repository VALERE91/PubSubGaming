//! Drives the sans-IO relevancy engine from one task: applies position updates (latest wins),
//! explicit player subscriptions and topic lifecycle, ticks at the configured rate, and turns
//! subscription changes into shard commands.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use pubsub_proto::{ClientId, Entity, LatestWins, PositionUpdate, TopicAlias, WorldPlacement};
use pubsub_relevancy::{Change, ChangeKind, Relevancy};
use tokio::sync::mpsc;
use tracing::debug;

use crate::server::State;
use crate::shard::ShardCmd;

/// Control commands (reliable, low rate).
#[derive(Debug, Clone, Copy)]
pub(crate) enum RelCmd {
    AddPlayer(ClientId),
    RemoveClient(ClientId),
    WorldTopic(TopicAlias, WorldPlacement),
    RemoveTopic(TopicAlias),
    Clear(ClientId),
    Subscribe(ClientId, TopicAlias),
    Unsubscribe(ClientId, TopicAlias),
}

/// A position update received on a dedicated server's datagrams (droppable).
#[derive(Debug)]
pub(crate) struct PosCmd {
    pub(crate) sender: ClientId,
    pub(crate) update: PositionUpdate,
}

struct Driver {
    engine: Relevancy,
    latest: LatestWins,
    players: HashSet<ClientId>,
    world_topics: HashSet<TopicAlias>,
    changes: Vec<Change>,
}

pub(crate) async fn run(
    state: Arc<State>,
    engine: Relevancy,
    tick: Duration,
    mut ctrl: mpsc::UnboundedReceiver<RelCmd>,
    mut pos: mpsc::Receiver<PosCmd>,
) {
    let mut d = Driver {
        engine,
        latest: LatestWins::default(),
        players: HashSet::new(),
        world_topics: HashSet::new(),
        changes: Vec::new(),
    };
    let mut interval = tokio::time::interval(tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            cmd = ctrl.recv() => match cmd {
                Some(cmd) => d.control(cmd),
                None => return,
            },
            Some(p) = pos.recv() => d.position(&p),
            _ = interval.tick() => d.engine.tick(&mut d.changes),
        }
        if !d.changes.is_empty() {
            apply(&state, &mut d.changes).await;
        }
    }
}

impl Driver {
    fn control(&mut self, cmd: RelCmd) {
        match cmd {
            RelCmd::AddPlayer(c) => {
                self.players.insert(c);
            }
            RelCmd::RemoveClient(c) => {
                self.players.remove(&c);
                self.latest.forget(Entity::Client(c));
                self.engine.remove_client(c);
            }
            RelCmd::WorldTopic(t, p) => {
                self.world_topics.insert(t);
                self.engine.upsert_topic(t, p);
            }
            RelCmd::RemoveTopic(t) => {
                self.world_topics.remove(&t);
                self.latest.forget(Entity::Topic(t));
                self.engine.remove_topic(t);
            }
            RelCmd::Clear(c) => self.engine.clear_position(c),
            RelCmd::Subscribe(c, t) => self.changes.extend(self.engine.subscribe(c, t)),
            RelCmd::Unsubscribe(c, t) => self.changes.extend(self.engine.unsubscribe(c, t)),
        }
    }

    fn position(&mut self, p: &PosCmd) {
        let known = match p.update.entity() {
            Entity::Client(c) => self.players.contains(&c),
            Entity::Topic(t) => self.world_topics.contains(&t),
        };
        if !known {
            debug!(sender = p.sender.0, entity = ?p.update.entity(), "position for unknown entity dropped");
            return;
        }
        if !self.latest.accept(p.sender, &p.update) {
            return;
        }
        match p.update {
            PositionUpdate::Client {
                client, position, ..
            } => self.engine.set_position(client, position),
            PositionUpdate::Topic {
                topic, placement, ..
            } => self.engine.upsert_topic(topic, placement),
        }
    }
}

async fn apply(state: &State, changes: &mut Vec<Change>) {
    for ch in changes.drain(..) {
        let cmd = match ch.kind {
            ChangeKind::Discovered => {
                let Some(peer) = state.peer(ch.client) else {
                    continue;
                };
                ShardCmd::Subscribe {
                    topic: ch.topic,
                    peer,
                }
            }
            ChangeKind::Lost => ShardCmd::Unsubscribe {
                topic: ch.topic,
                client: ch.client,
            },
        };
        state.shards.send(ch.topic, cmd).await;
    }
}
