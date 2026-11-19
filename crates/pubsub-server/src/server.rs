//! Shared broker state and the accept loop.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use pubsub_proto::{ClientId, Limits, Role, ServerMessage};
use pubsub_relevancy::Relevancy;
use rustls::pki_types::CertificateDer;
use tokio::sync::{Mutex, mpsc};
use tracing::{Instrument, info, info_span};

use crate::metrics::Metrics;
use crate::peer::Peer;
use crate::registry::Registry;
use crate::relevancy::{PosCmd, RelCmd};
use crate::shard::Shards;
use crate::{Config, Error, connection};

const SHARD_INBOX: usize = 64 * 1024;
const POSITION_INBOX: usize = 64 * 1024;

/// State shared by every connection task.
#[derive(Debug)]
pub(crate) struct State {
    pub(crate) config: Config,
    pub(crate) limits: Limits,
    /// Async mutex: registry changes and the shard commands they cause are sent under it, so
    /// shards see creates, deletes and subscriptions in a consistent order.
    pub(crate) registry: Mutex<Registry>,
    peers: RwLock<HashMap<ClientId, Arc<Peer>>>,
    pub(crate) shards: Shards,
    pub(crate) relevancy: mpsc::UnboundedSender<RelCmd>,
    pub(crate) positions: mpsc::Sender<PosCmd>,
    pub(crate) metrics: Arc<Metrics>,
    last_client: AtomicU32,
}

impl State {
    pub(crate) fn peer(&self, id: ClientId) -> Option<Arc<Peer>> {
        self.peers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    /// Registers a peer and sends presence: the new peer to every dedicated server, and (if the
    /// new peer is a dedicated server) a snapshot of everyone already connected. Done under the
    /// write lock so no join or leave slips between the snapshot and the live events.
    pub(crate) fn add_peer(&self, peer: Arc<Peer>) {
        let mut peers = self.peers.write().unwrap_or_else(PoisonError::into_inner);
        let joined = ServerMessage::ClientConnected {
            client: peer.id,
            role: peer.role,
        };
        for other in peers.values() {
            if other.role == Role::DedicatedServer {
                other.outbox.push_control(joined.clone());
            }
            if peer.role == Role::DedicatedServer {
                peer.outbox.push_control(ServerMessage::ClientConnected {
                    client: other.id,
                    role: other.role,
                });
            }
        }
        peers.insert(peer.id, peer);
    }

    pub(crate) fn remove_peer(&self, id: ClientId) {
        let mut peers = self.peers.write().unwrap_or_else(PoisonError::into_inner);
        if peers.remove(&id).is_none() {
            return;
        }
        let left = ServerMessage::ClientDisconnected { client: id };
        for other in peers.values().filter(|p| p.role == Role::DedicatedServer) {
            other.outbox.push_control(left.clone());
        }
    }

    /// Next client id, never 0.
    // shortcut: ids wrap after 2^32 connections and could collide with a still-connected
    // client after that; track live ids if a broker ever lives that long.
    pub(crate) fn next_client(&self) -> ClientId {
        loop {
            let id = self
                .last_client
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
            if id != 0 {
                return ClientId(id);
            }
        }
    }

    /// Token check. Dedicated servers must present a configured token; players are open for now.
    pub(crate) fn authorize(&self, role: Role, token: &[u8]) -> bool {
        match role {
            Role::Player => true,
            Role::DedicatedServer => self
                .config
                .server_tokens
                .iter()
                .fold(false, |ok, t| ok | ct_eq(t.as_bytes(), token)),
        }
    }
}

/// Constant-time comparison (for equal lengths; the length itself is not secret).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// A bound, running broker.
#[derive(Debug)]
pub struct Server {
    endpoint: quinn::Endpoint,
    state: Arc<State>,
    certificate: CertificateDer<'static>,
    /// Runs quinn's socket I/O (endpoint and connection drivers) on a few threads, apart from
    /// the shards and connection tasks. Many threads sending on one UDP socket contend in the
    /// kernel: on macOS, 16 threads cost 10x the CPU of 2 for the same traffic, and latency
    /// rose from ~7 ms to ~70 ms.
    io: Option<tokio::runtime::Runtime>,
}

impl Drop for Server {
    fn drop(&mut self) {
        // Dropping a runtime blocks, which panics inside async code; let it wind down instead.
        if let Some(io) = self.io.take() {
            io.shutdown_background();
        }
    }
}

impl Server {
    /// Binds the UDP socket and starts the shard and relevancy tasks. Must be called inside a
    /// tokio runtime.
    ///
    /// # Errors
    /// If the certificate cannot be loaded, the relevancy config is invalid, or the socket
    /// cannot be bound.
    pub fn bind(config: Config) -> Result<Self, Error> {
        let (server_config, certificate) = crate::tls::server_config(&config)?;
        let engine = Relevancy::new(pubsub_relevancy::Config {
            cell_size: config.relevancy.cell_size,
            hysteresis: config.relevancy.hysteresis,
        })?;
        let io = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.io_threads.max(1))
            .thread_name("pubsub-io")
            .enable_all()
            .build()?;
        let endpoint = {
            // quinn spawns its drivers on the runtime current at creation.
            let _io = io.enter();
            pubsub_net::endpoint(
                config.listen,
                config.socket_buffer_bytes,
                Some(server_config),
            )?
        };
        let (rel_tx, rel_rx) = mpsc::unbounded_channel();
        let (pos_tx, pos_rx) = mpsc::channel(POSITION_INBOX);
        let tick = config.tick();
        let metrics = Arc::new(Metrics::default());
        if config.metrics_interval_secs > 0 {
            let every = std::time::Duration::from_secs(config.metrics_interval_secs);
            tokio::spawn(crate::metrics::log(metrics.clone(), every));
        }
        let state = Arc::new(State {
            limits: config.limits(),
            shards: Shards::spawn(config.shard_count(), SHARD_INBOX, &metrics),
            metrics,
            config,
            registry: Mutex::new(Registry::new()),
            peers: RwLock::default(),
            relevancy: rel_tx,
            positions: pos_tx,
            last_client: AtomicU32::new(0),
        });
        tokio::spawn(crate::relevancy::run(
            state.clone(),
            engine,
            tick,
            rel_rx,
            pos_rx,
        ));
        Ok(Self {
            endpoint,
            state,
            certificate,
            io: Some(io),
        })
    }

    /// The bound address (useful with port 0).
    ///
    /// # Errors
    /// If the socket address cannot be read.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.endpoint.local_addr()
    }

    /// The leaf certificate, for clients to pin (dev certificates).
    #[must_use]
    pub fn certificate(&self) -> &CertificateDer<'static> {
        &self.certificate
    }

    /// The QUIC endpoint, e.g. to `close()` it for shutdown.
    #[must_use]
    pub fn endpoint(&self) -> &quinn::Endpoint {
        &self.endpoint
    }

    /// Accepts connections until the endpoint is closed. Keep the `Server` alive until the
    /// endpoint is idle: dropping it stops the I/O runtime.
    pub async fn run(&self) {
        info!(addr = ?self.endpoint.local_addr().ok(), "listening");
        while let Some(incoming) = self.endpoint.accept().await {
            if self.endpoint.open_connections() >= self.state.config.max_connections {
                incoming.refuse();
                continue;
            }
            let state = self.state.clone();
            let span = info_span!("conn", remote = %incoming.remote_address());
            tokio::spawn(connection::handle(state, incoming).instrument(span));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ct_eq;

    #[test]
    fn constant_time_eq() {
        assert!(ct_eq(b"secret", b"secret"));
        assert!(!ct_eq(b"secret", b"secreT"));
        assert!(!ct_eq(b"secret", b"secret!"));
        assert!(ct_eq(b"", b""));
    }
}
