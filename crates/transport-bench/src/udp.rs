//! Raw UDP: the floor. Both channels are plain datagrams (no reliability, ordering or
//! congestion control), as in the CoG study's baseline. The server learns each client's
//! address from its first datagram.

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use tokio::net::UdpSocket;

use crate::app::{Deliver, Outbound, Recorder, Router};
use crate::wire::{self, Channel};

const MAX_DATAGRAM: usize = 65_536;

fn bind(addr: SocketAddr, buffer: usize) -> std::io::Result<UdpSocket> {
    let s = pubsub_net::udp_socket(addr, buffer)?;
    s.set_nonblocking(true)?;
    UdpSocket::from_std(s)
}

struct ToClient {
    socket: Arc<UdpSocket>,
    addr: SocketAddr,
}

impl Deliver for ToClient {
    fn deliver(&self, _ch: Channel, msg: Bytes) {
        // Dropped if the socket buffer is full: UDP semantics.
        let _ = self.socket.try_send_to(&msg, self.addr);
    }
}

/// Binds and serves until the process ends.
pub(crate) fn serve(listen: SocketAddr, router: Arc<Router>) -> std::io::Result<SocketAddr> {
    let socket = Arc::new(bind(listen, 8 << 20)?);
    let addr = socket.local_addr()?;
    tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_DATAGRAM];
        let mut known = std::collections::HashSet::new();
        while let Ok((n, from)) = socket.recv_from(&mut buf).await {
            let msg = Bytes::copy_from_slice(&buf[..n]);
            if let Some(h) = wire::decode(&msg)
                && known.insert(h.sender)
            {
                router.connect(
                    h.sender,
                    Box::new(ToClient {
                        socket: socket.clone(),
                        addr: from,
                    }),
                );
            }
            router.route(&msg);
        }
    });
    Ok(addr)
}

struct ToServer(Arc<UdpSocket>);

impl Outbound for ToServer {
    fn send(&self, _ch: Channel, msg: Bytes) {
        let _ = self.0.try_send(&msg);
    }
}

/// One socket per client, connected to the server.
pub(crate) async fn connect(
    server: SocketAddr,
    rec: Arc<Recorder>,
) -> std::io::Result<Arc<dyn Outbound>> {
    let socket = Arc::new(bind(crate::any_addr(server), 1 << 20)?);
    socket.connect(server).await?;
    let s = socket.clone();
    tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_DATAGRAM];
        while let Ok(n) = s.recv(&mut buf).await {
            rec.on_message(&buf[..n]);
        }
    });
    Ok(Arc::new(ToServer(socket)))
}
