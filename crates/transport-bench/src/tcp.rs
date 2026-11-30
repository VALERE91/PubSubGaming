//! TCP with `TCP_NODELAY` and length-prefixed frames. `single`: both channels share one
//! connection (maximum head-of-line blocking, as engines using TCP alone do). `dual`: one
//! connection per channel, which isolates the channels from each other but not from losses
//! within each.
//!
//! A connection starts with a hello: `[client id: u32][channel: u8]` (2 = both channels).
//!
//! [`Tune`] applies thin-stream linear timeouts to every socket, on both sides (each side sends,
//! so each side retransmits). The rest of the tuned TCP profile is set per network namespace by
//! the bench scripts, since an unprivileged process may not pick BBR itself: the namespace's
//! default congestion controller and its route's minimum retransmission timeout (`rto_min`).
//! The report records the controller the namespace used ([`congestion_control`]).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::app::{Deliver, Outbound, Recorder, Router};
use crate::wire::{self, Channel};

const BOTH: u8 = 2;

/// Per-socket TCP settings; the default changes nothing.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Tune {
    /// `TCP_THIN_LINEAR_TIMEOUTS`: linear instead of exponential RTO backoff on thin streams.
    pub(crate) thin: bool,
}

impl Tune {
    fn apply(self, s: &TcpStream) -> std::io::Result<()> {
        if !self.thin {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            socket2::SockRef::from(s).set_tcp_thin_linear_timeouts(true)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = s;
            Err(std::io::Error::other("--tcp-thin is Linux only"))
        }
    }
}

/// The congestion controller new TCP sockets get in this network namespace (Linux).
pub(crate) fn congestion_control() -> Option<String> {
    std::fs::read_to_string("/proc/sys/net/ipv4/tcp_congestion_control")
        .ok()
        .map(|s| s.trim().to_owned())
}

/// Writes queued frames, batching whatever is queued into one write.
fn writer(mut w: OwnedWriteHalf) -> mpsc::UnboundedSender<Bytes> {
    let (tx, mut rx) = mpsc::unbounded_channel::<Bytes>();
    tokio::spawn(async move {
        let mut buf = BytesMut::new();
        while let Some(m) = rx.recv().await {
            buf.clear();
            let mut push = |m: &Bytes| {
                for part in wire::frame(m) {
                    buf.extend_from_slice(&part);
                }
            };
            push(&m);
            while let Ok(m) = rx.try_recv() {
                push(&m);
            }
            if w.write_all(&buf).await.is_err() {
                return;
            }
        }
    });
    tx
}

/// Reads frames until the connection ends.
async fn read_frames(mut r: OwnedReadHalf, mut buf: BytesMut, mut on: impl FnMut(Bytes)) {
    loop {
        while let Some(m) = wire::next_frame(&mut buf) {
            on(m);
        }
        buf.reserve(64 * 1024);
        match r.read_buf(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

/// A client's writers: one shared, or one per channel.
struct ToClient([mpsc::UnboundedSender<Bytes>; 2]);

impl Deliver for ToClient {
    fn deliver(&self, ch: Channel, msg: Bytes) {
        let _ = self.0[ch.index()].send(msg);
    }
}

type Pending = Mutex<HashMap<u32, [Option<mpsc::UnboundedSender<Bytes>>; 2]>>;

pub(crate) async fn serve(
    listen: SocketAddr,
    router: Arc<Router>,
    tune: Tune,
) -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind(listen).await?;
    let addr = listener.local_addr()?;
    let pending: Arc<Pending> = Arc::default();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (router, pending) = (router.clone(), pending.clone());
            if let Err(e) = tune.apply(&stream) {
                eprintln!("tcp tuning refused ({tune:?}): {e}");
                continue;
            }
            tokio::spawn(async move {
                let _ = stream.set_nodelay(true);
                let (mut r, w) = stream.into_split();
                let mut hello = [0u8; 5];
                if r.read_exact(&mut hello).await.is_err() {
                    return;
                }
                let id = u32::from_be_bytes([hello[0], hello[1], hello[2], hello[3]]);
                let tx = writer(w);
                match hello[4] {
                    BOTH => {
                        router.connect(id, Box::new(ToClient([tx.clone(), tx])));
                    }
                    ch @ (0 | 1) => {
                        let mut p = pending.lock().unwrap_or_else(PoisonError::into_inner);
                        let slots = p.entry(id).or_default();
                        slots[usize::from(ch)] = Some(tx);
                        if let [Some(u), Some(r)] = slots {
                            let d = ToClient([u.clone(), r.clone()]);
                            p.remove(&id);
                            router.connect(id, Box::new(d));
                        }
                    }
                    _ => return,
                }
                read_frames(r, BytesMut::new(), |m| router.route(&m)).await;
            });
        }
    });
    Ok(addr)
}

struct ToServer([mpsc::UnboundedSender<Bytes>; 2]);

impl Outbound for ToServer {
    fn send(&self, ch: Channel, msg: Bytes) {
        let _ = self.0[ch.index()].send(msg);
    }
}

async fn open(
    server: SocketAddr,
    id: u32,
    ch: u8,
    rec: Arc<Recorder>,
    tune: Tune,
) -> std::io::Result<mpsc::UnboundedSender<Bytes>> {
    let stream = TcpStream::connect(server).await?;
    stream.set_nodelay(true)?;
    tune.apply(&stream)?;
    let (r, mut w) = stream.into_split();
    let mut hello = id.to_be_bytes().to_vec();
    hello.push(ch);
    w.write_all(&hello).await?;
    tokio::spawn(read_frames(r, BytesMut::new(), move |m| rec.on_message(&m)));
    Ok(writer(w))
}

pub(crate) async fn connect(
    server: SocketAddr,
    id: u32,
    dual: bool,
    rec: Arc<Recorder>,
    tune: Tune,
) -> std::io::Result<Arc<dyn Outbound>> {
    let writers = if dual {
        [
            open(server, id, 0, rec.clone(), tune).await?,
            open(server, id, 1, rec, tune).await?,
        ]
    } else {
        let tx = open(server, id, BOTH, rec, tune).await?;
        [tx.clone(), tx]
    };
    Ok(Arc::new(ToServer(writers)))
}
