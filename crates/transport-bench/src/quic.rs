//! QUIC (quinn): unreliable messages as DATAGRAM frames (RFC 9221), reliable ones on one
//! bidirectional stream per client, framed like TCP. Tuned as in the CoG study: BBR, a 15 ms
//! initial RTT, a small datagram send buffer. The `best` profile adds what quinn supports
//! beyond that (segmentation offload, sharded sockets on Linux).
//!
//! The client checks the server's handshake signature but not its certificate chain: the
//! handshake costs the same CPU as a verified one without distributing certificates.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use tokio::sync::mpsc;

use crate::app::{Deliver, Outbound, Recorder, Router};
use crate::wire::{self, Channel};

const ALPN: &[u8] = b"transport-bench";
/// Initial RTT estimate (quinn's default is 333 ms), so losses are detected quickly.
const INITIAL_RTT: Duration = Duration::from_millis(15);
/// Datagrams queued before quinn drops the oldest: small, so stale state is not sent late.
const DATAGRAM_SEND_BUFFER: usize = 64 * 1024;

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn transport(gso: bool) -> Arc<quinn::TransportConfig> {
    let mut t = quinn::TransportConfig::default();
    t.congestion_controller_factory(Arc::new(quinn::congestion::BbrConfig::default()))
        .initial_rtt(INITIAL_RTT)
        .datagram_send_buffer_size(DATAGRAM_SEND_BUFFER)
        .datagram_receive_buffer_size(Some(1 << 20))
        .max_concurrent_uni_streams(0u8.into())
        .max_concurrent_bidi_streams(1u8.into())
        .keep_alive_interval(Some(Duration::from_secs(1)))
        .enable_segmentation_offload(gso);
    Arc::new(t)
}

/// Writes queued messages on a stream, batching whatever is queued.
fn writer(mut send: quinn::SendStream) -> mpsc::UnboundedSender<Bytes> {
    let (tx, mut rx) = mpsc::unbounded_channel::<Bytes>();
    tokio::spawn(async move {
        let mut chunks = Vec::new();
        while let Some(m) = rx.recv().await {
            chunks.clear();
            chunks.extend(wire::frame(&m));
            while let Ok(m) = rx.try_recv() {
                chunks.extend(wire::frame(&m));
            }
            if send.write_all_chunks(&mut chunks).await.is_err() {
                return;
            }
        }
    });
    tx
}

/// Reads one connection's datagrams and stream frames.
fn readers(
    conn: &quinn::Connection,
    mut recv: quinn::RecvStream,
    on: Arc<dyn Fn(Bytes) + Send + Sync>,
) {
    let (c, o) = (conn.clone(), on.clone());
    tokio::spawn(async move {
        while let Ok(d) = c.read_datagram().await {
            o(d);
        }
    });
    tokio::spawn(async move {
        let mut buf = BytesMut::new();
        loop {
            while let Some(m) = wire::next_frame(&mut buf) {
                on(m);
            }
            buf.reserve(64 * 1024);
            match tokio::io::AsyncReadExt::read_buf(&mut recv, &mut buf).await {
                Ok(n) if n > 0 => {}
                _ => return,
            }
        }
    });
}

struct Peer {
    conn: quinn::Connection,
    stream: mpsc::UnboundedSender<Bytes>,
}

impl Deliver for Peer {
    fn deliver(&self, ch: Channel, msg: Bytes) {
        match ch {
            // Fails only if the connection is gone or the datagram too large.
            Channel::Unreliable => drop(self.conn.send_datagram(msg)),
            Channel::Reliable => drop(self.stream.send(msg)),
        }
    }
}

impl Outbound for Peer {
    fn send(&self, ch: Channel, msg: Bytes) {
        self.deliver(ch, msg);
    }
}

/// Binds the endpoints (several sharded sockets with `best` on Linux) and accepts clients.
pub(crate) fn serve(
    listen: SocketAddr,
    router: &Arc<Router>,
    best: bool,
    threads: usize,
) -> Result<SocketAddr, crate::Error> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
    let key = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let mut tls = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key.into())?;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let mut server = quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
    server.transport_config(transport(best));
    // One socket per I/O thread with `best` (Linux sharding), one otherwise.
    let sockets = if best { threads.clamp(1, 8) } else { 1 };
    let endpoints = pubsub_net::server_endpoints(listen, 8 << 20, server, sockets)?;
    let addr = endpoints[0].local_addr()?;
    for endpoint in endpoints {
        let router = router.clone();
        tokio::spawn(async move {
            while let Some(incoming) = endpoint.accept().await {
                let router = router.clone();
                tokio::spawn(async move {
                    let Ok(conn) = incoming.await else { return };
                    let Ok((send, mut recv)) = conn.accept_bi().await else {
                        return;
                    };
                    let mut hello = [0u8; 4];
                    if recv.read_exact(&mut hello).await.is_err() {
                        return;
                    }
                    let peer = Peer {
                        conn: conn.clone(),
                        stream: writer(send),
                    };
                    if !router.connect(u32::from_be_bytes(hello), Box::new(peer)) {
                        return conn.close(1u8.into(), b"bad id");
                    }
                    let r = router.clone();
                    readers(&conn, recv, Arc::new(move |m| r.route(&m)));
                });
            }
        });
    }
    Ok(addr)
}

/// Accepts any certificate, but checks that the server signed the handshake with its key.
#[derive(Debug)]
struct AnyCert(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// Client side: one endpoint (socket) per client, like every other transport here.
pub(crate) struct Connector {
    config: quinn::ClientConfig,
}

impl Connector {
    pub(crate) fn new(best: bool) -> Result<Self, crate::Error> {
        let p = provider();
        let mut tls = rustls::ClientConfig::builder_with_provider(p.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AnyCert(p)))
            .with_no_client_auth();
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
        config.transport_config(transport(best));
        Ok(Self { config })
    }

    pub(crate) async fn connect(
        &self,
        server: SocketAddr,
        id: u32,
        rec: Arc<Recorder>,
    ) -> Result<Arc<dyn Outbound>, crate::Error> {
        let endpoint = pubsub_net::endpoint(crate::any_addr(server), 1 << 20, None)?;
        let conn = endpoint
            .connect_with(self.config.clone(), server, "localhost")?
            .await?;
        let (mut send, recv) = conn.open_bi().await?;
        send.write_all(&id.to_be_bytes()).await?;
        readers(&conn, recv, Arc::new(move |m: Bytes| rec.on_message(&m)));
        Ok(Arc::new(Client {
            peer: Peer {
                conn,
                stream: writer(send),
            },
            _endpoint: endpoint,
        }))
    }
}

struct Client {
    peer: Peer,
    // Keeps the socket open for the connection's lifetime.
    _endpoint: quinn::Endpoint,
}

impl Outbound for Client {
    fn send(&self, ch: Channel, msg: Bytes) {
        self.peer.send(ch, msg);
    }
}
