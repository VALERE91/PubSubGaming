//! QUIC echo: a server on Hermit, a client on the host. The client's idle phase only
//! survives if the server's timers fire without traffic (keep-alives).
#[cfg(target_os = "hermit")]
use hermit as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

const CERT: &[u8] = include_bytes!("../cert.der");
const KEY: &[u8] = include_bytes!("../key.der");

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
	Arc::new(rustls::crypto::ring::default_provider())
}

fn transport(keep_alive: Option<Duration>) -> Arc<quinn::TransportConfig> {
	let mut t = quinn::TransportConfig::default();
	t.keep_alive_interval(keep_alive)
		.max_idle_timeout(Some(Duration::from_secs(4).try_into().unwrap()));
	Arc::new(t)
}

async fn server() {
	let key = rustls::pki_types::PrivatePkcs8KeyDer::from(KEY.to_vec());
	let tls = rustls::ServerConfig::builder_with_provider(provider())
		.with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
		.with_no_client_auth()
		.with_single_cert(vec![CERT.to_vec().into()], key.into()).unwrap();
	let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap();
	let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
	config.transport_config(transport(Some(Duration::from_secs(1))));
	let endpoint = quinn::Endpoint::server(config, "0.0.0.0:9975".parse().unwrap()).unwrap();
	println!("quic echo up");
	while let Some(incoming) = endpoint.accept().await {
		tokio::spawn(async move {
			let conn = match incoming.await { Ok(c) => c, Err(e) => return println!("handshake: {e}") };
			println!("connected {}", conn.remote_address());
			loop {
				match conn.read_datagram().await {
					Ok(d) => { let _ = conn.send_datagram(d); }
					Err(e) => return println!("closed: {e}"),
				}
			}
		});
	}
}

async fn client(addr: std::net::SocketAddr) {
	let mut roots = rustls::RootCertStore::empty();
	roots.add(CERT.to_vec().into()).unwrap();
	let tls = rustls::ClientConfig::builder_with_provider(provider())
		.with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
		.with_root_certificates(roots).with_no_client_auth();
	let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
	let mut config = quinn::ClientConfig::new(Arc::new(crypto));
	config.transport_config(transport(None));
	let mut endpoint = quinn::Endpoint::client("0.0.0.0:0".parse().unwrap()).unwrap();
	endpoint.set_default_client_config(config);
	let conn = endpoint.connect(addr, "localhost").unwrap().await.expect("connect");
	println!("client connected");
	for phase in ["before idle", "after 12 s idle"] {
		let (mut got, mut worst) = (0, Duration::ZERO);
		for i in 0..100u32 {
			let t = Instant::now();
			conn.send_datagram(bytes::Bytes::copy_from_slice(&i.to_le_bytes())).unwrap();
			if let Ok(Ok(d)) = tokio::time::timeout(Duration::from_millis(500), conn.read_datagram()).await {
				got += u32::from(d[..] == i.to_le_bytes());
				worst = worst.max(t.elapsed());
			}
		}
		println!("{phase}: {got}/100 echoed, worst {worst:?}");
		if phase == "before idle" { tokio::time::sleep(Duration::from_secs(12)).await; }
	}
	conn.close(0u8.into(), b"done");
	endpoint.wait_idle().await;
}

#[tokio::main]
async fn main() {
	match std::env::args().nth(1).filter(|_| !cfg!(target_os = "hermit")) {
		Some(a) => client(a.parse().unwrap()).await,
		None => server().await,
	}
}
