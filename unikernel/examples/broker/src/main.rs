//! The YAPS broker on Hermit: the same library as `pubsub-server` on Linux. There is no disk,
//! so the image holds its configuration, certificate and key.
#[cfg(target_os = "hermit")]
use hermit as _;

const CONFIG: &str = include_str!("../broker.toml");

fn main() {
	tracing_subscriber::fmt().with_ansi(false).init();
	let mut config = pubsub_server::Config::from_toml(CONFIG).expect("broker.toml");
	for (name, pem) in [
		("/cert.pem", include_str!("../cert.pem")),
		("/key.pem", include_str!("../key.pem")),
	] {
		std::fs::write(name, pem).expect("the in-memory file system");
	}
	config.tls.cert = Some("/cert.pem".into());
	config.tls.key = Some("/key.pem".into());
	let threads = config.worker_count();
	tokio::runtime::Builder::new_multi_thread()
		.worker_threads(threads)
		.enable_all()
		.build()
		.expect("runtime")
		.block_on(async {
			let server = pubsub_server::Server::bind(config).expect("bind");
			println!("broker up");
			server.run().await;
		});
}
