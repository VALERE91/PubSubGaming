//! The YAPS broker as one program for three systems, so only the system differs between
//! runs: on Hermit, as the only process (init) of a Linux VM, or as a normal Linux process.
//! It is the library behind `pubsub-server`.
//!
//! Usage: `broker [broker.toml as hex]`. A VM has no disk: its configuration comes on the
//! kernel command line (hex, as TOML has spaces and quotes), and the certificate is built in.
#[cfg(target_os = "hermit")]
use hermit as _;

const DEFAULT: &str = include_str!("../broker.toml");

/// Decodes the configuration argument.
fn unhex(s: &str) -> Option<String> {
	let digits: Option<Vec<u8>> = s
		.chars()
		.map(|c| c.to_digit(16).and_then(|d| u8::try_from(d).ok()))
		.collect();
	let digits = digits?;
	if digits.len() % 2 != 0 {
		return None;
	}
	String::from_utf8(digits.chunks(2).map(|d| d[0] << 4 | d[1]).collect()).ok()
}

fn main() {
	tracing_subscriber::fmt().with_ansi(false).init();
	let config = match std::env::args().nth(1) {
		Some(hex) => unhex(&hex).expect("the argument must be broker.toml in hex"),
		None => DEFAULT.into(),
	};
	let mut config = pubsub_server::Config::from_toml(&config).expect("broker.toml");
	// In a VM the root is an empty in-memory file system.
	let dir = if cfg!(target_os = "hermit") || std::process::id() == 1 {
		std::path::PathBuf::from("/")
	} else {
		std::env::temp_dir()
	};
	for (name, pem) in [
		("yaps-cert.pem", include_str!("../cert.pem")),
		("yaps-key.pem", include_str!("../key.pem")),
	] {
		std::fs::write(dir.join(name), pem).expect("writing the certificate");
	}
	config.tls.cert = Some(dir.join("yaps-cert.pem"));
	config.tls.key = Some(dir.join("yaps-key.pem"));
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

#[cfg(test)]
mod tests {
	#[test]
	fn unhex_round_trips_a_config() {
		let hex: String = super::DEFAULT.bytes().map(|b| format!("{b:02x}")).collect();
		assert_eq!(super::unhex(&hex).as_deref(), Some(super::DEFAULT));
		assert_eq!(super::unhex("abc"), None);
		assert_eq!(super::unhex("zz"), None);
	}
}
