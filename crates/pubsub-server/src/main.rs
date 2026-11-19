//! Gaming PubSub broker: accepts QUIC connections and routes topic messages between peers.

fn main() {
    println!("pubsub-server {}", env!("CARGO_PKG_VERSION"));
}

#[cfg(test)]
mod tests {
    #[test]
    fn main_runs() {
        super::main();
    }
}
