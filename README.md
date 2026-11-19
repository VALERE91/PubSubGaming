# pubsub

A PubSub broker for games, built on QUIC ([quinn](https://github.com/quinn-rs/quinn)).

- Each topic is either reliable (QUIC uni stream) or unreliable (QUIC datagram).
- Clients register as **players** or **dedicated servers**.
- A built-in relevancy service subscribes players to world-based topics by squared distance.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.

## Running

```sh
# Broker with a self-signed localhost certificate written for clients to pin.
cargo run --release -p pubsub-server -- --dev --dev-cert-out cert.der
# Or with a config file (every field optional, see crates/pubsub-server/src/config.rs).
cargo run --release -p pubsub-server -- --config broker.toml
```

## Load testing

`pubsub-loadgen` runs an MMO-like scenario (players random-walking in a world, world topics
published by a dedicated server, per-player reliable input topics) and reports end-to-end
latency percentiles. Run it on the broker host: latency uses one clock.

```sh
# broker.toml must list the token in server_tokens = ["secret"]
cargo run --release -p pubsub-loadgen -- --cert cert.der --players 1000 --broker-pid <pid>
```

Linux hosts shard the broker over several UDP sockets: see [docs/bench-linux.md](docs/bench-linux.md).

Micro-benchmarks: `cargo bench -p pubsub-proto --bench codec`, `-p pubsub-net --bench outbox`,
`-p pubsub-relevancy --bench grid`.

## Bevy demo

A top-down 2D game in `examples/bevy-demo` (its own workspace, so Bevy stays out of the core
crates' build): an authoritative game server with 300 wandering AIs on a 2000×2000 map, and
player windows that draw **only the topics relevancy subscribed them to**.

```sh
examples/bevy-demo/run.sh      # broker + game server (god view) + 1 WASD player + 3 bots
examples/bevy-demo/run.sh 6    # ... + 6 bots
```

- Player windows: your radius (enter) and hysteresis ring (leave); green ring = topic
  discovered, red ring = topic lost. Nothing outside the radius is ever received.
- God view: every entity, each player's radius, and lines to the topics the broker actually
  subscribed that player to (each client reports its set on `seen/<id>`).
