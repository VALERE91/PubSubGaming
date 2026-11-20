# pubsub

A PubSub broker for games, built on QUIC ([quinn](https://github.com/quinn-rs/quinn)).

- Each topic is either reliable (QUIC uni stream) or unreliable (QUIC datagram).
- Clients register as **players** or **dedicated servers**.
- A built-in relevancy service subscribes players to world-based topics by squared distance.
- Hierarchies: place an entity's root topic (`Player7`) and every topic under it
  (`Player7/Life`, `Player7/Transform/Position`) follows its position, including topics created
  later. A child may declare its own radius (`Placement::Radius(30.0)`) for level of detail by
  distance: far players get the transform, near ones the details too.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.

## Running

```sh
# Broker with a self-signed localhost certificate written for clients to pin.
cargo run --release -p pubsub-server -- --dev --dev-cert-out cert.der
# Or with a config file (every field optional, see crates/pubsub-server/src/config.rs).
cargo run --release -p pubsub-server -- --config broker.toml
```

## GameNetworkingSockets transport (optional)

The broker can also serve clients over Valve's
[GameNetworkingSockets](https://github.com/ValveSoftware/GameNetworkingSockets) (GNS), next to
QUIC and sharing the same topics, for transport benchmarks now and Steam support later. Build
with the `gns` feature (needs cmake, protobuf and OpenSSL: `brew install cmake protobuf
openssl`, or `apt install cmake protobuf-compiler libprotobuf-dev libssl-dev pkg-config
libclang-dev`).

```toml
# broker.toml
[gns]
listen = "0.0.0.0:4434"   # GNS cannot use port 0
insecure = true           # required: without Steam, GNS connections are unauthenticated
poll_us = 200             # polling interval: GNS has no wakeup (0 = busy polling)
```

```sh
cargo run --release -p pubsub-server --features gns -- --config broker.toml
cargo run --release -p pubsub-loadgen --features gns -- --transport gns --server 127.0.0.1:4434
```

Clients pick it with `ClientConfig::transport = Transport::Gns`. Current limits: all traffic
shares one GNS lane (GNS 1.6.0 drops connections that mix lanes and unreliable messages), so a
loss stalls every reliable topic; receive polling adds up to `poll_us` (clients:
`pubsub_client::set_gns_poll_interval`, loadgen `--gns-poll-us`).

## Load testing

`pubsub-loadgen` runs an MMO-like scenario (players random-walking in a world, world topics
published by a dedicated server, per-player reliable input topics) and reports end-to-end
latency percentiles. Run it on the broker host: latency uses one clock.

```sh
# broker.toml must list the token in server_tokens = ["secret"]
cargo run --release -p pubsub-loadgen -- --cert cert.der --players 1000 --broker-pid <pid>
```

Linux hosts shard the broker over several UDP sockets: see [docs/bench-linux.md](docs/bench-linux.md).

For CPU and memory, the broker's `resource_log` and loadgen's `--out` JSON report are
described in [docs/bench-linux.md](docs/bench-linux.md#measuring-cpu-and-memory).

Micro-benchmarks: `cargo bench -p pubsub-proto --bench codec`, `-p pubsub-net --bench outbox`,
`-p pubsub-relevancy --bench grid`.

## Bevy demo

A top-down 2D game in `examples/bevy-demo` (its own workspace, so Bevy stays out of the core
crates' build): an authoritative game server with 300 wandering AIs on a 2000×2000 map, and
player windows that draw **only the topics relevancy subscribed them to**.

```sh
./demo.sh                      # broker + game server (god view) + 1 WASD player + 3 bots
./demo.sh 6                    # ... + 6 bots
```

- Player windows: your radius (enter) and hysteresis ring (leave); green ring = topic
  discovered, red ring = topic lost. Nothing outside the radius is ever received.
- God view: every entity, each player's radius, and lines to the topics the broker actually
  subscribed that player to (each client reports its set on `seen/<id>`).

## Arena 3D

`examples/arena-3d` is a third-person shooter (Bevy, Kenney models) replicated with topic
hierarchies: one placed root per player, children for state, health (level of detail) and
shots. It has client prediction, interpolation, a QUIC/GNS switch, and headless bots that
write JSON resource reports, so it doubles as the engine workload for transport comparisons.
See [its README](examples/arena-3d/README.md); `./examples/arena-3d/run.sh` starts it.
