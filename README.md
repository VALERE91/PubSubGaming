# PubSubGaming: research experiments

Experiments, load generators and benchmarks for the PubSub broker for games. The broker,
client library and example games live in their own repository, [YAPS](https://github.com/VALERE91/YAPS); this one
depends on it at a pinned commit (`Cargo.toml`, `arena/Cargo.toml`), so each paper's numbers
can be rebuilt from the code that produced them.

| Path | What | Papers |
|---|---|---|
| `crates/transport-bench` | QUIC (quinn, quiche) vs GameNetworkingSockets transport benchmark | CoG 2026, ToG extension |
| `crates/pubsub-loadgen` | MMO-like load on the broker: latency percentiles, CPU, memory | ToG extension |
| `arena/` | snapshot-replication baseline (`arena-snapshot-server`) and measurement bots (`arena-bots`) for the arena-3d game | CoG 2027 |
| `docs/bench-linux.md` | Linux host setup and measuring CPU and memory | all |

## Building

```sh
./build-lib.sh                   # library binaries at the pinned rev into ./bin: pubsub-server, arena-server
cargo build --release            # loadgen, transport-bench
(cd arena && cargo build --release)
```

`./build-lib.sh --features gns` builds them with GameNetworkingSockets.

## Load testing

`pubsub-loadgen` runs an MMO-like scenario (players random-walking in a world, world topics
published by a dedicated server, per-player reliable input topics) and reports end-to-end
latency percentiles. Run it on the broker host: latency uses one clock.

```sh
# broker.toml must list the token in server_tokens = ["secret"]
bin/pubsub-server --config broker.toml --dev --dev-cert-out cert.der &
cargo run --release -p pubsub-loadgen -- --cert cert.der --players 1000 --broker-pid <pid>
```

Linux hosts shard the broker over several UDP sockets: see [docs/bench-linux.md](docs/bench-linux.md).

## Updating the library

Change `rev` (and, once the library is on GitHub, the `git` URL) for every `pubsub-*` and
`arena-3d` dependency in `Cargo.toml` and `arena/Cargo.toml`, then `cargo update` in both
workspaces and rerun `./build-lib.sh`. Record the rev with the results.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.
