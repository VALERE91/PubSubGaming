# Arena 3D

A third-person arena shooter replicated entirely through the pubsub broker: Bevy 0.20, Kenney
models (CC0, see `assets/*/License.txt`), its own workspace so Bevy stays out of the core
crates' build.

```sh
./run.sh            # broker + arena server + 40 headless bots + your window (QUIC)
./run.sh 150 gns    # 150 bots, players over GameNetworkingSockets
HEADLESS=1 ./run.sh 200
OBJECTS=1 ./run.sh  # each player is one pubsub object: atomic updates, Life as LOD level 1
```

Controls: WASD, mouse aim (click to capture, Esc releases), click or space fires, Q/E turn,
F toggles fog (shows relevancy pop-in), R draws the radii, F12 saves a screenshot.

## Replication model

One subtree per player, created by the server when the player connects. Only the root is
placed in the world; the server moves it once per tick and every child follows.

| Topic | Channel | Placement | Payload |
|---|---|---|---|
| `P{id}` | reliable, retained | world, radius 30 m | hue, name |
| `P{id}/T` | unreliable, 30 Hz | inherits | tick, last input, position (2 × u16), yaw, flags (15 B) |
| `P{id}/Life` | reliable, retained | inherits, radius 12 m (level of detail) | hp, kills, deaths |
| `P{id}/Shot` | reliable | inherits | tracer |
| `input/{id}` | unreliable, 30 Hz | none, subscribed by the server for the player | input (9 B) |
| `game/feed` | reliable | none, every player | kill |

Netcode: the server is authoritative at 30 Hz and applies one queued input per tick. The
client predicts its own player with the same `step` function and replays unacknowledged
inputs on each state, so mispredictions show as a decaying offset. Other players are
interpolated 100 ms behind the newest state. Hitscan uses current server positions, with
no lag compensation.

Nothing in the game code chooses who receives what. Late joiners get the retained spawn and
health on discovery, health bars appear only within 12 m, and players beyond 30 m are never
sent.

## Measuring

`arena-bots` runs hundreds of players in one process and writes a JSON report covering the
measured window (`window_unix_ms`). It contains the bots process's CPU and memory
(`pubsub-resources`) and, per bot and per second, the states, health, shots and kill-feed
messages received, the payload bytes and the topic churn. Use the window to cut the
broker's `resource_log` (see `docs/bench-linux.md`). Run the same command over each
transport:

```sh
cargo build --release --features gns
target/release/arena-server --cert cert.der --token t &
target/release/arena-bots --cert cert.der --bots 300 --warmup 10 --duration 60 --out quic.json
target/release/arena-bots --transport gns --broker 10.0.0.1:4434 --bots 300 \
    --warmup 10 --duration 60 --out gns.json
```

Options: `--endpoints N` (QUIC sockets the bots share), `--gns-poll-us`, `--iface eth0`
(interface counters, Linux), `--label`. The game server always connects over QUIC: only the
players' transport is under test.

## Snapshot baseline

`arena-snapshot-server` runs the same game with classic snapshot replication instead of the
broker: players connect to it directly over QUIC (same transport profile), and every tick it
finds each player's relevant players with the broker's relevancy engine and defaults, then
sends a delta against the last snapshot that player acknowledged (Quake 3 style; see
`src/snapshot.rs` for the wire format). `--no-delta` sends full snapshots. It prints one JSON
line every 10 s: simulation and replication time per tick, snapshot bytes per second.

```sh
target/release/arena-snapshot-server --stamp --cert-out snapshot-cert.der &
target/release/arena-bots --snapshot 127.0.0.1:4440 --cert snapshot-cert.der \
    --bots 300 --warmup 10 --duration 60 --out snapshot.json
```

The report has the same fields as with the broker (`scenario.replication` tells them apart).
`discovered`/`lost` count players there and topics with the broker.

### Broker XOR delta (PΔ)

With `xor_delta_keyframe = K` in the broker's config, the broker delta-codes plain
unreliable topics: it XORs each payload against the previous one on the topic, run-length
codes it, and sends a keyframe every K messages (`pubsub_proto::XorEncoder`). It knows
nothing about the payload. Clients decode it with `--xor-delta` (both `arena-server` and
`arena-bots`: every client must match the broker). A client that loses a datagram drops that
topic's deltas until the next keyframe. Objects mode is not delta coded.

`payload_bytes` counts decoded payloads; compare conditions with `udp_rx_bytes`, the QUIC
bytes each bot received.
