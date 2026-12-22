# Arena research

Measurement code for the arena-3d game from the [YAPS](https://github.com/VALERE91/YAPS) library: the bots that
measure it, and a snapshot-replication server that runs the same game without the broker,
as the baseline. The game itself (`arena-server`, `arena-client`, the `arena_3d` crate) is
in the library; `../build-lib.sh` builds `arena-server` and the broker at the pinned rev.

`arena-snapshot-server` copies `arena-server`'s simulation: keep it in step when the
library's game rules change.

## Measuring

`arena-bots` runs hundreds of players in one process and writes a JSON report covering the
measured window (`window_unix_ms`). It contains the bots process's CPU and memory
(`pubsub-resources`) and, per bot and per second, the states, health, shots and kill-feed
messages received, the payload bytes and the topic churn. Use the window to cut the
broker's `resource_log` (see [`../docs/bench-linux.md`](../docs/bench-linux.md)). Run the same command over each
transport:

```sh
cargo build --release --features gns
../bin/arena-server --cert cert.der --token t &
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

## Several sessions (W3)

`w3.sh` runs K concurrent sessions of N players under one condition and measures the CPU
the condition costs: one broker and K `arena-server`s (P, PD), or K `arena-snapshot-server`s
(S, S0). Each session's bots are a separate `arena-bots` process.

```sh
cargo build --release                  # arena-bots, arena-snapshot-server
../build-lib.sh                        # ../bin/pubsub-server, ../bin/arena-server
WARMUP=5 DURATION=20 ./w3.sh P 4 50    # condition, sessions, players per session
```

With the broker, server s runs `--sessions K --session s`: it takes the players whose
client id is s modulo K and places them in broker world s, so relevancy never crosses
sessions while one broker serves them all. `summary.json` has the broker's and the game
servers' CPU seconds over the measured window, per-bot means of the bot reports, and the
game servers' mean simulation and replication time per tick (`frame_us`, from their 2 s
reports inside the window). Pin processes on Linux with `PIN_BROKER`, `PIN_SERVERS`,
`PIN_BOTS` (taskset CPU lists).

Fix the thread counts for comparable runs: the broker's with `BROKER_TOML` (extra
`broker.toml` lines), the snapshot servers' with `SNAP_ARGS="--io-threads 1"`. On Linux, batch
sends on both sides or neither: `batch_send = true` there, `--batch-send` here. The broker's
default (4 workers + 2 I/O threads) cost 2.2x the CPU of 1 + 1 at 8 sessions on a laptop.

The heavier, AA-like game: `GAME_ARGS="--npcs 200 --state-bytes 64"` goes to every game
server and bot. Both servers then run the same NPC AI (`arena_3d::Brain`) and the same extra
state changes (`arena_3d::Extra`); the snapshot server sends the extra state as a per-chunk
delta field, the broker forwards it whole in each state (PΔ: XOR delta).

```sh
BROKER_TOML="worker_threads = 1\nio_threads = 1" SNAP_ARGS="--io-threads 1" \
  GAME_ARGS="--npcs 200 --state-bytes 64" STAMP=1 ./w3.sh PD 4 50
```

### Energy, host CPU and a separate client machine

On Linux, `summary.json` also has `host`: the machine's busy CPU seconds and package joules
over the window, which count kernel interrupt work and a VM's threads that per-process CPU
misses. `IDLE=10` measures the idle host first and gives `net_w`, the power above idle. Only
root can read the energy counters by default:

```sh
sudo chmod a+r /sys/class/powercap/intel-rapl:*/energy_uj   # also AMD; until reboot
LISTEN=10.0.0.1 BOTS_SSH=clients BOTS_BIN=/opt/arena-bots IDLE=10 ./w3.sh PD 4 50
```

Host figures include the bots unless `BOTS_SSH` runs them on another machine. Staleness then
compares two clocks: synchronize them, or measure it on one machine. `host_test.sh` checks the
counter arithmetic.

### The broker in a VM or as a unikernel

`BROKER_VM=bare|linux|hermit` runs the same broker program on this host, in a trimmed Linux VM,
or on the Hermit unikernel; `gate.sh` checks an hour of the unikernel against bare metal. Build
and network setup: [unikernel/README.md](../unikernel/README.md). `delivered` in `summary.json`
is the share of the visible entities' states that arrived (just over 1 when none is lost, since
the visible count is sampled).

### Engine-like cost sweep

Engines detect changes by comparing each entity's properties with what was last replicated.
`sweep.sh` varies how many are compared (`--props N`) and prints total CPU per condition, to
find the cost above which the broker wins:

```sh
SESSIONS="1 4" PROPS="0 16 64 256 1024" REPS=1 ./sweep.sh
```

| Label | Comparison |
|---|---|
| `S` | per client and visible entity (`--compare per-client`), as engines classically do |
| `Sh` | once per entity, then each client reads the dirty mask (`--compare shared`), as Iris or push-model replication do |
| `P`, `PD` | once per entity in `arena-server`, before publishing |

The properties are compared but never sent, so bytes do not depend on N. The cost
c per client-entity pair is printed twice: `wall_us/pair` times the comparison and includes
waiting for a core; `cpu_us/pair` is the CPU added since N = 0. Use the second unless cores
are pinned. `--sim-rays R` (through `GAME`) adds the same
simulation work to every server.

### Broker XOR delta (PΔ)

With `xor_delta_keyframe = K` in the broker's config, the broker delta-codes plain
unreliable topics: it XORs each payload against the previous one on the topic, run-length
codes it, and sends a keyframe every K messages (`pubsub_proto::XorEncoder`). It knows
nothing about the payload. Clients decode it with `--xor-delta` (both `arena-server` and
`arena-bots`: every client must match the broker). A client that loses a datagram drops that
topic's deltas until the next keyframe. Objects mode is not delta coded.

`payload_bytes` counts decoded payloads; compare conditions with `udp_rx_bytes`, the QUIC
bytes each bot received.

Measure bytes with stamps off: `--stamp` adds 8 B to every broker state but only one per
snapshot datagram, which biases byte counts against the broker. Measure staleness in
separate runs.
