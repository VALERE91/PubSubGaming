# Benchmarking on Linux

On Linux the broker opens several UDP sockets on the same port (`SO_REUSEPORT`), each with its
own QUIC endpoint. A small classic BPF program sends each packet to the socket whose
endpoint owns its connection ID, so a client whose NAT rebinds keeps its connection.
`sockets` defaults to `io_threads` (2).

## Host setup

```sh
# The broker asks for 8 MiB socket buffers; Linux silently caps them at rmem_max/wmem_max
# (often 208 KiB), and the resulting drops throttle QUIC congestion control.
sudo sysctl -w net.core.rmem_max=16777216 net.core.wmem_max=16777216
# Steady clocks: the performance governor, no laptop on battery.
sudo cpupower frequency-set -g performance
```

## Run

Run the broker and loadgen on the same host: latency is measured on one clock.

```toml
# broker.toml
server_tokens = ["secret"]
io_threads = 4
sockets = 4        # omit to follow io_threads; 1 = no sharding
[tls]
dev = true
dev_cert_out = "cert.der"
```

```sh
cargo build --release -p pubsub-server -p pubsub-loadgen
target/release/pubsub-server --config broker.toml &
target/release/pubsub-loadgen --cert cert.der --players 5000 --broker-pid $!
```

Check the broker's startup log:

- `UDP sockets sharded by connection ID count=4`: sharding is on.
- `UDP offload gso=… gro=…`: `1` means no offload (common in VMs and containers), so expect
  one syscall per datagram. Physical hosts usually report `gso=64`.

While the bench runs, `ss -uanp 'sport = :4433'` lists the broker's sockets. Every socket should
show traffic, and a `Recv-Q` that keeps growing means that socket's thread is saturated.

## What to compare

Run the same scenario (for example `--players 5000`, then 10000) with:

| `io_threads` | `sockets` |
|---|---|
| 2 | 1 |
| 2 | 2 |
| 4 | 4 |

Post the loadgen report (world and input latency percentiles, broker CPU, publish errors,
disconnects) for each row in the PR.
