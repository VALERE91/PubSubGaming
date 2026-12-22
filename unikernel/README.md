# Broker as a unikernel

Work toward running the YAPS broker on [Hermit](https://github.com/hermit-os/kernel), a
unikernel in Rust (experiment.md, items 7 and 8).

| Step | State |
|---|---|
| tokio timers with no traffic (`examples/timers`) | works, x86_64 (emulated) and aarch64 |
| UDP (Hermit's own `mioudp`) | works, aarch64 |
| quinn echo server that survives 12 s idle (`examples/quic-echo`) | works, x86_64 (emulated), 1 and 2 cores |
| the YAPS broker, unmodified (`examples/broker`) | works with the arena game, see below |

```sh
./setup.sh                     # Hermit at a pinned commit, patched crates, examples -> ./work
./build.sh quic-echo           # the image, and the client for this machine
./boot.sh quic-echo            # QEMU (KVM when available), UDP 9975 forwarded
work/kernel/target/release/quic-echo 127.0.0.1:9975    # in another terminal
```

Needs rustup, clang and `qemu-system-x86_64`. On a Mac, x86 is emulated: check that things
work there, never measure.

## The broker

```sh
./build.sh broker && ./boot.sh broker
```

It listens on UDP 9975 with server token `t`; clients pin `work/kernel/examples/broker/cert.der`.
The image holds `broker.toml`, so change that file under `work/` and rebuild. For example:

```sh
arena-server --token t --broker 127.0.0.1:9975 --cert cert.der --xor-delta
arena-bots --broker 127.0.0.1:9975 --cert cert.der --xor-delta --bots 50
```

What 10 to 12 s runs on a Mac showed (not data; ARM image run natively, 2 cores, user-mode network):

| Load | States delivered | Staleness p99 | Disconnects |
|---|---|---|---|
| 4 sessions x 50 players | 99.4 % | 12 ms | 0 |
| 4 sessions x (50 players + 200 NPCs, 64 B) | 95 % | 30 ms | 0 |

The x86 image under emulation runs out of CPU at 4 sessions. Idle, x86 uses about 2.5 % of a
core; the ARM image keeps one core busy, so never measure energy there.

## Patches

- **ring**: treat Hermit as an ELF system, so its assembly (AES-NI, AVX) is used, and compile
  its C without a system libc.
- **quinn-udp**: Hermit has no `recvmsg`, so receive with `recvfrom`; one datagram per call, no
  ECN, no segmentation offload.
- **socket2, tokio**: the Hermit support of Hermit's own forks, carried to the versions YAPS
  uses. socket2 also reads Hermit's error convention (the negated number, not -1 and errno).
  Ctrl-C never fires: Hermit has no signals.
- **quinn**: skip the dual-stack socket option, missing on Hermit.

Hermit's bug #2639 (tokio sleeps that only end when traffic arrives) does not show at the
pinned commit. UDP sockets still have a 64 KiB receive buffer with 64 slots.
