# Broker as a unikernel

Work toward running the YAPS broker on [Hermit](https://github.com/hermit-os/kernel), a
unikernel in Rust (experiment.md, items 7 and 8). So far: the libraries the broker needs.

| Step | State |
|---|---|
| tokio timers with no traffic (`examples/timers`) | works, x86_64 (emulated) and aarch64 |
| UDP (Hermit's own `mioudp`) | works, aarch64 |
| quinn echo server that survives 12 s idle (`examples/quic-echo`) | works, x86_64 (emulated), 1 and 2 cores |
| the broker | next |

```sh
./setup.sh                     # Hermit at a pinned commit, patched crates, examples -> ./work
./build.sh quic-echo           # the image, and the client for this machine
./boot.sh quic-echo            # QEMU (KVM when available), UDP 9975 forwarded
work/kernel/target/release/quic-echo 127.0.0.1:9975    # in another terminal
```

Needs rustup, clang and `qemu-system-x86_64`. On a Mac, x86 is emulated: check that things
work there, never measure.

## Patches

- **ring**: treat Hermit as an ELF system, so its assembly (AES-NI, AVX) is used, and compile
  its C without a system libc.
- **quinn-udp**: Hermit has no `recvmsg`, so receive with `recvfrom`; one datagram per call, no
  ECN, no segmentation offload.
- **quinn**: skip the dual-stack socket option, missing on Hermit.

Hermit's bug #2639 (tokio sleeps that only end when traffic arrives) does not show at the
pinned commit. UDP sockets still have a 64 KiB receive buffer with 64 slots.
