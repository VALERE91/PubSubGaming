# Broker as a unikernel

Work toward running the YAPS broker on [Hermit](https://github.com/hermit-os/kernel), a
unikernel in Rust (experiment.md, items 7 and 8).

| Step | State |
|---|---|
| tokio timers with no traffic (`examples/timers`) | works, x86_64 (emulated) and aarch64 |
| UDP (Hermit's own `mioudp`) | works, aarch64 |
| quinn echo server that survives 12 s idle (`examples/quic-echo`) | works, x86_64 (emulated), 1 and 2 cores |
| the YAPS broker, unmodified (`examples/broker`) | works with the arena game |

```sh
./setup.sh                     # Hermit at a pinned commit, patched crates, examples -> ./work
./build.sh quic-echo           # the image, and the client for this machine
./boot.sh quic-echo            # QEMU (KVM when available), UDP 9975 forwarded
work/kernel/target/release/quic-echo 127.0.0.1:9975    # in another terminal
```

Needs rustup, clang and `qemu-system-x86_64`. On a Mac, x86 is emulated: check that things
work there, never measure.

## The broker on three systems

`examples/broker` is one program, built by one compiler with YAPS's release profile, for:

| `BROKER_VM` | Runs as | Tells apart |
|---|---|---|
| `bare` | a process on the host | the reference |
| `linux` | the only process of a trimmed Linux 6.12 VM (`linux.config`) | the cost of virtualization |
| `hermit` | a unikernel | the effect of the unikernel |

Both VMs get the same virtual hardware (`boot.sh`). On the x86 Linux testbed, once:

```sh
sudo apt install gcc make pkg-config flex bison bc libelf-dev xz-utils clang qemu-system-x86 jq
./setup.sh && ./build.sh broker && ./build.sh broker linux && ./linux.sh

# A network device for the VM, handled by the host kernel (until reboot).
sudo ip tuntap add tap0 mode tap user "$USER" vnet_hdr
sudo ip addr add 10.0.5.1/24 dev tap0 && sudo ip link set tap0 up
ls -l /dev/kvm /dev/vhost-net    # your user needs write access to both
```

With the clients on a second machine, let it reach the VM through this one (10.0.0.1 here):

```sh
sudo sysctl net.ipv4.ip_forward=1                     # on the testbed
sudo ip route add 10.0.5.0/24 via 10.0.0.1            # on the client machine
```

Then, from the repository root:

```sh
VM_TAP=tap0 arena/gate.sh hermit                               # the one-hour gate
VM_TAP=tap0 BROKER_VM=linux STAMP=1 arena/w3.sh PD 4 50        # one run; also bare, hermit
```

- Without `VM_TAP` packets go through QEMU itself: fine to see that things work, never to
  measure. The gate script says so.
- Compare systems on `host` in `summary.json` (busy CPU and energy of the whole machine), not on
  `cpu_s`: part of a VM's work happens in host kernel threads.
- `batch_send = true` in `BROKER_TOML` works on bare metal and in the Linux VM. Hermit has no
  `sendmmsg`, so it logs a warning and sends one packet per call.
- Hermit has no CPU vulnerability mitigations. The Linux VM has those a stock kernel uses.

On a Mac, x86 is emulated. There, `./build.sh broker && ./boot.sh broker` shows that the image
works, and the ARM image keeps a core busy even when idle: never measure energy with it.

## Patches

- **Hermit's kernel**: UDP sockets queue 4096 received and 256 sent packets instead of 64 and
  4. A broker has all its clients on one socket: with the small queues, 6 % of the updates of
  200 players were lost.
- **ring**: treat Hermit as an ELF system, so its assembly (AES-NI, AVX) is used, and compile
  its C without a system libc.
- **quinn-udp**: Hermit has no `recvmsg`, so receive with `recvfrom`; one datagram per call, no
  ECN, no segmentation offload.
- **socket2, tokio**: the Hermit support of Hermit's own forks, carried to the versions YAPS
  uses. socket2 also reads Hermit's error convention (the negated number, not -1 and errno).
  Ctrl-C never fires: Hermit has no signals.
- **quinn**: skip the dual-stack socket option, missing on Hermit.

Hermit's bug #2639 (tokio sleeps that only end when traffic arrives) does not show at the
pinned commit.
