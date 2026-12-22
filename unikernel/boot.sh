#!/usr/bin/env bash
# Boots a VM in QEMU, console on stdout: an example on Hermit, or the broker on Linux.
# Both get the same virtual hardware.
#
# Usage: unikernel/boot.sh <example> [hermit|linux] [broker.toml]
#
# KVM is used when available. Environment: SMP (virtual cores, 1); VM_TAP: a tap device to
# attach to, with VM_ADDR (the VM's address/prefix, 10.0.5.3/24) and VM_GW (10.0.5.1), see
# README. Without VM_TAP, QEMU's user-mode network forwards the broker's UDP port (9975 without
# a broker.toml) from FORWARD (127.0.0.1): fine for a test, but QEMU then does the networking,
# so never measure with it.
set -euo pipefail
config=${3:+$(realpath "$3")}
cd "$(dirname "$0")/work"
port=9975 args=""
if [[ -n $config ]]; then
    port=$(sed -nE 's/^listen *= *".*:([0-9]+)".*/\1/p' "$config")
    args=$(od -An -v -tx1 "$config" | tr -d ' \n')
fi
cpu=(-cpu Skylake-Client)
[[ -w /dev/kvm ]] && cpu=(-accel kvm -cpu host)
if [[ -n ${VM_TAP:-} ]]; then
    addr=${VM_ADDR:-10.0.5.3/24} gw=${VM_GW:-10.0.5.1}
    # vhost: the host kernel moves the packets, not QEMU.
    net=tap,id=net0,ifname=$VM_TAP,script=no,downscript=no,vhost=on
else
    addr=192.168.76.9/24 gw=192.168.76.2
    net=user,id=net0,hostfwd=udp:${FORWARD:-127.0.0.1}:$port-${addr%/*}:$port,net=192.168.76.0/24
fi
case ${2:-hermit} in
hermit)
    image=(-kernel kernel/loader/target/release/hermit-loader-x86_64-multiboot
        -initrd "kernel/target/x86_64-unknown-hermit/release/$1"
        -append "ip=$addr:$gw${args:+ -- $args}")
    ;;
linux)
    bits=$((0xffffffff << (32 - ${addr#*/}) & 0xffffffff))
    mask=$((bits >> 24)).$((bits >> 16 & 255)).$((bits >> 8 & 255)).$((bits & 255))
    # The kernel hands init what follows "--".
    image=(-kernel linux/bzImage -initrd linux/initramfs.cpio
        -append "console=ttyS0 quiet panic=-1 ip=${addr%/*}::$gw:$mask::eth0:off${args:+ -- $args}")
    ;;
*) echo "unknown system $2 (hermit or linux)" >&2; exit 2 ;;
esac
exec qemu-system-x86_64 -display none -serial stdio -no-reboot "${cpu[@]}" -smp "${SMP:-1}" -m 1024M \
    "${image[@]}" -device isa-debug-exit,iobase=0xf4,iosize=0x04 \
    -netdev "$net" -device virtio-net-pci,netdev=net0,disable-legacy=on,packed=on
