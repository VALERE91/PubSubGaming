#!/usr/bin/env bash
# Boots a Hermit image in QEMU, console on stdout, UDP port 9975 forwarded from localhost.
# Usage: unikernel/boot.sh <example>   (KVM is used when available; SMP=n for more cores)
set -euo pipefail
cd "$(dirname "$0")/work/kernel"
cpu=(-cpu Skylake-Client)
[[ -w /dev/kvm ]] && cpu=(-accel kvm -cpu host)
exec qemu-system-x86_64 -display none -serial stdio "${cpu[@]}" -smp "${SMP:-1}" -m 1024M \
    -kernel loader/target/release/hermit-loader-x86_64-multiboot \
    -initrd "target/x86_64-unknown-hermit/release/$1" \
    -device isa-debug-exit,iobase=0xf4,iosize=0x04 \
    -netdev user,id=net0,hostfwd=udp:127.0.0.1:9975-:9975,net=192.168.76.0/24,dhcpstart=192.168.76.9 \
    -device virtio-net-pci,netdev=net0,disable-legacy=on,packed=on
