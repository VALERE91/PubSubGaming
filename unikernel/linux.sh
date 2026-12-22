#!/usr/bin/env bash
# Builds the Linux VM the unikernel is compared with, into ./work/linux: a trimmed kernel
# (linux.config) and an initramfs whose only program, init, is the broker. Without it, a
# difference to bare metal could come from the hypervisor instead of the unikernel.
#
# Usage: unikernel/linux.sh   after `build.sh broker linux`. On Linux; needs gcc, make, flex,
# bison, bc, libelf-dev, xz. The kernel series is the testbed's (Debian 13: 6.12).
set -euo pipefail
cd "$(dirname "$0")"
version=6.12.123
sha=392e4f76ff9c70efabf4dc6d35ed340934b8b8c58e1c02fe8e19c53d842d37d5
broker=$PWD/work/kernel/target/x86_64-unknown-linux-gnu/release/broker
[[ -x $broker ]] || { echo "run ./build.sh broker linux first" >&2; exit 1; }
mkdir -p work/linux
cd work/linux
if [[ ! -e bzImage || ../../linux.config -nt bzImage ]]; then
    tar=linux-$version.tar.xz
    [[ -e $tar ]] || curl -sSfLO "https://cdn.kernel.org/pub/linux/kernel/v6.x/$tar"
    echo "$sha  $tar" | sha256sum -c --quiet
    [[ -d linux-$version ]] || tar xf "$tar"
    make -s -C "linux-$version" ARCH=x86_64 ${CROSS_COMPILE:+"CROSS_COMPILE=$CROSS_COMPILE"} tinyconfig kvm_guest.config
    (cd "linux-$version" && ARCH=x86_64 ./scripts/kconfig/merge_config.sh -m .config ../../../linux.config >/dev/null)
    make -s -C "linux-$version" ARCH=x86_64 ${CROSS_COMPILE:+"CROSS_COMPILE=$CROSS_COMPILE"} olddefconfig
    # olddefconfig drops options whose dependencies are missing, silently.
    grep '=y$' ../../linux.config | while read -r o; do
        grep -qx "$o" "linux-$version/.config" || { echo "kernel refused $o" >&2; exit 1; }
    done
    make -s -C "linux-$version" ARCH=x86_64 ${CROSS_COMPILE:+"CROSS_COMPILE=$CROSS_COMPILE"} -j"$(nproc)" bzImage
    cp "linux-$version/arch/x86/boot/bzImage" .
fi
# A static program finds the getrandom call only through the C library's dynamic lookup, which
# fails, so it reads the devices.
cat >initramfs.list <<LIST
dir /dev 0755 0 0
nod /dev/console 0600 0 0 c 5 1
nod /dev/random 0666 0 0 c 1 8
nod /dev/urandom 0666 0 0 c 1 9
file /init $broker 0755 0 0
LIST
"linux-$version/usr/gen_init_cpio" initramfs.list >initramfs.cpio
ls -l bzImage initramfs.cpio
