#!/usr/bin/env bash
# Builds an example as a Hermit image (x86_64); for quic-echo, also the client.
# Usage: unikernel/build.sh <example>
set -euo pipefail
cd "$(dirname "$0")/work/kernel"
# Apple's ar cannot index ELF objects, which loses ring's assembly: use the toolchain's.
AR_x86_64_unknown_hermit=$(ls "$(rustc --print sysroot)"/lib/rustlib/*/bin/llvm-ar)
export AR_x86_64_unknown_hermit
cargo build -Zbuild-std=std,panic_abort --target x86_64-unknown-hermit --release \
    --package "$1" --features hermit/loader,hermit/virtio-net
# The echo client runs on this machine.
if [[ $1 == quic-echo ]]; then cargo build --release --package "$1"; fi
