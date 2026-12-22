#!/usr/bin/env bash
# Builds an example, by default as a Hermit image (x86_64). For quic-echo, also its client.
# Usage: unikernel/build.sh <example> [hermit|linux]
#
# `build.sh broker linux` (on Linux) makes the static Linux build of the same program, for
# bare metal and for the Linux VM. Same compiler and profile, YAPS's release profile.
set -euo pipefail
cd "$(dirname "$0")/work/kernel"
export CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_PANIC=abort
case ${2:-hermit} in
hermit)
    # Apple's ar cannot index ELF objects, which loses ring's assembly: use the toolchain's.
    AR_x86_64_unknown_hermit=$(ls "$(rustc --print sysroot)"/lib/rustlib/*/bin/llvm-ar)
    export AR_x86_64_unknown_hermit
    cargo build -Zbuild-std=std,panic_abort --target x86_64-unknown-hermit --release \
        --package "$1" --features hermit/loader,hermit/virtio-net
    if [[ $1 == quic-echo ]]; then cargo build --release --package "$1"; fi
    ;;
linux)
    # Static, as a VM has no libraries; still glibc, so its allocator matches bare metal.
    RUSTFLAGS="-C target-feature=+crt-static" \
        cargo build --target x86_64-unknown-linux-gnu --release --package "$1" --no-default-features
    ;;
*) echo "unknown system $2 (hermit or linux)" >&2; exit 2 ;;
esac
