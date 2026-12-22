#!/usr/bin/env bash
# Prepares ./work: Hermit's kernel at a pinned commit, the patched QUIC crates, and our examples.
# Usage: unikernel/setup.sh   Then: unikernel/build.sh <example>, unikernel/boot.sh <example>
set -euo pipefail
cd "$(dirname "$0")"
rev=69396bd
crates=(ring-0.17.14 quinn-udp-0.5.16 quinn-0.11.12)
[[ -e work ]] && { echo "unikernel/work exists: remove it to start over" >&2; exit 1; }
mkdir -p work/vendor
git clone -q --filter=blob:none https://github.com/hermit-os/kernel.git work/kernel
git -C work/kernel checkout -q "$rev"
patches=""
for c in "${crates[@]}"; do
    name=${c%-*}
    curl -sSfL "https://static.crates.io/crates/$name/$c.crate" | tar xz -C work/vendor
    patch -sp1 -d "work/vendor/$c" <"patches/$c.patch"
    patches+="$name = { path = \"../vendor/$c\" }"$'\n'
done
P=$patches perl -0pi -e 's/\[patch\.crates-io\]\n/[patch.crates-io]\n$ENV{P}/' work/kernel/Cargo.toml
cp -R examples/* work/kernel/examples/
# A throwaway localhost certificate for the echo test, made here so no key is committed.
cd work/kernel/examples/quic-echo
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 -subj /CN=localhost \
    -addext subjectAltName=DNS:localhost -addext basicConstraints=critical,CA:FALSE \
    -outform DER -keyout key.pem -out cert.der 2>/dev/null
openssl pkcs8 -topk8 -nocrypt -in key.pem -outform DER -out key.der
rm key.pem
cd ../..
cargo xtask loader build --target x86_64-multiboot --release
