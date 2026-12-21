#!/usr/bin/env bash
# Builds the library binaries the experiments run (broker, arena game server) at the rev
# pinned in Cargo.toml, into ./bin. Usage: ./build-lib.sh [--features gns]
set -euo pipefail
cd "$(dirname "$0")"
line=$(grep -m1 '^pubsub-server = ' Cargo.toml)
url=$(sed -E 's/.*git = "([^"]+)".*/\1/' <<<"$line")
rev=$(sed -E 's/.*rev = "([^"]+)".*/\1/' <<<"$line")
cargo install --locked --git "$url" --rev "$rev" --root . pubsub-server "$@"
cargo install --locked --git "$url" --rev "$rev" --root . arena-3d --bin arena-server "$@"
