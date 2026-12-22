#!/usr/bin/env bash
# The unikernel gate (experiment.md, item 7): 4 sessions of 50 players for an hour against the
# broker in a VM. Passes with no crash or disconnect, states delivered within 1 % of the same
# broker on bare metal, and staleness p99 below one tick (33 ms).
#
# Usage: arena/gate.sh [hermit|linux] [out dir]
#
# Environment: DURATION (s, 3600), REF_DURATION (s, 120: the bare-metal reference), REF
# ("bare"; "" for $BIN/pubsub-server), GAME_ARGS, and w3.sh's (VM_TAP for a valid result).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
vm=${1:-hermit}
out=${2:-$here/../results/gate/$vm-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out"
export STAMP=1 BROKER_TOML=${BROKER_TOML:-"worker_threads = 1\nio_threads = 1"}
[[ -n ${VM_TAP:-} ]] || echo "note: no VM_TAP, so QEMU does the networking: a test, not a gate result" >&2

run() { # name, BROKER_VM, duration
    BROKER_VM=$2 DURATION=$3 "$here/w3.sh" PD 4 50 "$out/$1" >"$out/$1.log" 2>&1 ||
        { echo "FAIL: the $1 run stopped:" >&2; tail -5 "$out/$1.log" >&2; exit 1; }
}
run reference "${REF-bare}" "${REF_DURATION:-120}"
run "$vm" "$vm" "${DURATION:-3600}"
jq -s '
    { reference: .[0], tested: .[1] }
    | map_values({ broker_vm, window_s, delivered, staleness_ms, disconnects })
    | .checks = {
        no_disconnect: (.tested.disconnects == 0),
        delivered_within_1_percent: (.tested.delivered >= .reference.delivered * 0.99),
        staleness_p99_below_33_ms: (.tested.staleness_ms.p99 < 33)
      }
    | .pass = ([.checks[]] | all)' "$out/reference/summary.json" "$out/$vm/summary.json" | tee "$out/gate.json"
jq -e .pass "$out/gate.json" >/dev/null
