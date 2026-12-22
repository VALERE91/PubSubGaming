#!/usr/bin/env bash
# Engine-like cost sweep: runs w3.sh over the number of properties compared per entity, for
# each condition and session count, to find the cost above which the broker wins.
#
# Usage: arena/sweep.sh [out dir]
#
# Conditions (CONDS): those of w3.sh, plus Sh: S with --compare shared (one comparison per
# entity, as Iris or push-model replication; S compares per client, as classic engines do).
# Environment: CONDS ("S Sh PD"), PROPS ("0 16 64 256 1024"), SESSIONS ("1 4"), PLAYERS (50),
# REPS (1), GAME ("--npcs 200 --state-bytes 64"), and w3.sh's. Every repetition runs all
# configurations before the next one starts, so drift hits them alike.
#
# Appends one summary per run to <out dir>/sweep.jsonl and prints a table. compare_us_per_pair
# is the cost c: change-detection time per client-entity pair.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=${1:-$here/../results/sweep/$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out"
out=$(cd "$out" && pwd)
export BROKER_TOML=${BROKER_TOML:-"worker_threads = 1\nio_threads = 1"}
snap=${SNAP_ARGS:---io-threads 1}

for ((r = 1; r <= ${REPS:-1}; r++)); do
    for k in ${SESSIONS:-1 4}; do
        for props in ${PROPS:-0 16 64 256 1024}; do
            for c in ${CONDS:-S Sh PD}; do
                cond=$c compare=per-client
                [[ $c == Sh ]] && cond=S compare=shared
                run="$out/$c-k$k-p$props-r$r"
                GAME_ARGS="${GAME:---npcs 200 --state-bytes 64} --props $props" \
                    SNAP_ARGS="$snap --compare $compare" \
                    "$here/w3.sh" "$cond" "$k" "${PLAYERS:-50}" "$run" >"$out/last.log" 2>&1 ||
                    { echo "failed: $run" >&2; tail -5 "$out/last.log" >&2; exit 1; }
                jq -c --arg c "$c" --argjson p "$props" --argjson r "$r" \
                    '{label: $c, props: $p, rep: $r} + .' "$run/summary.json" >>"$out/sweep.jsonl"
            done
        done
    done
done
jq -rs '
    ["cond", "K", "props", "cores", "broker", "servers", "repl_us", "compare_us", "us_per_pair",
     "KB/bot/s", "disc"],
    (.[] | [.label, .sessions, .props,
        (.cores * 1000 | round / 1000),
        (.cpu_s.broker / .window_s * 1000 | round / 1000),
        (.cpu_s.servers / .window_s * 1000 | round / 1000),
        (.frame_us.replication // 0 | round), (.frame_us.compare // 0 | round),
        (if (.frame_us.pairs // 0) > 0
         then .frame_us.compare / .frame_us.pairs * 1000 | round / 1000 else "-" end),
        (.per_bot_per_s.udp_rx_bytes / 100 | round / 10), .disconnects])
    | @tsv' "$out/sweep.jsonl" | column -t
