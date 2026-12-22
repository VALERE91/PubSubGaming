#!/usr/bin/env bash
# W3: K concurrent arena sessions of N players each, one condition per run.
#
#   S   K arena-snapshot-servers (delta), the bots of session s talk to server s
#   S0  as S with --no-delta
#   P   one broker + K arena-servers (--sessions K --session s, one broker world each)
#   PD  as P with the broker's XOR delta (keyframe every XOR_K messages)
#
# Usage: arena/w3.sh <S|S0|P|PD> <sessions> [players per session, 50] [out dir]
#
# Environment: WARMUP (s, 5), DURATION (s, 20), XOR_K (30), STAMP=1 (states carry their send
# time, for staleness; bias bytes against P, see README), BIN (pubsub-server and arena-server,
# default ../bin from build-lib.sh), ARENA_BIN (arena-bots and arena-snapshot-server, default
# arena/target/release), BROKER_TOML (extra broker.toml lines, e.g. "worker_threads = 1"),
# GAME_ARGS (to every game server and bot process, e.g. "--npcs 200 --state-bytes 64"),
# SNAP_ARGS (to snapshot servers only, e.g. "--io-threads 1"), PIN_BROKER / PIN_SERVERS /
# PIN_BOTS (taskset CPU lists, Linux).
#
# Clients on another machine: LISTEN (address the servers bind and clients dial, 127.0.0.1),
# BOTS_SSH (ssh destination that runs the bots) and BOTS_BIN (arena-bots there, default
# ./arena-bots). Staleness then compares two clocks: synchronize them (PTP) and report the
# error, or measure it on one machine.
#
# BROKER_VM: which system runs the broker (P, PD), always the same program and compiler, from
# unikernel/ (see its README): "bare" on this host, "linux" in a trimmed Linux VM, "hermit" as a
# unikernel. Empty (default): $BIN/pubsub-server on this host. VM_SMP: virtual cores (2, for one
# worker and one I/O thread). VM_TAP, VM_ADDR, VM_GW: the VM's network, see unikernel/boot.sh;
# without VM_TAP it goes through QEMU's user-mode network, for tests only.
#
# IDLE (s, 0): measure the idle host this long first, to subtract it from the energy.
#
# Writes bots-<s>.json per session, the processes' logs, and summary.json: CPU seconds of the
# broker and of all game servers over the measured window, and per-bot means of the bots'
# reports. Bots' own CPU is not part of the condition's cost. On Linux, `host` has the whole
# host's busy CPU seconds and package joules (see host.sh); they include the bots unless
# BOTS_SSH runs them elsewhere (`bots_on_host`).
# Unquoted optional flags below vanish when empty instead of passing "".
# Remote commands are meant to expand here.
# shellcheck disable=SC2086,SC2029
set -euo pipefail

cond=${1:?condition S, S0, P or PD}
k=${2:?session count}
n=${3:-50}
here=$(cd "$(dirname "$0")" && pwd)
out=${4:-$here/../results/w3/$cond-k$k-$(date +%Y%m%d-%H%M%S)}
warmup=${WARMUP:-5}
duration=${DURATION:-20}
bin=${BIN:-$here/../bin}
arena_bin=${ARENA_BIN:-$here/target/release}
stamp=${STAMP:+--stamp}
listen=${LISTEN:-127.0.0.1}
idle=${IDLE:-0}
vm=${BROKER_VM:-}
# shellcheck source=arena/host.sh
source "$here/host.sh"
mkdir -p "$out"
cd "$out"
out=$PWD
# For campaign.py: what the run is doing, and its processes.
phase() { echo "$1" >phase.tmp && mv phase.tmp phase; }
phase idle

pids=()
cleanup() { for p in ${pids[@]+"${pids[@]}"}; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

# Runs a command pinned to a CPU list when taskset exists and the list is set. Call it in
# the background only: it execs, so $! is the command itself (whose CPU time we read).
pin() {
    local cpus=$1
    shift
    if [[ -n $cpus ]] && command -v taskset >/dev/null; then exec taskset -c "$cpus" "$@"; else exec "$@"; fi
}

# CPU seconds (user + system) a process has used so far.
cpu_s() {
    if [[ -r /proc/$1/stat ]]; then
        # Fields after the ")" of the command name: utime and stime are the 12th and 13th.
        awk -v hz="$(getconf CLK_TCK)" '{ sub(/.*\) /, ""); print ($12 + $13) / hz }' "/proc/$1/stat"
    else
        # macOS: [[hh:]mm:]ss.cc
        ps -o time= -p "$1" | awk -F: '{ s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; print s }'
    fi
}

now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
calc() { awk "BEGIN { print $1 }"; }

# Waits for a file the program logging to $2 writes when it is up.
wait_for() {
    for _ in $(seq 100); do [[ -s $1 ]] && return; sleep 0.1; done
    echo "no $1 after 10 s: $(grep -av '^ *|* *^*$' "$2" | tail -3 | tr '\n' ' ')" >&2
    exit 1
}

idle_energy="" idle_busy=null idle_j=null
if [[ $idle != 0 ]]; then
    idle_energy=$(energy_read)
    idle_busy=$(host_busy_s)
    sleep "$idle"
    idle_j=$(energy_j "$idle_energy" "$(energy_read)")
    idle_busy=$(diff_or_null "$idle_busy" "$(host_busy_s)")
fi

phase start
# Fails the run when a program that should be running is gone.
still_up() { kill -0 "$1" 2>/dev/null && return; echo "a program died: $2: $(tail -2 "$2" | tr '\n' ' ')" >&2; exit 1; }

broker=""
servers=()
bot_args=()
case $cond in
P | PD)
    {
        echo "listen = \"$listen:4433\""
        echo 'server_tokens = ["t"]'
        [[ $cond == PD ]] && echo "xor_delta_keyframe = ${XOR_K:-30}"
        if [[ -n ${BROKER_TOML:-} ]]; then printf "%b\n" "$BROKER_TOML"; fi
    } >broker.toml
    xor=""
    [[ $cond == PD ]] && xor=--xor-delta
    broker_addr=$listen:4433
    uk=$here/../unikernel
    case $vm in
    "")
        pin "${PIN_BROKER:-}" "$bin/pubsub-server" --config broker.toml --dev --dev-cert-out cert.der \
            >broker.log 2>&1 &
        ;;
    bare)
        pin "${PIN_BROKER:-}" "$uk/work/kernel/target/x86_64-unknown-linux-gnu/release/broker" \
            "$(od -An -v -tx1 broker.toml | tr -d ' \n')" >broker.log 2>&1 &
        ;;
    linux | hermit)
        # Inside the VM the broker takes every address it has.
        sed -i.host 's/^listen.*/listen = "0.0.0.0:4433"/' broker.toml
        [[ -n ${VM_TAP:-} ]] && { VM_ADDR=${VM_ADDR:-10.0.5.3/24}; export VM_ADDR; broker_addr=${VM_ADDR%/*}:4433; }
        SMP=${VM_SMP:-2} FORWARD=$listen pin "${PIN_BROKER:-}" "$uk/boot.sh" broker "$vm" "$out/broker.toml" \
            >broker.log 2>&1 &
        ;;
    *)
        echo "unknown BROKER_VM $vm (bare, linux or hermit)" >&2
        exit 2
        ;;
    esac
    broker=$!
    pids+=("$broker")
    if [[ -n $vm ]]; then
        # The certificate is built into the program.
        cp "${VM_CERT:-$uk/work/kernel/examples/broker/cert.der}" cert.der
        for _ in $(seq 300); do grep -aq "broker up" broker.log && break; sleep 0.1; done
        grep -aq "broker up" broker.log || { echo "the broker did not start:" >&2; tail -5 broker.log >&2; exit 1; }
    else
        wait_for cert.der broker.log
    fi
    for ((s = 0; s < k; s++)); do
        pin "${PIN_SERVERS:-}" "$bin/arena-server" --token t --broker "$broker_addr" --cert cert.der \
            --sessions "$k" --session "$s" --report-s 2 ${stamp} ${xor} ${GAME_ARGS:-} \
            >"server-$s.log" 2>&1 &
        servers+=($!)
        pids+=($!)
    done
    sleep 1
    for ((s = 0; s < k; s++)); do bot_args[s]="--broker $broker_addr --cert cert.der ${xor}"; done
    ;;
S | S0)
    nodelta=""
    [[ $cond == S0 ]] && nodelta=--no-delta
    for ((s = 0; s < k; s++)); do
        pin "${PIN_SERVERS:-}" "$arena_bin/arena-snapshot-server" \
            --listen "$listen:$((4440 + s))" --cert-out "snap-$s.der" --report-s 2 ${stamp} ${nodelta} \
            ${GAME_ARGS:-} ${SNAP_ARGS:-} >"server-$s.log" 2>&1 &
        servers+=($!)
        pids+=($!)
        wait_for "snap-$s.der" "server-$s.log"
        bot_args[s]="--snapshot $listen:$((4440 + s)) --cert snap-$s.der"
    done
    ;;
*)
    echo "unknown condition $cond (S, S0, P or PD)" >&2
    exit 2
    ;;
esac

remote=${BOTS_SSH:-}
if [[ -n $remote ]]; then
    remote_dir=$(ssh "$remote" 'mktemp -d')
    scp -q ./*.der "$remote:$remote_dir/"
fi
bots=()
for ((s = 0; s < k; s++)); do
    args="${bot_args[s]} --bots $n --warmup $warmup --duration $duration"
    args+=" --label w3-$cond-k$k-s$s ${GAME_ARGS:-}"
    if [[ -n $remote ]]; then
        # Resolve the binary before entering the run's directory. The report comes back on stdout.
        ssh "$remote" "b=\$(realpath ${BOTS_BIN:-./arena-bots}) && cd $remote_dir && exec \$b $args" \
            >"bots-$s.json" 2>"bots-$s.err" &
    else
        pin "${PIN_BOTS:-}" "$arena_bin/arena-bots" $args --out "bots-$s.json" 2>"bots-$s.err" &
    fi
    bots+=($!)
done

jq -n --arg broker "$broker" --arg servers "${servers[*]}" --arg bots "${bots[*]}" '
    { broker: $broker, servers: $servers, bots: $bots }
    | map_values(split(" ") | map(select(. != "") | tonumber))' >pids.json
phase warmup

# The bots measure from the end of their warmup; sample the servers' CPU at the same edges.
sleep "$warmup"
[[ -n $broker ]] && still_up "$broker" broker.log
for ((s = 0; s < k; s++)); do still_up "${servers[s]}" "server-$s.log"; done
phase measure
t0=$(now)
e0=$(energy_read)
h0=$(host_busy_s)
b0=0
[[ -n $broker ]] && b0=$(cpu_s "$broker")
s0=0
for p in "${servers[@]}"; do s0=$(calc "$s0 + $(cpu_s "$p")"); done
for p in "${bots[@]}"; do wait "$p"; done
t1=$(now)
[[ -n $broker ]] && still_up "$broker" broker.log
for ((s = 0; s < k; s++)); do still_up "${servers[s]}" "server-$s.log"; done
e1=$(energy_read)
h1=$(host_busy_s)
b1=0
[[ -n $broker ]] && b1=$(cpu_s "$broker")
s1=0
for p in "${servers[@]}"; do s1=$(calc "$s1 + $(cpu_s "$p")"); done

phase finish
[[ -n $remote ]] && ssh "$remote" "rm -r $remote_dir"

# Servers' 2 s reports (JSON lines) that fall entirely in the bots' measured window.
{ grep -h '^{' server-*.log || true; } | jq -s . >frames.json
jq -s --arg cond "$cond" --argjson k "$k" --argjson n "$n" \
    --argjson window "$(calc "$t1 - $t0")" --argjson t0 "$t0" --argjson t1 "$t1" --slurpfile frames frames.json \
    --arg game "${GAME_ARGS:-}" --arg snap "${SNAP_ARGS:-}" --arg vm "$vm" \
    --argjson host_busy "$(diff_or_null "$h0" "$h1")" --argjson host_j "$(energy_j "$e0" "$e1")" \
    --argjson idle_s "$idle" --argjson idle_j "$idle_j" --argjson idle_busy "$idle_busy" \
    --argjson bots_on_host "$([[ -n $remote ]] && echo false || echo true)" \
    --argjson broker "$(calc "$b1 - $b0")" --argjson servers "$(calc "$s1 - $s0")" '
    def mean(f): (map(f) | add) / length;
    {
      condition: $cond, sessions: $k, players_per_session: $n, window_s: $window,
      # When the CPU and energy counters were read.
      window_unix_ms: [($t0 * 1000 | floor), ($t1 * 1000 | floor)],
      game_args: $game, snap_args: $snap, broker_vm: $vm,
      cpu_s: { broker: $broker, servers: $servers, total: ($broker + $servers) },
      cores: (($broker + $servers) / $window),
      host: {
        bots_on_host: $bots_on_host, busy_s: $host_busy, energy_j: $host_j,
        idle: (if $idle_s > 0 then { s: $idle_s, busy_s: $idle_busy, energy_j: $idle_j } else null end),
        net_w: (if $host_j != null and $idle_j != null
                then $host_j / $window - $idle_j / $idle_s else null end)
      },
      per_bot_per_s: {
        udp_rx_bytes: mean(.per_bot_per_s.udp_rx_bytes),
        udp_rx_packets: mean(.per_bot_per_s.udp_rx_packets),
        states: mean(.per_bot_per_s.states),
        feed: mean(.per_bot_per_s.feed)
      },
      mean_visible_players: mean(.mean_visible_players),
      mean_visible_npcs: mean(.mean_visible_npcs // 0),
      # Mean per-tick time over the servers'"'"' 2 s reports inside the window.
      frame_us: (
        (map(.window_unix_ms[0]) | max) as $from | (map(.window_unix_ms[1]) | min) as $to
        | [$frames[0][] | select(.unix_ms - 2000 >= $from - 100 and .unix_ms <= $to + 100)]
        | if length == 0 then null else {
            reports: length,
            sim: mean(.sim_us_per_tick), replication: mean(.replication_us_per_tick),
            compare: mean(.compare_us_per_tick), pairs: mean(.pairs_per_tick // 0)
          } end
      ),
      # States received over those the visible entities (and the bot itself) should have sent.
      delivered: mean(.per_bot_per_s.states /
        ((.mean_visible_players + (.mean_visible_npcs // 0) + 1) * .scenario.tick_hz)),
      # Worst session, ms; null unless STAMP=1.
      staleness_ms: (map(.state_staleness_ms | values) | if length == 0 then null else {
          p50: (map(.p50) | max), p99: (map(.p99) | max), max: (map(.max) | max) } end),
      disconnects: (map(.disconnects) | add)
    }' bots-*.json >summary.json
cat summary.json
