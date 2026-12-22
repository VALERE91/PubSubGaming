# shellcheck shell=bash
# Whole-host measurements for w3.sh (Linux; sourced). Per-process CPU misses the kernel's
# interrupt work and splits a VM's cost over several threads, so conditions are compared on
# what the host spends: busy CPU time, and package energy.

POWERCAP=${POWERCAP:-/sys/class/powercap}
PROC_STAT=${PROC_STAT:-/proc/stat}

# Busy CPU seconds of the host since boot (guest time is already in user); nothing off Linux.
host_busy_s() {
    [[ -r $PROC_STAT ]] || return 0
    awk -v hz="$(getconf CLK_TCK)" '$1 == "cpu" { print ($2 + $3 + $4 + $7 + $8 + $9) / hz }' "$PROC_STAT"
}

# "<counter µJ> <counter range µJ>" per CPU package; nothing without readable RAPL counters.
# AMD exposes them under the intel-rapl name too. Linux lets only root read energy_uj: allow it
# with `sudo chmod a+r /sys/class/powercap/intel-rapl:*/energy_uj` (until reboot).
energy_read() {
    local z
    for z in "$POWERCAP"/intel-rapl:*; do
        # Packages only: core and uncore subzones (intel-rapl:0:0) are part of them.
        [[ ${z##*/} == intel-rapl:*:* || ! -r $z/energy_uj ]] && continue
        echo "$(<"$z/energy_uj") $(<"$z/max_energy_range_uj")"
    done
}

# Joules between two energy_read outputs, each counter wrapping at most once; "null" if none.
energy_j() {
    [[ -n $1 && -n $2 ]] || { echo null; return; }
    paste -d' ' <(echo "$1") <(echo "$2") |
        awk '{ d = $3 - $1; if (d < 0) d += $2; j += d } END { printf "%.3f\n", j / 1e6 }'
}

# b - a, or "null" if either is empty.
diff_or_null() { if [[ -n $1 && -n $2 ]]; then awk "BEGIN { printf \"%.3f\n\", $2 - $1 }"; else echo null; fi; }
