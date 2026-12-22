#!/usr/bin/env bash
# Checks host.sh against made-up counters. Usage: arena/host_test.sh
set -euo pipefail
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
export POWERCAP=$dir PROC_STAT=$dir/stat
# shellcheck source=arena/host.sh
source "$(dirname "$0")/host.sh"
eq() { [[ $1 == "$2" ]] || { echo "got '$1', expected '$2'" >&2; exit 1; }; }

eq "$(host_busy_s)" ""
eq "$(energy_read)" ""
eq "$(energy_j "" "")" null
eq "$(diff_or_null "" 3)" null
eq "$(diff_or_null 1.5 3)" 1.500

hz=$(getconf CLK_TCK)
echo "cpu $hz $hz $hz 999999 999999 $hz $hz $hz 777 0" >"$dir/stat"
echo "cpu0 5 5 5 5 5 5 5 5 0 0" >>"$dir/stat"
eq "$(host_busy_s)" 6 # not idle, iowait or guest

for z in 0 1 0:0; do
    mkdir "$dir/intel-rapl:$z"
    echo 10000000 >"$dir/intel-rapl:$z/max_energy_range_uj"
    echo 9000000 >"$dir/intel-rapl:$z/energy_uj"
done
a=$(energy_read)
echo 9500000 >"$dir/intel-rapl:0/energy_uj" # +0.5 J
echo 1000000 >"$dir/intel-rapl:1/energy_uj" # wrapped: +2 J
echo 9900000 >"$dir/intel-rapl:0:0/energy_uj" # subzone: ignored
eq "$(energy_j "$a" "$(energy_read)")" 2.500
echo ok
