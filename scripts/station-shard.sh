#!/usr/bin/env bash
# Runs shard I of N of the station package's tests under the race detector:
# every Nth test of the package's own list, so each test is in exactly one
# shard and a new test is in one without a change here.
#
#   scripts/station-shard.sh I N [-n]    (-n: print the shard's tests only)
set -euo pipefail
i=$1 n=$2
[[ $i =~ ^[0-9]+$ && $n =~ ^[0-9]+$ ]] && ((i >= 1 && i <= n)) || { echo "station-shard: want I N with 1 <= I <= N" >&2; exit 2; }
pkg=./internal/station/
all=$(go test -race -list . "$pkg")
names=$(awk -v i="$i" -v n="$n" '/^(Test|Fuzz|Example)/ && ++k % n == i % n' <<<"$all")
[[ -n $names ]] || { echo "station-shard: no tests in shard $i/$n" >&2; exit 1; }
if [[ ${3:-} == -n ]]; then
  echo "$names"
  exit
fi
echo "station-shard $i/$n: $(wc -l <<<"$names") tests"
go test -race -count=1 -timeout 25m -run "^($(paste -sd'|' <<<"$names"))\$" "$pkg"
