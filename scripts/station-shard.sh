#!/usr/bin/env bash
# Runs shard I of N of the station package's tests under the race detector.
# The long tests named here are dealt out first, the longest first, there and
# back over the shards (1..N, N..1, and so on); then every Nth of the others
# in the package's own list. Each test is in exactly one shard, and a new test
# is in one without a change here: a name below only keeps long ones apart.
#
#   scripts/station-shard.sh I N [-n]    (-n: print the shard's tests only)
set -euo pipefail
i=$1 n=$2
[[ $i =~ ^[0-9]+$ && $n =~ ^[0-9]+$ ]] && ((i >= 1 && i <= n)) || { echo "station-shard: want I N with 1 <= I <= N" >&2; exit 2; }
pkg=./internal/station/
long="TestPrepaidCrashAfterEverySend
TestPrepaidCloseInRunningPeriod
TestPrepaidCrashAtEverySave
TestNetWaitOverRestarts
TestPrepaidDowntime
TestUnsignedServiceIsBounded
TestNetModel
TestCloseEndThenPeerReturns
TestPrepaidPaysAfterRefund
TestPrepaidCloseLegRefused
TestCloseWaitsForOwnMeter
TestPrepaidCrashAtEarlyEnd
TestPrepaidEndedHalfHearsClose
TestPrepaidWaitsWithNoLeg
TestPrepaidReturnsToEndedLink
TestPrepaidTwoNeighborsOneDead
TestPrepaidBothWaysManyRolls
TestPrepaidCloseSignedOnSettledLeg
TestPayeeComesBack
TestEndedLegModel
TestForgivenOverSettlements
TestPrepaidQuietHalf
TestCloseResendsSlowly
TestPrepaidStopsSigning
TestPrepaidNeighborReturns
TestNetMeterBehind
TestPrepaidClosedWaitsForSettlement
TestPrepaidSettlementHeardLate
TestPrepaidPaidAfterDroppedSettlement
TestPrepaidGoneEndsWhenFinal
TestIdleCloseCountsNoReturn
TestPrepaidCrashAtProposal"
all=$(go test -race -list . "$pkg")
names=$(awk -v i="$i" -v n="$n" -v long="${long//$'\n'/ }" '
  /^(Test|Fuzz|Example)/ { all[++m] = $1; have[$1] = 1 }
  END {
    for (j = 1; j <= split(long, l); j++) if (have[l[j]] && !seen[l[j]]++) {
      r = k++ % (2 * n)
      if ((r < n ? r + 1 : 2 * n - r) == i) print l[j]
    }
    for (j = 1; j <= m; j++) if (!seen[all[j]] && ++o % n == i % n) print all[j]
  }' <<<"$all")
[[ -n $names ]] || { echo "station-shard: no tests in shard $i/$n" >&2; exit 1; }
if [[ ${3:-} == -n ]]; then
  echo "$names"
  exit
fi
echo "station-shard $i/$n: $(wc -l <<<"$names") tests"
go test -race -count=1 -timeout 25m -run "^($(paste -sd'|' <<<"$names"))\$" "$pkg"
