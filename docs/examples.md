# Examples

Runnable walkthroughs of Pay-Per-Flow with bflow. Sections 1 to 6 and 8 run
on loopback and bflow's synthetic lab chain: every coin in them is minted by
the lab chain's faucet (faucet and coinbase: only on the synthetic lab
chain, for development and tests), and no real coin is involved. Section 7
runs a channel on a real chain and spends that chain's coin; it is shown
with documentation addresses in place of a private test chain's.

Commands run from the repository root; output is abridged. Run-specific
values (channel ids, txids, times, and amounts that depend on timing) differ
on every run. Lab state goes under `state/`, which git ignores.

| Section | Shows | Needs |
| --- | --- | --- |
| [1. The simulation](#1-the-simulation) | every part in one process, 39 invariants | nothing |
| [2. Separate processes](#2-payee-payer-and-agent-as-separate-processes) | chain, payee, payer and verify-only agent | nothing |
| [3. The funded-state feed](#3-reading-the-funded-state-feed) | the gate as HTTP and file | section 2 running |
| [4. Your own rates](#4-a-rate-schedule-of-your-own) | pinning a rate schedule by hash | nothing |
| [5. bgateway](#5-the-bgateway-seam-test) | a router gated by the feed | bgateway binaries and a funded home |
| [6. The container](#6-the-container) | the image | Docker |
| [7. A real chain](#7-a-channel-on-a-real-chain) | a channel on a test chain | header source, broadcaster, chain view, BRC-100 wallet |
| [8. Re-anchor, claim, audit](#8-re-anchor-claim-and-audit) | settling without new funding, an operator's claim, a keyless audit | nothing |

Build first (modules come from the public Go module proxy):

```sh
make build        # every command into bin/
```

With commands installed by `go install` or from a release tarball, drop
the `bin/` prefix.

## 1. The simulation

```sh
bin/bflow-sim
```

One process runs a lab chain with its HTTP API and faucet, a payee server, a
payer station, a verify-only agent and the funded-state feed, then a second
channel for the refund path and a sovereign link, on a virtual clock. It
prints the channel, a per-period table and 39 invariants, and exits non-zero
if any fails (a few seconds):

```text
main channel 8700d1d19a811722 (bound mode, usage-v1, prepay; payer 02540319a515c4f9, payee 0289957849c4fe6d)
  paid 26498 sat in 4 on-chain settlements for a reconciled floor of 26498 sat; prepaid headroom left at close: 0 sat ...

main channel, per period (bytes are delivered egress; sat at the LABELED EXAMPLE rate of 1 sat per 1,000 egress bytes)
  n      payee      payer div bp flag    floor     best     owed gate@end   gate@after leg stl
  1    2000000    1992000     40          1992     7987     2000 funded     funded       1   0
  ...
 10    2000000    2006000      0         19998    20671    20000 throttled  throttled    3   2
 11     499980     499980      0         20498    20671    20500 throttled  throttled    4   3
 12    2000000    1999997      0         22498    28740    22500 funded     funded       4   3

invariants
  ok   contract propose/reject/accept     first proposal rejected with a counter pinning the payee's schedule; counter accepted
  ok   refund counter-signed first        the payee's refund signature verified before the funding transaction was broadcast
  ...
  ok   close settlement                   seq 0xFFFFFFFF, output 0 5827 sat to the payee's derived close key, txid b4ca80c1cdc71bbe, SPV verified; 4 settlements, no output 0 key reused
  ...
  ok   gate closed                        feed: closed/dropped; the verify-only agent verified the close commitment and reads closed/dropped
  ...
  ok   sovereign link closed              both half-channels closed once period 6, the one holding the close time, was reconciled and paid; net settlement holds no channel funds
  ok   sovereign net transactions agreed  6 of 6 periods: 1 net transactions, the same txid and height on both stations, each settled to a fresh key; 5 periods paid nothing (netted to zero, or a change below the 546 sat minimum carried forward)
  ok   sovereign net payments sum         net payments through period 6 sum to -538 sat A to B, the reconciled difference is -538 sat

RESULT: PASS (39 of 39 invariants held)
```

From period 8 the simulation's payer withholds commitments. Once its
prepaid headroom is spent the gate throttles (period 10), period 11's
delivery is cut to the feed's token bucket, and a top-up commitment restores
`funded` at once (period 12).

Variants:

```sh
bin/bflow-sim -v                                  # every station event as it happens
mkdir -p state/sim
bin/bflow-sim -periods 20 -state-dir state/sim    # more periods; keep the state files
```

## 2. Payee, payer and agent as separate processes

The daemons run the same code as the simulation, one process each. This
walkthrough uses a `flow5-v1` contract (`bflow-sim contract` makes it a
sovereign-mode half-channel) because its synthetic meter needs no input
file; both sides meter the same synthetic link with the same seed. Start
each process in the background of one shell, or in its own terminal:

```sh
mkdir -p state

# The lab chain and faucet, on 127.0.0.1:18332. The payer's deposits are
# faucet coins (coinbase: only on the synthetic lab chain, for development
# and tests).
bin/bflow-sim chain 2> state/chain.log &

# The payee: lane on 127.0.0.1:9600, feed and tee on 127.0.0.1:9601.
bin/bflow-payee -lab-key payee -state-dir state/payee -meter flow5:link-a-b:7 -settle-delay 2s \
    -feed-file state/funded.json -escalations state/escalations.jsonl 2> state/payee.log &

# A proposal with 5-second periods, effective in 15 seconds; start the payer
# within that time.
bin/bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s > state/proposal.json
bin/bflow-payer -lab-key payer -contract state/proposal.json -state state/payer.json \
    -meter flow5:link-a-b:7 -payee-settle-delay 2s -close-after 45s 2> state/payer.log &

# The verify-only agent: the channel id from the proposal, the payee's
# identity key from its start line; its feed on 127.0.0.1:9602.
CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/proposal.json)
PAYEE_KEY=$(sed -n 's/.*identity \([0-9a-f]*\),.*/\1/p' state/payee.log)
bin/bflow-agent -payee-key "$PAYEE_KEY" -channel "$CHANNEL" -chain 127.0.0.1:18332 \
    -meter flow5:link-a-b:7 -feed-file state/agent-funded.json 2> state/agent.log &
```

`-settle-delay` and `-payee-settle-delay` are how long each side waits for
a late meter record. Both must be under the contract's period, and their
default (30 s) is not under the 5 seconds of this walkthrough: without
them the payer stops with `peer settle delay 30s must be at least 0 and
under the contract's period 5s`.

`-channel` repeats: an edge with several channel consumers runs one agent
with one `-channel` per channel, and its one feed lists them all. `-meter`
is required; `-meter none` (as in the real-chain example below, where
nothing is gated) verifies nothing owed.

The payer proposes, the payee accepts, the payer funds leg 1 once the payee
has counter-signed its refund, and commitments and summaries flow every
period. Settlements appear in the payee's log as legs roll, and after 45
seconds the payer closes and exits `0`:

```sh
grep -E " settlement | close " state/payee.log
```

```text
... payee 51e92203 settlement           leg 1 settled by seq 1 (leg_roll): 10000 sat to the payee key, txid 0a331a90...
... payee 51e92203 settlement           leg 2 settled by seq 5 (leg_roll): 10260 sat to the payee key, txid 79fc4c0c...
... payee 51e92203 close                channel closed: seq 0xFFFFFFFF paid 21 sat to the close key, txid 5545d6c6...
```

The close pays the payee's derived `"<channel_id> close"` key, never a
reused output. It pays the settled floor. Here nothing was owed above what
the last roll had already paid, so the close pays only the 21 satoshis of
its token, and what the payer had prepaid beyond the settled floor comes
back to it in a credit refund, which the payer verifies on chain before it
takes the leg as settled.

```sh
tail -4 state/payer.log
```

```text
... payer 51e92203 credit_returned      leg 3: the payee returned 8285 sat of unused prepaid credit with seq 4294967295, txid 17868551..., to the payer's "51e92203... credit-refund 3" key: SPV verified to depth 1
... payer 51e92203 settlement_verified  leg 3 settled by seq 4294967295, txid 5545d6c6...: SPV verified to depth 1
... payer 51e92203 close                channel closed on-chain
bflow-payer: channel closed
```

The agent's log shows it installing each leg from the payee's signed
descriptor and seeing each `LEG_SETTLED`, holding no private key; it
verifies the close from the close key in the payee's signed key windows,
and its feed (`state/agent-funded.json`) then reads `"gate":"closed"`. Stop the
rest with an interrupt:

```sh
kill -INT %1 %2 %4     # chain, payee and agent (the payer has exited)
```

**A payer meter that reads low.** Give the payer `-meter
flow5:link-a-b:7:9990` (0.1% low). Reconciliation measures each side's delta
from the previous settled cumulative, so the gap accumulates: in a run with
5-second periods the payer's periods were flagged beyond the 1% tolerance
from period 10 and a dispute was raised every three flagged periods. The
lower cumulative still settles every period.

**Resume.** The payer and payee write their state files after every step;
restart either with the same flags and it resumes the channel (the payer
ignores `-contract` once `state/payer.json` exists).

## 3. Reading the funded-state feed

While the walkthrough above runs, the payee serves its gate on
`127.0.0.1:9601` and the agent serves its own on `127.0.0.1:9602`:

```sh
curl -s http://127.0.0.1:9601/v1/funded
```

```json
{"channels":{"51e92203...":{"gate":"funded","interval_sec":5,"payer":"02540319...","schema":"flow5-v1","since":"2026-12-27T19:44:52Z","stale_windows":1,"state":"funded","subjects":["link-a-b"]}},"credit_window_ms":5000,"generated_at":"2026-12-27T19:45:29Z","payers":{"02540319...":{"channels":["51e92203..."],"gate":"funded","since":"2026-12-27T19:44:52Z","state":"funded"}},"publishers":{},"subjects":{"link-a-b":{"since":"2026-12-27T19:44:52Z","state":"funded"}},"throttle":{"bytes_per_second":8333,"packets_per_second":10},"v":1}
```

One payer, with the predicate's inputs per channel:

```sh
PAYER_KEY=$(sed -n 's/.*"payer":{"identity_key":"\([0-9a-f]*\)".*/\1/p' state/proposal.json)
curl -s "http://127.0.0.1:9601/v1/funded?payer=$PAYER_KEY"
```

```json
{"action":"funded","channels":[{"action":"funded","channel_id":"51e92203...","escalated":false,"inputs":{"best_sat":17825,"lookahead_sat":2722,"owed_sat":9564,"summaries":["916b0bc7...","f988b0fd..."]},"payer":"02540319...","reason":"funded","schema":"flow5-v1","since":"2026-12-27T19:44:52Z","stale":false,"state":"funded","subjects":["link-a-b"],"under_capped":false}],"credit_window_ms":5000,"gate":"funded","generated_at":"2026-12-27T19:45:29Z","payer":"02540319...","since":"2026-12-27T19:44:52Z","v":1}
```

One subject, from the agent (which reached the same state from public keys
alone):

```sh
curl -s "http://127.0.0.1:9602/v1/funded?subject=link-a-b"
```

```json
{"since":"2026-12-27T19:44:53Z","state":"funded","subject":"link-a-b"}
```

A key the strict gate refuses is `400`; an unknown payer or subject is
`404`:

```sh
curl -s -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:9601/v1/funded?payer=00"          # 400
curl -s -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:9601/v1/funded?subject=nobody"    # 404
```

The same document is written atomically every tick to the `-feed-file`
paths; after the close it reads `"gate":"closed","state":"dropped"`:

```sh
cat state/funded.json state/agent-funded.json
```

The tee the agent follows is plain HTTP too; every record in it is signed by
the payer or the payee:

```sh
curl -s "http://127.0.0.1:9601/v1/tee?channel=$CHANNEL&since=0" | head -c 400
```

## 4. A rate schedule of your own

Both sides must hold the schedule the contract pins by hash. Write the
schedule in canonical form without a trailing newline, so its SHA-256 is
the ref, and pin it in the proposal:

```sh
printf '%s' '{"prices":{"egress.bytes":{"per":1000,"sat":2}},"rounding":"ceil","schema":"bflow-rates-v1"}' > state/rates.json
REF=$(sha256sum state/rates.json | cut -d' ' -f1)
bin/bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s \
  | sed "s/\"rate_schedule_ref\":\"[0-9a-f]*\"/\"rate_schedule_ref\":\"$REF\"/" > state/proposal.json
```

Then run the chain, payee and payer as in section 2 with `-schedule
state/rates.json` on both daemons (and a fresh `-state` path for the payer
and `-state-dir` for the payee). At 2 satoshis per 1,000 egress bytes the
reconciled floor per period doubles against the example schedule. A payee
that does not hold the pinned schedule rejects the proposal with
`rate_schedule_not_held`.

## 5. The bgateway seam test

`internal/seam` runs bgateway's own `bgw-router` and `bgw-pub` binaries
against a payee server, a payer station and a verify-only agent on a bound
`gateway-v1` channel: the router's usage tap feeds the payee and the agent, and
the agent's feed gates the router. Two tests run it:
`TestBgatewayRouterSeam` judges the publisher by the feed's `publishers`
member, and `TestBgatewayChannelSeam` registers the publisher's channel in
the router's `funded.channels`, so the router's door judges each batch on
the channel's own entry (bgateway's `docs/bflow-seam.md`, "Channel
senders: the door").

`bgw-pub` publishes from a home that holds a proven sheet, and the home's
identity key is the publisher key of every batch, so it is the channel's
payer key too. The tests read it from the home and skip unless
`BGW_SEAM_BIN` names a directory holding both binaries and `BGW_SEAM_HOME`
names such a home. The channel itself runs on the synthetic lab chain in
the test process; the router takes the home's sheet under
`-trust-any-root`, so the sheet may come from any test chain. Each test
spends about 250 of the home's stamps. With the bgateway
repository checked out beside this one and a home made with `bgw-pub chain
init`, `chain fund` and `chain mint`:

```sh
mkdir -p state/bgw-bin
(cd ../bgateway && go build -o ../bflow/state/bgw-bin/ ./cmd/bgw-router ./cmd/bgw-pub)
BGW_SEAM_BIN=$PWD/state/bgw-bin BGW_SEAM_HOME=/path/to/bgw-home \
  go test -count=1 -v -run TestBgateway ./internal/seam
```

```text
=== RUN   TestBgatewayRouterSeam
    bgateway_test.go:427: funded: payee owed 35 sat, best 300, reconciled 3; tap reads 23 records 2 refused 0
    bgateway_test.go:462: throttled: gate lapsed, 32 refused unfunded_throttle so far
    bgateway_test.go:497: dropped: delinquent, owed 306 over best 300 sat; re-admitted on residual credit 0 time(s) before the credit was spent
    bgateway_test.go:523: resumed: full rate after 2s (0 samples not funded while the headroom estimate rebuilt)
    bgateway_test.go:549: resumed: payee reconciled 16, best seq 3 cumulative 357 sat, 1 settlements, flagged [], disputes 0; agent reconciled 16 gate funded
--- PASS: TestBgatewayRouterSeam (31.83s)
=== RUN   TestBgatewayChannelSeam
    bgateway_test.go:427: funded: payee owed 66 sat, best 300, reconciled 4; tap reads 39 records 2 refused 0
    bgateway_test.go:462: throttled: gate lapsed, 33 refused unfunded_throttle so far
    bgateway_test.go:497: dropped: delinquent, owed 302 over best 300 sat; re-admitted on residual credit 0 time(s) before the credit was spent
    bgateway_test.go:523: resumed: full rate after 2s (0 samples not funded while the headroom estimate rebuilt)
    bgateway_test.go:534: door decisions: funded 165, slow 32, stopped 24, stale 0
    bgateway_test.go:549: resumed: payee reconciled 16, best seq 2 cumulative 401 sat, 1 settlements, flagged [], disputes 0; agent reconciled 16 gate funded
--- PASS: TestBgatewayChannelSeam (31.83s)
```

The publisher that withholds commitments is throttled (slowed) at the
router, then dropped (stopped), and forwarded again once it commits; in the
channel test the router's door decisions move from `funded` to `slow` to
`stopped` and back to `funded`. The other two seam tests run
in every `go test ./...` with no other checkout: `TestBoundModeListenerRecords`
feeds records in the 1BSV listener's usage record shape through reconciled
periods to a mined settlement, and `TestListenerShapeUnchanged` checks
bflow's field-for-field mirror of that record against `meter.UsageWire`.
The second test also compares the mirror with the listener's own source
when a checkout of it sits beside this repository or `BFLOW_LISTENER_DIR`
names one, and skips that comparison otherwise.

The recorded fixtures the tests read are in the repository: the golden
contract, key derivations and canonical-JSON vectors under `testdata/`
([testdata/README.md](../testdata/README.md)), and per-package goldens
under `internal/*/testdata/`: the funded-state feed
(`internal/enforce/testdata/feed-v1.json`), one leaf per schema and a proof
(`internal/leaf/testdata/`), and recorded meter input
(`internal/meter/testdata/usage-records.jsonl` in the listener's record
shape, `bgw-tap.jsonl` from the bgateway tap).

## 6. The container

```sh
make docker-build     # docker build, tagged bflow:<version> and bflow:dev
make docker-smoke     # runs bflow-sim in bflow:dev, the image just built
```

```text
invariants
  ok   contract propose/reject/accept     first proposal rejected with a counter pinning the payee's schedule; counter accepted
  ...
RESULT: PASS (39 of 39 invariants held)
docker-smoke: PASS (bflow:dev)
```

The published image is `ghcr.io/lightwebinc/bflow:<version>`; use it in
place of `bflow:dev` below to skip the build. The image holds every command
in `/usr/local/bin`, runs as `nonroot`, and its default command is the
simulation; name any other command to run it:

```sh
docker run --rm bflow:dev                    # bflow-sim
docker run --rm bflow:dev bflow-payee -h
```

**One network namespace, not a Docker network.** Every bflow listener and
client refuses an address that is not a loopback IP literal, by design, so
the daemons cannot talk across a user-defined Docker network:

```sh
docker run --rm bflow:dev bflow-sim chain -listen 0.0.0.0:18332
# bflow-sim chain: labchain: address is not a loopback IP literal: "0.0.0.0:18332"
```

They can run in separate containers that share one network namespace, where
loopback is common to all of them. The chain container owns the namespace
and the others join it; a bind mount (written as your own user) carries the
proposal, the state files and the feed files:

```sh
mkdir -p state/ctr
RUN="docker run -d --network container:bflow-chain --user $(id -u):$(id -g) -v $PWD/state/ctr:/work -w /work"

docker run -d --name bflow-chain bflow:dev bflow-sim chain
$RUN --name bflow-payee bflow:dev bflow-payee -lab-key payee -state-dir payee -meter flow5:link-a-b:7 -settle-delay 2s -feed-file funded.json
docker run --rm bflow:dev bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s > state/ctr/proposal.json
$RUN --name bflow-payer bflow:dev bflow-payer -lab-key payer -contract proposal.json -state payer.json -meter flow5:link-a-b:7 -payee-settle-delay 2s -close-after 45s

CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/ctr/proposal.json)
PAYEE_KEY=$(docker logs bflow-payee 2>&1 | sed -n 's/.*identity \([0-9a-f]*\),.*/\1/p')
$RUN --name bflow-agent bflow:dev bflow-agent -payee-key "$PAYEE_KEY" -channel "$CHANNEL" -chain 127.0.0.1:18332 -meter flow5:link-a-b:7 -feed-file agent-funded.json

cat state/ctr/agent-funded.json    # the agent's feed: "gate":"funded"
docker wait bflow-payer            # 0 once the channel is closed on-chain
docker logs bflow-payer 2>&1 | tail -3
cat state/ctr/funded.json          # the payee's feed: "gate":"closed"
docker stop bflow-agent bflow-payee bflow-chain
docker rm bflow-agent bflow-payer bflow-payee bflow-chain
```

```text
... payer c46858b5 settlement_verified  leg 3 settled by seq 4294967295, txid 688de297...: SPV verified to depth 1
... payer c46858b5 close                channel closed on-chain
bflow-payer: channel closed
```

The image's stop signal is SIGINT, which the daemons handle, so `docker
stop` shuts them down at once.

## 7. A channel on a real chain

The same three daemons, on a real chain instead of the lab chain: a header
source for SPV, a broadcaster with the ARC interface, a chain view, and a
BRC-100 wallet that funds the leg
([configuration.md](configuration.md#a-real-chain)). This walkthrough is for
a **private test chain**: `-regtest` holds each header to its own target and
allows the lab keys. It spends the chain's coin: the wallet pays 7,100
satoshis plus its own fee, and what the channel does not spend stays at keys
derived from the payer's identity key. Nothing here returns it to the wallet.

You need, on that chain:

| Service | In this example |
| --- | --- |
| a header daemon (or another header source) | `http://127.0.0.1:8090` |
| a broadcaster with the ARC interface | `http://192.0.2.10:8080` |
| a node's asset API, as the chain view | `http://192.0.2.11:8090` |
| a BRC-100 wallet with coin, on this host | `json+http://127.0.0.1:3321` |

```sh
mkdir -p state/real
REAL="-header-source http://127.0.0.1:8090 -regtest -settle arcade:http://192.0.2.10:8080 -chain-view asset:http://192.0.2.11:8090"

# The payee. No -chain and no mining: it waits for the chain's own blocks.
bin/bflow-payee -lab-key payee -state-dir state/real/payee -feed-file state/real/funded.json \
    -settle-delay 2s $REAL 2> state/real/payee.log &

# A proposal with a 1,000 sat prepay cap, so that a 6,000 sat deposit is
# enough (LABELED EXAMPLE values). The payer meters nothing: it only pays.
bin/bflow-sim contract -interval 5 -in 15s | sed 's/"prepay_cap_sat":10000/"prepay_cap_sat":1000/' > state/real/proposal.json

# The payer: the wallet funds leg 1, within a budget of exactly one leg
# (deposit 6,000 + funding fee 100 + 1,000).
bin/bflow-payer -lab-key payer -contract state/real/proposal.json -state state/real/payer.json \
    -deposit 6000 -payee-settle-delay 2s -close-after 100s $REAL \
    -wallet json+http://127.0.0.1:3321 -wallet-budget 7100 2> state/real/payer.log &

# The verify-only agent reads the chain tip from the same header source.
CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/real/proposal.json)
PAYEE_KEY=$(sed -n 's/.*identity \([0-9a-f]*\),.*/\1/p' state/real/payee.log)
bin/bflow-agent -payee-key "$PAYEE_KEY" -channel "$CHANNEL" -header-source http://127.0.0.1:8090 -regtest \
    -meter none -feed-file state/real/agent-funded.json 2> state/real/agent.log &
```

The payer asks the wallet for the leg's coin, sends the funding transaction
once the payee has counter-signed the refund, and waits for a block. It
signs one commitment of 750 satoshis of headroom, closes after 100 seconds,
and exits `0` once it has verified the mined close by SPV. The run takes
the 100 seconds plus the wait for two blocks.

After three periods the payee asks to settle the leg, which needs a second
funded leg. The budget covers one, so the payer logs the refusal once and
the channel stays on its first leg until the close:

```text
... payee 19a354bd settle_intent        leg 1: trigger elapsed fired (owed on leg 750 sat), asking for leg 2
... payer 19a354bd error                wallet: realchain: wallet budget reached: 7100 sat asked, 7100 of 7100 already taken
```

Give `-wallet-budget 14200` to let the leg roll instead.

```sh
grep -E "wallet paid| funding | funded | close | settlement_verified " state/real/payer.log
```

```text
bflow-payer: wallet paid 7100 sat in 25c11bec... output 0, key id "bflow wallet 8c8151a216f30fde" (change of the funding goes to "bflow wallet 8c8151a216f30fde change")
... payer 19a354bd funding              leg 1 funding broadcast, txid de59b2f0...
... payer 19a354bd funded               leg 1 funded to depth, SPV verified; CHANNEL_FUNDED sent
... payer 19a354bd close                close commitment signed: cumulative 750 over period 16 (payer_close)
... payer 19a354bd settlement_verified  leg 1 settled by seq 4294967295, txid 023430b9...: SPV verified to depth 1
... payer 19a354bd close                channel closed on-chain
```

```sh
kill -INT %1 %3     # payee and agent (the payer has exited)
```

What to expect when a part is missing or wrong:

| You see | Why |
| --- | --- |
| `-header-source needs -settle and -chain-view`, exit 2 | a payee or payer on a real chain needs all three |
| `-lab-key is a key anyone can derive; on a real chain it is allowed only with -regtest`, exit 2 | use `-key-file` anywhere but a private test chain |
| `header source ...: tip header ...: headers: header fails its proof of work`, exit 2 | a test chain's header source that serves header fields, without `-regtest` |
| `wallet: realchain: wallet budget reached` in the payer's log | the next leg would take more than `-wallet-budget`; restart with a larger one to let legs roll |
| `wallet: wirewallet: the wallet URL must be loopback`, exit 2 | the wallet must be on this host |
| `the wallet may have paid and the payment is not held; not asking again` | the payer holds and asks the wallet for nothing; the line names the key id the coin is at. The hold outlives a restart: look for the payment in the wallet, then start once with `-wallet-clear-hold "<key id>"` |
| `contract_dead` in the payer's log | no first leg was under way within 30 minutes of the acceptance; propose a new channel |
| `broadcast ... failed, kept for retry` | the broadcaster or the network did not take a transaction; it is sent again every tick |

**The live tests.** `internal/realchain` has tests that each run a whole
channel or link on a real chain from fresh keys. They are skipped unless
asked for. Each channel test takes about 7,100 satoshis from the wallet:

| Test | What it runs |
| --- | --- |
| `TestLiveChannel` | a wallet payment, the funding, three paid periods, the close, and a check of the mined settlement by SPV from the header source; the payee then collects: it spends the settlement's commitment token (output 0) to its own key, and the test waits for that spend to be mined |
| `TestLiveRoll` | the same across a leg roll (about 14,200 satoshis, two legs): the payee asks to settle leg 1, the wallet funds leg 2, the payer pays on leg 2 before leg 1's settlement is mined and the gate stays funded; the close and a read-only audit follow |
| `TestLiveReanchor` | the funding, two settlements by cooperative re-anchor with the wallet asked once, the close; then the keyless audit of both state files from a chain that only reads, a leaf proven against a mined re-anchor, and a claim that finds nothing left to do |
| `TestLiveClaim` | the same two re-anchors, then a payer that goes silent: the claim, from the payee's state file on a chain of its own, settles the last leg and waits for the block; the audit follows |
| `TestLiveNet` | a sovereign link that net-settles: station A pays the net of period 1 and station B the reversal of period 2, each in one transaction from its own wallet payment (about 2,000 satoshis in all); the test waits until each is mined and the payee holds its Merkle proof and acknowledges it, both stations hold the same txid and height, a chain that only reads audits them, and both stations close once period 3, the one holding the close time, is reconciled; station B then collects period 1: it spends that transaction's commitment token to its own key, and the test waits for that spend to be mined |

```sh
BFLOW_LIVE=1 BFLOW_LIVE_REGTEST=1 \
BFLOW_LIVE_HEADERS=http://127.0.0.1:8090 \
BFLOW_LIVE_SETTLE=arcade:http://192.0.2.10:8080 \
BFLOW_LIVE_VIEW=asset:http://192.0.2.11:8090 \
BFLOW_LIVE_WALLET=json+http://127.0.0.1:3321 \
BFLOW_LIVE_KEYS=$HOME/bflow-live-keys \
go test -count=1 -run TestLiveChannel -v ./internal/realchain/
```

Name `TestLiveRoll`, `TestLiveReanchor`, `TestLiveClaim` or `TestLiveNet`
in `-run` for the others. The tests mine nothing and wait for the chain's
own blocks, up to `BFLOW_LIVE_WAIT` each (default `12m`).
`BFLOW_LIVE_KEYS` keeps the run's two identity keys in that directory
(mode 0600), which is the only way back to the coin the run leaves at
their derived keys. Without it the keys are dropped and that coin is gone.

## 8. Re-anchor, claim and audit

The walkthrough of section 2 again, with a payer that settles by cooperative
re-anchor. Then the payer is killed, the payee's operator claims the open
leg, and the channel is audited with no key.

```sh
mkdir -p state/re
bin/bflow-sim chain 2> state/re/chain.log &
bin/bflow-payee -lab-key payee -state-dir state/re/payee -meter flow5:link-a-b:7 -settle-delay 2s 2> state/re/payee.log &
bin/bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s > state/re/proposal.json
bin/bflow-payer -lab-key payer -contract state/re/proposal.json -state state/re/payer.json \
    -meter flow5:link-a-b:7 -payee-settle-delay 2s -reanchor -reanchor-cap 100 2> state/re/payer.log &
sleep 55
```

`-reanchor-cap 100` lifts the cap on what a re-anchor may carry on, so that
this short run re-anchors a leg that is still mostly unspent. Leave the cap
at its default outside a walkthrough: what a re-anchor carries on can be
held up by the payee
([protocol.md](protocol.md#what-a-re-anchor-puts-at-risk)).

The wallet (here the lab faucet) pays for leg 1 only. Each time the payee
asks to settle, the settlement itself carries the next leg. The payer
broadcasts the settlement itself before it hands its signature to the
payee:

```sh
grep " reanchor " state/re/payer.log | head -4
```

```text
... payer e338b29d reanchor             leg 1: re-anchor proposed at seq 1: it pays the settled floor (cumulative 21); the credit up to the best, 10000, rides on in the next leg
... payer e338b29d reanchor             leg 1: payee's signature verified, settlement 7d094f74... completed and held; refund of its output 1 (99679 sat, lock time 1146) sent for counter-signature
... payer e338b29d reanchor             leg 1: the refund of output 1 is held; settlement 7d094f74... is broadcast from this side before its signature is released
... payer e338b29d reanchor             leg 1: settlement 7d094f74... taken by the chain and released to the payee; commitments continue on leg 2 at once
```

A re-anchor pays the settled floor only. The first one comes before any
period is reconciled, so it pays the 21 satoshis of its token and the
prepaid credit rides on in the next leg.

Now the payer vanishes, and the payee daemon is stopped so that the claim
owns the state file (while the daemon runs, the claim is refused: the
daemon holds a lock on its state directory):

```sh
kill -KILL %3       # the payer
kill -INT %2        # the payee
CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/re/proposal.json)
bin/bflow-claim -lab-key payee -state state/re/payee/$CHANNEL.json -lab-mine 2> /dev/null
```

```text
leg 4 settled by seq 9 (claim): 10141 sat to the payee key, cumulative 28982 sat, txid 20b4cdfe..., block 1006, 2 confirmations
```

Run it again and nothing new is broadcast:

```text
no leg is open; the last settlement on file: leg 4 settled by seq 9 (claim): 10141 sat to the payee key, cumulative 28982 sat, txid 20b4cdfe..., block 1006, 2 confirmations
```

A payer killed just after a re-anchor has signed no commitment on the new
leg yet. The claim then says so, and the payer's refund recovers that leg:

```text
leg 4: no commitment held, nothing is owed on it; the payer's refund recovers its deposit
```

The audit reads the payee's state file and the chain, and holds no key:

```sh
bin/bflow-audit -state state/re/payee/$CHANNEL.json
```

```text
channel e338b29d... (payee state file), contract 1ed78195...
9 periods rebuilt from the signed summaries (0 flagged), metered floor 21323 sat, prepay cap 10000 sat
leg 1 seq 1 reanchor   7d094f74... block 1003 (5 conf): input 100000, paid 21, next leg 99679, fee 300; cumulative 21 against 0 metered through period 0
leg 2 seq 4 reanchor   256404aa... block 1004 (4 conf): input 99679, paid 9543, next leg 89836, fee 300; cumulative 9564 against 9564 metered through period 4
leg 3 seq 8 reanchor   8669a5e0... block 1005 (3 conf): input 89836, paid 9277, next leg 80259, fee 300; cumulative 18841 against 18841 metered through period 8
leg 4 seq 9 commitment 20b4cdfe... block 1006 (2 conf): input 80259, paid 10141, next leg 0, fee 300; cumulative 28982 against 21323 metered through period 9
ok: 4 settlements on chain to depth 1 pay 21323 sat, as metered
```

Each leg's input is the amount the settlement before it left in output 1.
A re-anchor's cumulative equals the metered floor: it pays the settled
floor and nothing more. The claim settled a commitment that runs ahead of
the metered floor by prepaid headroom, within the prepay cap; the credit
above the floor went back to the payer in a credit refund, so the channel
pays exactly what was metered ([protocol.md](protocol.md#prepaid-credit)).
A state file with no settlement yet has nothing to prove on chain: the
command says that nothing was checked and exits `3`. It exits `1` when
something does not match, for example a state file whose recorded amount
was edited:

```text
FINDING: settlement 2 (leg 2 seq 4, 256404aac24e): output 0 is 9543 sat on chain, 9443 sat on file
```

One usage leaf, proven from the state file and then verified with only the
contract, the proof and the chain:

```sh
bin/bflow-audit -state state/re/payee/$CHANNEL.json -prove 4:egress -out state/re/leaf.json
bin/bflow-audit -contract state/re/proposal.json -txid 256404aa... -proof state/re/leaf.json
```

```text
leaf proven against the usage root of settlement 256404aa... (seq 4, block 1004, 4 confirmations)
  usage root 448bc036...
  egress leaf {"bytes_ab":218270,"bytes_ab_cumulative":746724,...,"link":"link-a-b",...,"schema":"flow5-v1",...}
```

Prove the period a settlement's audit line names ("through period 4"
here) and use that settlement's full txid; a leaf of another period does
not verify against it (`usage root mismatch`). A
proof whose leaf was altered is refused and the command exits `1`.

```sh
kill -INT %1        # the chain
```

On a real chain the same commands take `-header-source`, `-settle` and
`-chain-view` in place of `-chain`, and `bflow-audit` takes no `-settle`
([configuration.md](configuration.md#bflow-claim)). There the claim is not
mined on demand: give `-wait` to stay until its block.
