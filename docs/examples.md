# Examples

Walkthroughs you can run, from one simulated process to a channel on a
real chain.

Sections 1 to 6 and 8 run on loopback against a local test chain. Its
faucet mints every coin, so no real coin is spent. Section 7 spends a real
chain's coin. It uses documentation addresses where yours will differ.

Run commands from the repository root. Output is shortened. Channel ids,
txids, times and timing-dependent amounts differ on every run. Run state
goes under `state/`, which git ignores.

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

Build first. Modules come from the public Go module proxy.

```sh
make build        # every command into bin/
```

If you installed with `go install` or from a release tarball, drop the
`bin/` prefix.

## 1. The simulation

```sh
bin/bflow-sim
```

One process runs everything on a virtual clock: a local test chain with
its API and faucet, a payee, a payer, a verify-only agent and the
funded-state feed. It then runs a second channel for the refund path, and a
sovereign link. It prints the channel, a table per period and 39
invariants. It exits non-zero if any invariant fails. It takes a few
seconds.

```text
main channel 8700d1d19a811722 (bound mode, usage-v1, prepay; payer 02540319a515c4f9, payee 0289957849c4fe6d)
  paid 26498 sat in 4 on-chain settlements for a reconciled floor of 26498 sat; prepaid headroom left at close: 0 sat ...

main channel, per period (bytes are delivered egress; sat at the example rate of 1 sat per 1,000 egress bytes)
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

From period 8 the payer withholds commitments. Once its prepaid headroom
is spent, the gate throttles (period 10). Period 11's delivery is cut to the
feed's token bucket. A top-up commitment restores `funded` at once
(period 12).

Variants:

```sh
bin/bflow-sim -v                                  # every station event as it happens
mkdir -p state/sim
bin/bflow-sim -periods 20 -state-dir state/sim    # more periods; keep the state files
```

## 2. Payee, payer and agent as separate processes

The daemons run the same code as the simulation, one process each. This
walkthrough uses a `flow5-v1` contract, which `bflow-sim contract` makes a
sovereign-mode half-channel. Its synthetic meter needs no input file. Both
sides meter the same synthetic link with the same seed. Start each process
in the background of one shell, or in its own terminal:

```sh
mkdir -p state

# The local test chain and faucet, on 127.0.0.1:18332. The payer's
# deposits are faucet coins.
bin/bflow-sim chain 2> state/chain.log &

# The payee: lane on 127.0.0.1:9600, feed and tee on 127.0.0.1:9601.
bin/bflow-payee -lab-key payee -state-dir state/payee -meter flow5:link-a-b:7 \
    -feed-file state/funded.json -escalations state/escalations.jsonl 2> state/payee.log &

# A proposal with 5-second periods, effective in 15 seconds; start the payer
# within that time.
bin/bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s > state/proposal.json
bin/bflow-payer -lab-key payer -contract state/proposal.json -state state/payer.json \
    -meter flow5:link-a-b:7 -close-after 45s 2> state/payer.log &

# The verify-only agent: the channel id from the proposal, the payee's
# identity key from its start line; its feed on 127.0.0.1:9602.
CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/proposal.json)
PAYEE_KEY=$(sed -n 's/.*identity \([0-9a-f]*\),.*/\1/p' state/payee.log)
bin/bflow-agent -payee-key "$PAYEE_KEY" -channel "$CHANNEL" -chain 127.0.0.1:18332 \
    -meter flow5:link-a-b:7 -feed-file state/agent-funded.json 2> state/agent.log &
```

`-settle-delay` and `-payee-settle-delay` set how long each side waits for
a late meter record. Left unset, each is 30 s or half the contract's
period, whichever is shorter. With this walkthrough's 5-second periods
both are 2.5 s. A value set by hand must be under the period.

`-channel` repeats. An edge with several channel consumers runs one agent
with one `-channel` per channel, and one feed lists them all. `-meter` is
required. `-meter none` verifies nothing owed, as in the real-chain example
below, where nothing is gated.

The payer proposes and the payee accepts. Once the payee has counter-signed
its refund, the payer funds leg 1. Commitments and summaries then flow every
period. Settlements appear in the payee's log as legs roll. After 45
seconds the payer closes and exits `0`:

```sh
grep -E " settlement | close " state/payee.log
```

```text
... payee 51e92203 settlement           leg 1 settled by seq 1 (leg_roll): 10000 sat to the payee key, txid 0a331a90...
... payee 51e92203 settlement           leg 2 settled by seq 5 (leg_roll): 10260 sat to the payee key, txid 79fc4c0c...
... payee 51e92203 close                channel closed: seq 0xFFFFFFFF paid 21 sat to the close key, txid 5545d6c6...
```

The close pays the settled floor to the payee's derived
`"<channel_id> close"` key, never a reused output. Here the last roll had
already paid everything owed, so the close pays only its 21-satoshi token.
What the payer prepaid beyond the settled floor comes back in a credit
refund. The payer verifies that refund on chain before it treats the leg as
settled.

```sh
tail -4 state/payer.log
```

```text
... payer 51e92203 credit_returned      leg 3: the payee returned 8285 sat of unused prepaid credit with seq 4294967295, txid 17868551..., to the payer's "51e92203... credit-refund 3" key: SPV verified to depth 1
... payer 51e92203 settlement_verified  leg 3 settled by seq 4294967295, txid 5545d6c6...: SPV verified to depth 1
... payer 51e92203 close                channel closed on-chain
bflow-payer: channel closed
```

The agent holds no private key. Its log shows it install each leg from
the payee's signed descriptor and see each `LEG_SETTLED`. It verifies the
close from the close key in the payee's signed key windows. Its feed
(`state/agent-funded.json`) then reads `"gate":"closed"`. Stop the rest
with an interrupt:

```sh
kill -INT %1 %2 %4     # chain, payee and agent (the payer has exited)
```

**A payer meter that reads low.** Give the payer
`-meter flow5:link-a-b:7:9990`, which reads 0.1% low. Reconciliation
measures each side's change from the last settled cumulative, so the gap
grows. In a run with 5-second periods, the payer's periods were flagged
beyond the 1% tolerance from period 10. A dispute was raised every three
flagged periods. The lower cumulative still settled every period.

**Resume.** The payer and payee write their state files after every step.
Restart either with the same flags and it resumes the channel. The payer
ignores `-contract` once `state/payer.json` exists. Once the channel has
closed, the payer refuses `-contract` with that file and names it. A new
contract needs a new `-state` path.

## 3. Reading the funded-state feed

While section 2 runs, the payee serves its gate on `127.0.0.1:9601` and
the agent serves its own on `127.0.0.1:9602`:

```sh
curl -s http://127.0.0.1:9601/v1/funded
```

```json
{"channels":{"51e92203...":{"gate":"funded","interval_sec":5,"payer":"02540319...","schema":"flow5-v1","since":"2026-12-27T19:44:52Z","stale_windows":1,"state":"funded","subjects":["link-a-b"]}},"credit_window_ms":5000,"generated_at":"2026-12-27T19:45:29Z","payers":{"02540319...":{"channels":["51e92203..."],"gate":"funded","since":"2026-12-27T19:44:52Z","state":"funded"}},"publishers":{},"subjects":{"link-a-b":{"since":"2026-12-27T19:44:52Z","state":"funded"}},"throttle":{"bytes_per_second":8333,"packets_per_second":10},"v":1}
```

One payer, with the gate's inputs per channel:

```sh
PAYER_KEY=$(sed -n 's/.*"payer":{"identity_key":"\([0-9a-f]*\)".*/\1/p' state/proposal.json)
curl -s "http://127.0.0.1:9601/v1/funded?payer=$PAYER_KEY"
```

```json
{"action":"funded","channels":[{"action":"funded","channel_id":"51e92203...","escalated":false,"inputs":{"best_sat":17825,"lookahead_sat":2722,"owed_sat":9564,"summaries":["916b0bc7...","f988b0fd..."]},"payer":"02540319...","reason":"funded","schema":"flow5-v1","since":"2026-12-27T19:44:52Z","stale":false,"state":"funded","subjects":["link-a-b"],"under_capped":false}],"credit_window_ms":5000,"gate":"funded","generated_at":"2026-12-27T19:45:29Z","payer":"02540319...","since":"2026-12-27T19:44:52Z","v":1}
```

One subject, from the agent. It reached the same state from public keys
alone:

```sh
curl -s "http://127.0.0.1:9602/v1/funded?subject=link-a-b"
```

```json
{"since":"2026-12-27T19:44:53Z","state":"funded","subject":"link-a-b"}
```

A key the strict key gate refuses returns `400`. An unknown payer or
subject returns `404`:

```sh
curl -s -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:9601/v1/funded?payer=00"          # 400
curl -s -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:9601/v1/funded?subject=nobody"    # 404
```

The same document is written to the `-feed-file` paths every tick. After
the close it reads `"gate":"closed","state":"dropped"`:

```sh
cat state/funded.json state/agent-funded.json
```

The tee the agent follows is plain HTTP too. The payer or the payee signs
every record in it. An agent on another host reads it over HTTPS instead
([configuration.md](configuration.md#the-payees-tee-over-https)):

```sh
curl -s "http://127.0.0.1:9601/v1/tee?channel=$CHANNEL&since=0" | head -c 400
```

## 4. A rate schedule of your own

Both sides must hold the schedule that the contract pins by hash. Write
the schedule in canonical form with no trailing newline, so its SHA-256 is
the ref. Then pin it in the proposal:

```sh
printf '%s' '{"prices":{"egress.bytes":{"per":1000,"sat":2}},"rounding":"ceil","schema":"bflow-rates-v1"}' > state/rates.json
REF=$(sha256sum state/rates.json | cut -d' ' -f1)
bin/bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s \
  | sed "s/\"rate_schedule_ref\":\"[0-9a-f]*\"/\"rate_schedule_ref\":\"$REF\"/" > state/proposal.json
```

Then run the chain, payee and payer as in section 2. Add
`-schedule state/rates.json` to both daemons. Use a fresh `-state` path for
the payer and `-state-dir` for the payee. At 2 satoshis per 1,000 egress
bytes, the floor per period is double the example schedule's. A payee that
does not hold the pinned schedule rejects the proposal with
`rate_schedule_not_held`.

## 5. The bgateway seam test

`internal/seam` runs bgateway's `bgw-router` and `bgw-pub` binaries
against a payee, a payer and a verify-only agent on a bound `gateway-v1`
channel. The router's usage tap feeds the payee and the agent. The agent's
feed gates the router. Two tests run it:

- `TestBgatewayRouterSeam` judges the publisher by the feed's `publishers`
  member.
- `TestBgatewayChannelSeam` registers the publisher's channel in the
  router's `funded.channels`. The router's door then judges each batch on
  the channel's own entry (bgateway's `docs/bflow-seam.md`, "Channel
  senders: the door").

`bgw-pub` publishes from a home that holds a proven sheet. The home's
identity key is the publisher key of every batch, so it is also the
channel's payer key. The tests read it from the home. They skip unless
`BGW_SEAM_BIN` names a directory with both binaries and `BGW_SEAM_HOME`
names such a home.

The channel runs on a local test chain inside the test process. The router
takes the home's sheet under `-trust-any-root`, so the sheet may come from
any test chain. Each test spends about 250 of the home's stamps.

With the bgateway repository checked out beside this one, and a home made
with `bgw-pub chain init`, `chain fund` and `chain mint`:

```sh
mkdir -p state/bgw-bin
(cd ../bgateway && go build -o ../bflow/state/bgw-bin/ ./cmd/bgw-router ./cmd/bgw-pub)
BGW_SEAM_BIN=$PWD/state/bgw-bin BGW_SEAM_HOME=/path/to/bgw-home \
  go test -count=1 -v -run TestBgateway ./internal/seam
```

```text
=== RUN   TestBgatewayRouterSeam
    bgateway_test.go:427: funded: payee owed 84 sat, best 300, reconciled 3; tap reads 65 records 3 refused 0
    bgateway_test.go:462: throttled: gate lapsed, 32 refused unfunded_throttle so far
    bgateway_test.go:486: dropped: delinquent, owed 286 of 300 sat committed
    bgateway_test.go:511: resumed: full rate after 2s (0 samples not funded while the headroom estimate rebuilt)
    bgateway_test.go:537: resumed: payee reconciled 13, best seq 2 cumulative 387 sat, 1 settlements, flagged [], disputes 0; agent reconciled 13 gate funded
--- PASS: TestBgatewayRouterSeam (27.40s)
=== RUN   TestBgatewayChannelSeam
    bgateway_test.go:427: funded: payee owed 62 sat, best 300, reconciled 3; tap reads 50 records 2 refused 0
    bgateway_test.go:462: throttled: gate lapsed, 33 refused unfunded_throttle so far
    bgateway_test.go:486: dropped: delinquent, owed 298 of 300 sat committed
    bgateway_test.go:511: resumed: full rate after 2s (0 samples not funded while the headroom estimate rebuilt)
    bgateway_test.go:522: door decisions: funded 163, slow 32, stopped 24, stale 0
    bgateway_test.go:537: resumed: payee reconciled 14, best seq 2 cumulative 396 sat, 1 settlements, flagged [], disputes 0; agent reconciled 14 gate funded
--- PASS: TestBgatewayChannelSeam (28.01s)
```

A publisher that withholds commitments is throttled (slowed) at the
router, then dropped (stopped). It is forwarded again once it commits more
than it had, even if some of its credit was left when it was dropped. In
the channel test, the router's door decisions move from `funded` to `slow`
to `stopped` and back to `funded`.

Two more seam tests run in every `go test ./...`, with no other checkout:

- `TestBoundModeListenerRecords` feeds records in the 1BSV listener's usage
  record shape through reconciled periods to a mined settlement.
- `TestListenerShapeUnchanged` checks bflow's field-for-field copy of that
  record against `meter.UsageWire`. It also compares the copy with the
  listener's own source when a checkout of it sits beside this repository
  or `BFLOW_LISTENER_DIR` names one. Otherwise it skips that comparison.

The recorded fixtures the tests read are in the repository:

- under `testdata/`: the golden contract, key derivations and canonical
  JSON vectors ([testdata/README.md](../testdata/README.md));
- `internal/enforce/testdata/feed-v1.json`: the funded-state feed;
- `internal/leaf/testdata/`: one leaf per schema and a proof;
- `internal/meter/testdata/`: recorded meter input, `usage-records.jsonl`
  in the listener's record shape and `bgw-tap.jsonl` from the bgateway
  tap.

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

The published image is `ghcr.io/lightwebinc/bflow:<version>`. Use it in
place of `bflow:dev` below to skip the build. The image holds every command
in `/usr/local/bin` and runs as `nonroot`. Its default command is the
simulation. Name any other command to run it:

```sh
docker run --rm bflow:dev                    # bflow-sim
docker run --rm bflow:dev bflow-payee -h
```

**One network namespace, not a Docker network.** By design, every bflow
listener and client refuses an address that is not a loopback IP literal.
So the daemons cannot talk across a user-defined Docker network:

```sh
docker run --rm bflow:dev bflow-sim chain -listen 0.0.0.0:18332
# bflow-sim chain: labchain: address is not a loopback IP literal: "0.0.0.0:18332"
```

They can run in separate containers that share one network namespace, so
loopback is common to all of them. The chain container owns the namespace,
and the others join it. A bind mount, written as your own user, carries the
proposal, the state files and the feed files:

```sh
mkdir -p state/ctr
RUN="docker run -d --network container:bflow-chain --user $(id -u):$(id -g) -v $PWD/state/ctr:/work -w /work"

docker run -d --name bflow-chain bflow:dev bflow-sim chain
$RUN --name bflow-payee bflow:dev bflow-payee -lab-key payee -state-dir payee -meter flow5:link-a-b:7 -feed-file funded.json
docker run --rm bflow:dev bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s > state/ctr/proposal.json
$RUN --name bflow-payer bflow:dev bflow-payer -lab-key payer -contract proposal.json -state payer.json -meter flow5:link-a-b:7 -close-after 45s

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

The image's stop signal is SIGINT, which the daemons handle, so
`docker stop` shuts them down at once.

## 7. A channel on a real chain

The same three daemons on a real chain. They need a header source for
SPV, a broadcaster with the ARC interface, a chain view, and a BRC-100
wallet to fund the leg ([configuration.md](configuration.md#a-real-chain)).

This walkthrough is for a **private test chain**. `-regtest` holds each
header to its own target and allows the test keys. It spends the chain's
coin: the wallet pays 7,100 satoshis plus its own fee. What the channel does
not spend stays at keys derived from the payer's identity key. Nothing here
returns it to the wallet.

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
    $REAL 2> state/real/payee.log &

# A proposal with a 1,000 sat prepay cap, so that a 6,000 sat deposit is
# enough. The payer meters nothing: it only pays.
bin/bflow-sim contract -interval 5 -in 15s | sed 's/"prepay_cap_sat":10000/"prepay_cap_sat":1000/' > state/real/proposal.json

# The payer: the wallet funds leg 1, within a budget of exactly one leg
# (deposit 6,000 + funding fee 100 + 1,000).
bin/bflow-payer -lab-key payer -contract state/real/proposal.json -state state/real/payer.json \
    -deposit 6000 -close-after 100s $REAL \
    -wallet json+http://127.0.0.1:3321 -wallet-budget 7100 2> state/real/payer.log &

# The verify-only agent reads the chain tip from the same header source.
CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/real/proposal.json)
PAYEE_KEY=$(sed -n 's/.*identity \([0-9a-f]*\),.*/\1/p' state/real/payee.log)
bin/bflow-agent -payee-key "$PAYEE_KEY" -channel "$CHANNEL" -header-source http://127.0.0.1:8090 -regtest \
    -meter none -feed-file state/real/agent-funded.json 2> state/real/agent.log &
```

The payer asks the wallet for the leg's coin. Once the payee has
counter-signed the refund, it sends the funding transaction and waits for a
block. It signs one commitment of 1,000 satoshis of headroom and closes after
100 seconds. Nothing was metered, so the close pays the payee only the 21
satoshis its transaction needs, and the rest goes back to the payer. It exits
`0` once it has verified the mined close by SPV. The run takes the 100
seconds plus the wait for two blocks.

After three periods the payee asks to settle the leg, which needs a second
funded leg. The budget covers only one. So the payer logs the refusal once,
and the channel stays on its first leg until the close:

```text
... payee 19a354bd settle_intent        leg 1: trigger elapsed fired (owed on leg 1000 sat), asking for leg 2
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
... payer 19a354bd close                close commitment signed: nothing owed on leg 1, cumulative 21 pays the 21 sat close token over period 16 (payer_close)
... payer 19a354bd settlement_verified  leg 1 settled by seq 4294967295, txid 023430b9...: SPV verified to depth 1
... payer 19a354bd close                channel closed on-chain
```

```sh
kill -INT %1 %3     # payee and agent (the payer has exited)
```

Common errors:

| You see | Why |
| --- | --- |
| `-header-source needs -settle and -chain-view`, exit 2 | a payee or payer on a real chain needs all three |
| `-lab-key is a key anyone can derive; on a real chain it is allowed only with -regtest`, exit 2 | use `-key-file` anywhere but a private test chain |
| `header source ...: tip header ...: headers: header fails its proof of work`, exit 2 | a test chain's header source that serves header fields, without `-regtest` |
| `wallet: realchain: wallet budget reached` in the payer's log | the next leg would take more than `-wallet-budget`; restart with a larger one to let legs roll |
| `wallet: wirewallet: the wallet URL must be loopback`, exit 2 | the wallet must be on this host |
| `wallet: it is on the wrong network: it says ...`, exit 2 | use a wallet of the chain's network: `mainnet`, or `testnet` with `-regtest` |
| `the wallet has not said which network it is on` in the log | the program runs and no payment is asked of the wallet; start the wallet, and unlock it if it is locked |
| `the wallet may have paid and the payment is not held; not asking again` | the payer holds and asks the wallet for nothing; the line names the key id the coin is at. The hold outlives a restart: look for the payment in the wallet, then start once with `-wallet-clear-hold "<key id>"` |
| `contract_dead` in the payer's log | no first leg was under way within 30 minutes of the acceptance; propose a new channel |
| `broadcast ... failed, kept for retry` | the broadcaster or the network did not take a transaction; it is sent again every tick |

**The live tests.** Each test in `internal/realchain` runs a whole channel
or link on a real chain from fresh keys. They are skipped unless asked for.
Each channel test takes about 7,100 satoshis from the wallet:

| Test | What it runs |
| --- | --- |
| `TestLiveChannel` | a wallet payment, the funding, three paid periods, the close, and a check of the mined settlement by SPV from the header source; the payee then collects: it spends the settlement's commitment token (output 0) to its own key, and the test waits for that spend to be mined |
| `TestLiveRoll` | the same across a leg roll (about 14,200 satoshis, two legs): the payee asks to settle leg 1, the wallet funds leg 2, the payer pays on leg 2 before leg 1's settlement is mined and the gate stays funded; the close and a read-only audit follow |
| `TestLiveReanchor` | the funding, two settlements by cooperative re-anchor with the wallet asked once, the close; then the keyless audit of both state files from a chain that only reads, a leaf proven against a mined re-anchor, and a claim that finds nothing left to do |
| `TestLiveClaim` | the same two re-anchors, then a payer that goes silent: the claim, from the payee's state file on a chain of its own, settles the last leg and waits for the block; the audit follows |
| `TestLiveNet` | a sovereign link that net-settles: station A pays the net of period 1 and station B the reversal of period 2, each in one transaction from its own wallet payment (about 2,000 satoshis in all); the test waits until each is mined and the payee holds its Merkle proof and acknowledges it, both stations hold the same txid and height, a chain that only reads audits them, and both stations close once period 3, the one holding the close time, is reconciled; station B then collects period 1: it spends that transaction's commitment token to its own key, and the test waits for that spend to be mined |
| `TestLiveNetHosts` | the same link as `bflow-station` runs it, over two hosts: a restart before the first net payment is mined, an outage of the lanes, and a close by one side (asks the wallet for 3,200 satoshis, plus the wallet's own fees) |
| `TestLivePrepaidHosts` | two hosts that prepay each other: a leg each way, a second leg opened before the first is used up, a restart with its funding sent, an outage of the lanes, and a close by one side that ends both halves (asks the wallet for 21,100 satoshis a leg, at most 253,200, plus the wallet's own fees; a deposit never used is not collected) |

```sh
BFLOW_LIVE=1 BFLOW_LIVE_REGTEST=1 \
BFLOW_LIVE_HEADERS=http://127.0.0.1:8090 \
BFLOW_LIVE_SETTLE=arcade:http://192.0.2.10:8080 \
BFLOW_LIVE_VIEW=asset:http://192.0.2.11:8090 \
BFLOW_LIVE_WALLET=json+http://127.0.0.1:3321 \
BFLOW_LIVE_KEYS=$HOME/bflow-live-keys \
go test -count=1 -run TestLiveChannel -v ./internal/realchain/
```

Name `TestLiveRoll`, `TestLiveReanchor`, `TestLiveClaim`, `TestLiveNet$` or
`TestLiveNetHosts` in `-run` for the others. Add `-timeout 2h` for
`TestLiveNetHosts`. The tests mine nothing. They wait for the chain's
own blocks, up to `BFLOW_LIVE_WAIT` each (default `12m`).

`BFLOW_LIVE_KEYS` keeps the run's two identity keys in that directory
(mode 0600). They are the only way back to the coin the run leaves at their
derived keys. Without it, the keys are dropped and that coin is lost.

## 8. Re-anchor, claim and audit

Section 2 again, with a payer that settles by cooperative re-anchor. Then
the payer is killed, the payee's operator claims the open leg, and the
channel is audited with no key.

```sh
mkdir -p state/re
bin/bflow-sim chain 2> state/re/chain.log &
bin/bflow-payee -lab-key payee -state-dir state/re/payee -meter flow5:link-a-b:7 2> state/re/payee.log &
bin/bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s > state/re/proposal.json
bin/bflow-payer -lab-key payer -contract state/re/proposal.json -state state/re/payer.json \
    -meter flow5:link-a-b:7 -reanchor -reanchor-cap 100 2> state/re/payer.log &
sleep 55
```

`-reanchor-cap 100` lifts the cap on what a re-anchor may carry on. This
lets a short run re-anchor a leg that is still mostly unspent. Leave the cap
at its default in real use: the payee can hold up what a re-anchor carries
on ([protocol.md](protocol.md#what-a-re-anchor-puts-at-risk)).

The faucet pays for leg 1 only. Each time the payee asks to settle, the
settlement itself carries the next leg. The payer broadcasts the settlement
itself before it hands its signature to the payee:

```sh
grep " reanchor " state/re/payer.log | head -4
```

```text
... payer e338b29d reanchor             leg 1: re-anchor proposed at seq 1: it pays the settled floor (cumulative 21); the credit up to the best, 10000, rides on in the next leg
... payer e338b29d reanchor             leg 1: payee's signature verified, settlement 7d094f74... completed and held; refund of its output 1 (99679 sat, lock time 1146) sent for counter-signature
... payer e338b29d reanchor             leg 1: the refund of output 1 is held; settlement 7d094f74... is broadcast from this side before its signature is released
... payer e338b29d reanchor             leg 1: settlement 7d094f74... taken by the chain and released to the payee; commitments continue on leg 2 at once
```

A re-anchor pays only the settled floor. The first one comes before any
period is reconciled. So it pays only its 21-satoshi token, and the prepaid
credit rides on in the next leg.

Now the payer vanishes. Stop the payee daemon so that the claim owns the
state file. While the daemon runs, it holds a lock on its state directory,
and the claim is refused:

```sh
kill -KILL %3       # the payer
kill -INT %2        # the payee
CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/re/proposal.json)
bin/bflow-claim -lab-key payee -state state/re/payee/$CHANNEL.json -lab-mine 2> /dev/null
```

```text
leg 3 settled by seq 5 (claim): 10696 sat to the payee key, cumulative 20260 sat, txid 77fbacdd..., block 1005, 2 confirmations
```

The claim settles the newest commitment the payer signed. Its cumulative,
20260 sat, includes prepaid credit above the settled floor. The claim
returns that credit to the payer in a credit refund. The payee's log says
how much (`credit_returned`).

Run it again and nothing new is broadcast:

```text
no leg is open; the last settlement on file: leg 3 settled by seq 5 (claim): 10696 sat to the payee key, cumulative 20260 sat, txid 77fbacdd..., block 1005, 2 confirmations
```

A payer killed just after a re-anchor has not yet signed a commitment on
the new leg. The claim then says so, and the payer's refund recovers that
leg:

```text
leg 3: no commitment held, nothing is owed on it; the payer's refund recovers its deposit
```

The audit reads the payee's state file and the chain. It holds no key:

```sh
bin/bflow-audit -state state/re/payee/$CHANNEL.json
```

```text
channel bc84dd76... (payee state file), contract 2322974d...
7 periods rebuilt from the signed summaries (0 flagged), metered floor 16630 sat, prepay cap 10000 sat
leg 1 seq 1 reanchor   9ca932c0... block 1003 (4 conf): input 100000, paid 21, next leg 99679, fee 300; cumulative 21 against 0 metered through period 0
leg 2 seq 4 reanchor   ede3e356... block 1004 (3 conf): input 99679, paid 9543, next leg 89836, fee 300; cumulative 9564 against 9564 metered through period 4
leg 3 seq 5 commitment 77fbacdd... block 1005 (2 conf): input 89836, paid 10696, next leg 0, fee 300; cumulative 20260 against 11975 metered through period 5; 3630 sat of unused prepaid credit returned to the payer
ok: 3 settlements on chain to depth 1 pay 20260 sat, less 3630 sat of unused prepaid credit returned to the payer: 16630 sat net, as metered
```

Each leg's input is what the previous settlement left in output 1. A
re-anchor's cumulative equals the metered floor: it pays the settled floor
and nothing more. The claim settled a commitment that ran ahead of the
metered floor by prepaid headroom, within the prepay cap. At the claim the
payee had reconciled more periods than the commitment covers, so the
settled floor was 16630 sat. The 3630 sat above it went back to the payer
in a credit refund. So the net, 16630 sat, is below the claim's cumulative,
and the channel pays exactly what was metered
([protocol.md](protocol.md#prepaid-credit)).

A state file with no settlement yet has nothing to prove on chain. The
audit then says nothing was checked and exits `3`. It exits `1` when
something does not match, for example a state file with an edited amount:

```text
FINDING: settlement 2 (leg 2 seq 4, ede3e356553b): output 0 is 9543 sat on chain, 9443 sat on file
```

Prove one usage leaf from the state file. Then verify it with only the
contract, the proof and the chain:

```sh
bin/bflow-audit -state state/re/payee/$CHANNEL.json -prove 4:egress -out state/re/leaf.json
bin/bflow-audit -contract state/re/proposal.json -txid ede3e356... -proof state/re/leaf.json
```

```text
leaf proven against the usage root of settlement ede3e356... (seq 4, block 1004, 3 confirmations)
  usage root 448bc036...
  egress leaf {"bytes_ab":218270,"bytes_ab_cumulative":746724,...,"link":"link-a-b",...,"schema":"flow5-v1",...}
```

Prove the period that a settlement's audit line names ("through period 4"
here), and use that settlement's full txid. A leaf of another period does
not verify against it (`usage root mismatch`). A proof whose leaf was
altered is refused, and the command exits `1`.

```sh
kill -INT %1        # the chain
```

On a real chain, the same commands take `-header-source`, `-settle` and
`-chain-view` in place of `-chain`. `bflow-audit` takes no `-settle`
([configuration.md](configuration.md#bflow-claim)). The claim is not mined
on demand there: give `-wait` to stay until its block.
