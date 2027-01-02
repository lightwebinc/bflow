# Architecture

bflow implements **Pay-Per-Flow**: two-party BSV payment channels that
settle what two independent meters agree on. This page maps how bflow is
built. [protocol.md](protocol.md) walks the protocol section by section.
[seams.md](seams.md) lists what an operator or integrator adds.

One settlement core serves two modes. The contract's `arrangement.mode`,
`leaf_schema` and `subjects` select the behavior. The packages are the same
in both.

By default bflow runs on a local test chain ([below](#the-local-test-chain)). The
daemons can run on a real chain instead ([A real chain](#a-real-chain)).
The stations are the same in both. Only the chain behind them changes.

![The payer and payee stations exchange meter summaries, commitments and settlement notices over the payment lane; the payee settles on chain, publishes its gate on the funded-state feed, and serves every signed record on the tee](figures/stations.svg)

## Modes

### Bound mode

The payer is a consumer or a publisher. The payee is the operator, or the
router for bgateway. `bflow-payee` is the operator's channel service and
holds the payee key. `bflow-agent` is a verify-only edge agent: it runs its
own meter, reconciles both signed summary streams and serves its own gate,
with no private key.

| Leaf schema | Source | Subjects |
| --- | --- | --- |
| `usage-v1` | the 1BSV listener's usage record | consumer ids |
| `gateway-v1` | the bgateway router's usage tap | publisher identity keys |

### Sovereign mode

Two stations run the same software and meter both directions of a link.
Each station pays for the carriage it receives and is paid for what it
sends (`station.Sovereign`). Each funds its own deposits. The leaf schema
is `flow5-v1`, subjects are link ids, and the meter is synthetic
(`meter.Flow5Synth`).

| Discipline | How a link settles |
| --- | --- |
| `prepay` | two funded half-channels, each settling its own legs |
| `net-settle` (contract v4) | one net transaction per period from the net payer's wallet, checked by the net payee against its own net summary (`Sovereign.Step`); half-channels hold no deposit |

Net-settle in short ([protocol.md](protocol.md#net-settlement-sovereign)
has the rules):

- A period is paid only when the payee holds its net transaction with a
  Merkle proof that checks against the payee's own headers.
- Replacements spend the coin of the first transaction, so at most one
  mines.
- Deadlines count blocks on the payee's own headers. An unproven or
  unrecorded period throttles the gate `settle_blocks` blocks after it ends
  and lapses it `settle_blocks * stale_windows` blocks later. A stalled tip
  lapses nothing.
- A close notice settles one final period on both stations. It goes out
  even when the link closes before period 1 ends.
- After an outage the two sides exchange the summaries they missed, in
  order, and pay every period once ([protocol.md](protocol.md#after-an-outage)).

Only a process that runs the net step accepts a net-settle contract
(`station.Config.NetSettle`). That is a `Host` (the `bflow-station` daemon),
`bflow-sim` or the tests. `bflow-payer` and `bflow-payee` refuse one at
start.

### A station with many channels

A `station.Host` serves many channels in one process, one neighbor each.
One payee `Server` holds every channel on which a neighbor pays the station.
For each neighbor it pays the station attaches its own payer half
(`Host.Attach`). `Host.Step`, looped by `Host.Run`, steps every channel and
then each net-settle neighbor's `Sovereign.Step`. A neighbor set to prepay
(`Neighbor.Prepay`) has no net step: its two halves are ordinary prepay
channels, and the host only carries their close
([protocol.md](protocol.md#sovereign-mode)).

The relation on a link (RFC 9234: customer, provider, peer) sets the terms,
not the format. The default is net-settle. A customer with no standing, and
any neighbor set to prepay, gets prepay (`Neighbor.Discipline`). `Neighbor.ScheduleRef`, when set, is the
rate schedule every contract from that neighbor must pin.

| Refusal | When |
| --- | --- |
| `not_a_neighbor` | the key is not a neighbor |
| `discipline_not_for_relation` | the discipline is not the one set for the link |
| `rate_not_for_relation` | the contract pins another schedule |
| `neighbor_has_open_net_channel` | the neighbor already has an open net-settle channel |
| `previous_channel_not_settled` | the neighbor's attached payer half, open or closed, is not final |
| `terms_not_mirror_of_payer_half` | the period terms differ from the attached, open payer half |

- **Pairing.** Before any period is netted, the paid half records its payer
  half (`net_pays`), then the payer half records its paid half
  (`net_paid`). Each pairs only with the recorded half, also after a
  restart. With nothing recorded, a payer half pairs only when the neighbor
  has exactly one open, unbound net channel. A `net_paid` naming a channel
  the server does not hold is an error.
- **Isolation.** Each channel has its own lock, state file, gate and
  ledger. One neighbor's error or lapse affects only that neighbor.
- **Closing.** A paid half closes only with its payer half
  (`Sovereign.closeIfPaid`). If a crash leaves the paid half open, the next
  step closes it once the payer half is closed and final. `Host.ClosePaidOf`
  does the same for an old payer state file beside `pays.state`.
- **Changing channels.** `Host.Attach` refuses to replace a payer half that
  is not final or whose paid half is open. Close, wait until final, attach
  a new half, then admit the neighbor's new channel.

## Stations

A **station** is one side of one channel (`internal/station.Station`). It is
safe for concurrent use, with one lock per channel.

| Station | Command | Holds | Does |
| --- | --- | --- | --- |
| payer `Station` | `bflow-payer` | the payer key and a wallet | proposes, opens legs, meters, reconciles, signs commitments, checks settlements, refunds, closes |
| payee `Server` | `bflow-payee` | the payee key | accepts contracts and runs one `Station` per channel: checks funding, verifies commitments, gates, settles, serves the feed and the tee |
| `Agent` | `bflow-agent` | public keys only | follows the tee, verifies, reconciles, gates, serves its own feed |
| `Host` | `bflow-station` | the station key and its payer halves | one payee server for all neighbors, plus each net-settle step and the close of each prepaid link |
| `Sovereign` | in `Host`, `bflow-sim` | both halves of one station | computes the net summary; for net-settle, pays and verifies net transactions |

A payee server limits what unfunded proposals can cost it
(`station.Limits`). The defaults:

| Limit | Default |
| --- | --- |
| stations per server | 4,096 |
| unfunded contracts | 64 |
| unfunded contracts per payer | 2 |
| accepted contracts per connection | 4 |
| time to fund the first leg | 1 hour, then the contract and its state file expire |

## The payment lane

`internal/lane` carries every Pay-Per-Flow message over TCP on loopback.

| Part | Rule |
| --- | --- |
| Frames | 4-byte big-endian length, checked before allocation (default limit 1 MiB) |
| Envelopes | canonical JSON `{body, channel_id, lane_seq, nonce, sender, sig, ts, type, v}`, signed by the sender's identity key |
| Session | BRC-103 mutual authentication by default (go-sdk `auth.Peer`); `-session plain` keeps the bare lane |
| Replay | `lane_seq` strictly increasing per channel and sender; `ts` within 5 minutes; BRC-103 nonces, or a saved window of 1,024 envelope nonces on the plain lane |
| Connections | loopback only; 10-minute idle deadline, 256-frame outbox, 16 bad messages allowed, at most 64 per listener |

The signature uses `[2, "metered channel"]`, key id `"<channel_id> lane"`,
counterparty anyone, over SHA-256(`"channel-lane-v1"` || the canonical
envelope without `sig`). Anyone with the sender's identity key can verify
it. So signed summaries and contracts serve as dispute evidence.

Under BRC-103 the payer accepts only the contract's payee key. The payee
treats the payer's key as proven once its first signed message verifies.
Every envelope must come from the session's peer.

| Group | Messages |
| --- | --- |
| contract | `CONTRACT_PROPOSE`, `CONTRACT_ACCEPT`, `CONTRACT_REJECT` |
| legs | `CHANNEL_OPEN`, `CHANNEL_OPEN_ACK`, `CHANNEL_FUNDED`, `SETTLE_INTENT`, `LEG_SETTLED`, `CREDIT_RETURNED`, `CLOSE` |
| payment | `METER_SUMMARY` (version 5: in pages past 1,024 leaves), `COMMITMENT`, `COMMITMENT_RESULT` |
| re-anchor | `REANCHOR_PROPOSE`, `REANCHOR_SIGNED`, `REANCHOR_COMPLETE` |
| net settlement | `NET_SETTLEMENT`, `NET_ACK`, `NET_REFUSED`, `NET_CREDIT_OWED`, `NET_CREDIT_RETURNED` |
| tee only | `LEG_DESCRIPTOR`, `KEY_WINDOW` (payee-signed, for the agent) |

## Channel lifecycle

There is one channel per payer and payee. The payee server keys stations by
channel id and refuses a channel id a payer already used.

### 1. Contract

The payer sends `CONTRACT_PROPOSE`, a canonical version 3, 4 or 5 contract
([configuration.md](configuration.md#contract-file)). The payee checks that
it names this payee, that the channel id is new for this payer, that it
holds the pinned rate schedule, and its own policy. Under version 5 each
side must also hold every agreement document the contract names (`terms`)
before it proposes or accepts. It answers `CONTRACT_ACCEPT` or
`CONTRACT_REJECT {reason, counter?}`. A payer takes a counter only within
what its operator agreed to (`-accept-counter-schedule`).

Under version 5 the contract also fixes seven party limits for both sides:
`safety_blocks`, `min_refund_blocks`, `reanchor_cap_bp`, `refusal_budget`,
`freshness_sec`, `dispute_after_flags` and `header_stale_sec`. Under
versions 3 and 4 each station sets its own. A payee refuses a version 5
contract whose limits are looser than its own
(`party_limits_not_acceptable`); stricter ones govern.

### 2. Leg open

1. The payer builds the funding transaction and the refund.
2. `CHANNEL_OPEN` carries the unsigned refund and the payer's signature.
3. The payee checks the refund and answers `CHANNEL_OPEN_ACK` with its
   signature.
4. Only then does the payer broadcast the funding and send `CHANNEL_FUNDED`
   with Atomic BEEF.
5. The payee verifies it by SPV to `confirmation_depth` before it counts any
   commitment.

### 3. Commitments

Payment leads service. The first commitment (seq 1) goes out before any
service. It is pure prepaid credit, by default the whole `prepay_cap_sat`.
Each later `COMMITMENT` satisfies:

```text
rate(summary) <= cumulative_sat <= rate(summary) + prepay_cap_sat
```

The payee runs the cheapest checks first and ECDSA last, and keeps the best
commitment. Settlement pays the settled floor. The headroom is credit, never
payment, and unused credit goes back to the payer
([protocol.md](protocol.md#prepaid-credit)).

### 4. Legs

A commitment spends the funding output, so a settlement ends its leg.

1. The payee's trigger sends `SETTLE_INTENT`.
2. The payer opens leg k+1.
3. Once k+1 is funded to depth, the payee settles leg k at its best
   commitment and sends `LEG_SETTLED`.
4. The payer moves to k+1 when that message names its last commitment on
   leg k ([protocol.md](protocol.md#legs)).

Credit above the floor carries over as leg k+1's base. Service does not
pause: leg k keeps counting until k+1 is confirmed. The payer also opens
k+1 early when leg k nears its deposit.

**Cooperative re-anchor.** Rolling legs wait for a new funding transaction
at every settlement. A payer started with `-reanchor` avoids that. The
settlement of leg k carries leg k+1 as output 1, a new 2-of-2 with the rest
of the deposit. The payee signs first. The payer gets the new leg's refund
counter-signed, broadcasts the settlement, and only then releases its
signature. Commitments continue at once, with no wallet call and no block
wait. If either side goes silent, both give up after `ReanchorWait` and fall
back to a rolling leg.

Re-anchor is opt-in and capped at 10% of the deposit by default. A payee
that signs the settlement twice can hold up what it carries
([protocol.md](protocol.md#what-a-re-anchor-puts-at-risk)).

### 5. Close

The payer sends `CLOSE {reason}` and a close commitment with seq
`0xFFFFFFFF`. It pays the payee's fresh BRC-42 key `"<channel_id> close"`,
so the contract carries no fixed close output. The payee broadcasts it,
closes the gate and sends `LEG_SETTLED`.

- The close pays the final reconciled floor, or the leg's base plus the 21
  sat close token when nothing more is owed.
- It never pays less than its summary's floor. The payee refuses a close
  over any summary but its latest reconciled one (`close_not_final`).
- Only reconciled periods are paid. A period not yet reconciled at close is
  lost to the payee.

**Returning credit.** Credit that rolls carried goes back in a credit refund
to `"<channel_id> credit-refund <leg>"`, never the deposit refund key.
Credit a settlement could not return is recorded as owed and returned later
(`"<channel_id> credit-owed <leg> <n>"`, announced by `CREDIT_RETURNED`). No
credit is kept for good: only an operator writes it off. The next leg opens
only once such a return is mined, or can never be. A credit below 20
sat after its fee is logged, not sent. See
[protocol.md](protocol.md#prepaid-credit) for late returns and bumps.

**A payee that settles on its own** (refund safety, `bflow-claim`) uses the
smallest commitment that covers the floor. It returns everything above the
floor in a credit refund named by `LEG_SETTLED`.

### 6. Refund

If a leg's refund matures while the leg is unsettled, the payer refunds it
at its next step. This covers a payee that missed its refund-safety
settlement or vanished.

## Metering and reconciliation

Stations do not meter. They take `meter.Reading` values from a
`meter.Adapter`:

| Adapter | Schema | Source |
| --- | --- | --- |
| `meter.UsageRecordConfig` | `usage-v1` | the 1BSV listener's usage record shape, from recorded files |
| `meter.UsageTee` | `usage-v1` | the same records live, from a usage tee |
| `meter.BgwTap` | `gateway-v1` | the bgateway router's usage tap over loopback |
| `meter.Flow5Synth` | `flow5-v1` | synthetic link flows |

### The 1BSV usage tee

Only records stamped with the channel's `channel_id` are billed. Billing
uses the record's channel-local cumulatives (`channel_bytes_total`,
`channel_packets_total`, `channel_txs_total`, and `channel_ingress_*` when
ingress is metered). The lifetime `bytes_total` is not used, because it
also counts free and other-channel periods.

- `channel_series` names a run of those cumulatives and changes whenever
  they restart at zero. A new run starts a new mark.
- A lost record heals through the cumulative. A restart replays the
  journaled readings unchanged.
- A channel record without these fields is refused
  (`TeeStats.NoChannelTotals`) and logged once: `meter: usage tee: a record
  of this channel carries no channel-local totals`. Those periods reconcile
  against zero and are flagged.
- The edge needs shard-listener-1bsv v0.51.1 or later, and every hop to the
  tee must carry the fields. `rxmeter` writes them.

**Off-channel marks.** An unstamped or other-channel record is not billed.
It becomes an off reading (`Reading.Off`) that marks its subject off the
channel for the period whose end it covers. Each payee `METER_SUMMARY` lists
the marks of its period and the 63 before it in `off_channel`, oldest
dropped first if the body would exceed `MaxMeterBytes`.

The payer's own counter cannot tell an off period from a channel period. So
a payer on a usage tee (`Policy.AwaitPayeeOff`) applies each mark once. It
caps its count for that subject and period at the payee's volume, which is
the rise of the payee's signed cumulatives. A mark with no leaves takes the
whole period back. `off_channel` can only lower what the payee is paid, so
the payer accepts it unchecked.

To avoid corrections, the payer holds each period's close until the payee's
summary arrives or is overdue. Overdue means the payee's lag
(`-payee-lag`), its settle delay (`-payee-settle-delay`), the grace and 5 s
of link uptime past the period's end. The payer holds at most 64 periods.
A mark more than 63 periods late, or from a payee away more than 64
periods, is never applied: the period is flagged once and the payee is paid
its own count.

**Upgrade order.** A receiver built before `off_channel` existed refuses a
summary that carries it. Upgrade payers first, then payees.

### Closing a period

A period closes at its end plus a grace (default 2 s), once the meter holds
a reading that spans the period's end. Without one, it waits up to the
meter's lag plus a settle delay, and stops waiting as soon as the record
arrives.

| Flag | Default |
| --- | --- |
| `bflow-payee -meter-lag` | one period for the 1BSV usage tee, whose listener ships each record at the period's end plus 10 s |
| `bflow-payee -settle-delay` | 30 s, or half the period when that is shorter |

### Reconciling

Each side signs its own `METER_SUMMARY`. Both reconcile on cumulatives
(`internal/reconcile`) and compute byte-identical results.

- The lower cumulative settles.
- A divergence beyond `reconciliation_tolerance_bp` flags the period.
- Three flagged periods in a row raise a dispute. It carries both signed
  summaries, both usage roots and Merkle proofs of the most divergent
  leaves.

Rating is `rate(summary)` under the pinned `bflow-rates-v1` schedule,
rounded up per priced dimension.

## Settlement

**Triggers** (`settle.Trigger`, per leg): refund safety, deposit, elapsed
(`max_unsettled_periods`), amount and units. Thresholds are jittered once
per leg from a saved random seed, so a restart keeps them. Refund safety
settles at once. Other triggers ask for the next leg.

**Transaction.**

| Output | Holds |
| --- | --- |
| 0 | the commitment token, whose value is the payment |
| 1 | change to the payer's derived key (omitted when zero), or the next leg in a re-anchor |

Miner fees come out of the deposit.

**Commitment token** (142 bytes): a PushDrop lock (BRC-48),
`0x21 <payee key> OP_CHECKSIG OP_PUSHDATA1 0x68 <payload> OP_DROP`. The key
is the payee's BRC-42 key `"<channel_id> <seq>"`, or `"<channel_id> close"`
for the close. The payee spends it with one signature when it collects the
payment, which retires the token. No settlement output is unspendable
([protocol.md](protocol.md#transaction-structure)).

**`MCH` payload** (104 bytes): `"MCH"`, version `0x03`, the contract hash
(32), seq (4, big-endian), the usage root (32), the summary hash (32).

**Usage root.** Each metered direction's leaf hashes, sorted by leaf-key
hash, form an RFC 6962 tree (bcommon `commit`). The usage root is
SHA-256(`0x02` || the tree roots, egress before ingress). One leaf's proof
verifies against the on-chain root alone.

**Receipts.** The payer verifies every settlement by SPV. A settlement whose
broadcast fails is kept and retried every step.

**Claim.** `bflow-claim` settles a channel's open leg now, from the payee's
state file and key, for a payer that is gone. It uses the smallest
commitment that covers the floor, returns the credit above it, and checks
the result by SPV. A running payee does this itself at the refund-safety
trigger. The daemons and the claim lock the state file, so the claim is
refused while the payee daemon runs.

**Audit.** `bflow-audit` holds no key. From one side's state file and the
chain, it verifies every settlement by SPV, follows each leg to what it
spends, and checks amounts against the periods rebuilt from both signed
summaries ([protocol.md](protocol.md#audit)).

## Enforcement

`internal/enforce` decides whether a payer is funded:

```text
best_commitment.cumulative_sat >= owed + lookahead_periods * expected_period_spend
```

Owed is the station's own meter, including the period in progress, less the
metering difference forgiven so far. Expected spend is the largest delta of
the payee's meter, rated, over the last 3 periods; the agent reads it from
the payee's signed summaries. Use is rated at the price of its own period,
and use reported late at the price it is billed at
([protocol.md](protocol.md#enforcement)).

The two meters of a path with ordinary loss differ a little every period.
The prepay gates of the payee and the agent forgive that difference, up to
`reconciliation_tolerance_bp` of each reconciled period's own use and never
more than the gap there is ([protocol.md](protocol.md#enforcement)). Without
this it would add up until an honest payer's gate lapsed.

| Gate state | Meaning |
| --- | --- |
| `funded` | the predicate holds |
| `lapsed` | the predicate fails; `lapse_action` applies (`throttle` or `drop`) |
| `delinquent` | lapsed for `max_unsettled_periods` periods |
| `closed` | the channel closed |

- A verified commitment that meets the predicate restores `funded` at once.
- The gate never turns a throttle into a drop by itself. The
  `enforce.Escalator` decides from `delinquency_action` and writes an
  evidence record (`-escalations`).
- A delinquent prepay or agent gate lifts on a commitment above the
  best one it held at escalation, or when that best covers owed again with no
  less lookahead than it had then (late use billed at a lower price). A decaying spend estimate or a restart
  does not lift it.
- A net-settle gate recovers when its overdue amount is settled.

**Fail functional.**

- A silent meter freezes owed, so a payee treats one that is built and does
  not answer, or whose records for the channel are refused, as a stale
  control input: the gate serves on for `stale_windows` credit windows of
  failed polls (at least two periods and 15 seconds), then throttles
  (`meter_silent`), until the meter answers or is taken out. An answer with
  no new record counts, so an idle payer is not throttled. The agent does the
  same, and closes no period its meter was not asked for since it ended, so
  use read late counts in its own period. The predicate goes on underneath, and may still
  lapse the channel on what was counted before.
- A stale control input (the agent's tee, or a payee that cannot save)
  holds the last state for `stale_windows` credit windows, then throttles.
  An outage alone never drops or escalates.
- A station back from a stop, or whose meter is back, keeps the periods that
  ended meanwhile open until its meter has read past them. This needs a meter
  that knows how far it has read: `usage-tee`, `bgw-tap` and `flow5-tap` do.
  - A meter that gets no nearer to the present, also one that creeps on or goes
    back, holds them open for one hold (the wait of a silent meter). Then they
    close with what it has read (`meter_behind`).
  - One that does get nearer holds them open for 8 holds at most. A journal
    is read in pages for a quarter second a step, so this is ample for a real
    backlog; the cap is for a journal that is very long or read too slowly.
  - The time used is in the state file and counts while the station runs; each
    further start counts a 16th of a hold. It is cleared once the meter has
    caught up, not by a restart.
  - Records dated more than a period ahead say nothing about how far it has read.
- What the payer could not see reconciled because of that is not held against
  it while it can still answer. The gate takes the use of those periods at
  what the payer's last commitment covers, until a commitment over them comes,
  and for the wait of a silent meter at most (`stale_windows` credit windows,
  no less than two periods and 15 seconds) once the payee has closed them. A
  gate that had lapsed before gains nothing. The time used is in the state
  file and only a commitment clears it, so a payer that does not sign is
  served up to one such wait longer after a restart, however many follow.
  The payee's time down is not counted; each further start counts a 16th.
- Use counted in a later period than its own enters `expected_period_spend`
  as the average of the periods it is of, not as one period's use.
- A credit window is `lookahead_periods` periods, at least one.
  `stale_windows` is 1 to 4 in a v4 contract and 1 in a v3 contract.
- An agent whose payee key window is exhausted treats it as a stale input
  and evaluates nothing meanwhile.
- An agent that has not caught up with the tee never decides against a
  payer: it holds one period and `stale_windows` credit windows, then
  throttles, never drops. One that waits for its own meter does the same,
  unless the payee's signed reports alone show that the payer has not paid.

**Funded-state feed.** Each payee and agent publishes its gate on a `Board`:
`GET /v1/funded`, `?payer=<key>`, `?subject=<id>`, and a file
(`-feed-file`). The format is in
[seams.md](seams.md#the-funded-state-feed-for-bgateway-routers-and-a-1bsv-listener).

## The verify-only agent

The agent follows `GET /v1/tee?channel=<id>&since=<n>` on the payee's HTTP
address. The tee serves both parties' signed envelopes, plus payee-signed
leg descriptors and key windows (domain `"bflow-desc-v1"`). Each key window
carries the payee's close key, so the agent verifies a close with public
keys only. It checks every record against the two identity keys, so the tee
needs no trust.

The tee can be on the agent's host or on another. On the same host the
agent reads it over plain HTTP on loopback. Off the host (the payee off the
edge in channel mode) it reads it over HTTPS: TLS 1.3, the server verified
against a CA, the agent authenticated by a client certificate, a bearer
token, or both. The payee's listener stays on loopback behind a TLS reverse
proxy. Signatures carry the integrity; TLS carries access control and
confidentiality ([configuration.md](configuration.md#the-payees-tee-over-https)).

The payee derives each key window (1024 keys by default) outside the
channel's lock: when it acknowledges a leg, and again after each push. So
deriving keys never holds up the gate.

The tee keeps every record from the first, in an append-only file beside the
payee's state file (`<channel>.json.tee`). An agent that starts late or
moves host reads from record 1. Each record carries the payee's chain tip,
so the agent judges history as the payee did. A tee with a gap is a fault on
the payee's host: the agent reports `ErrTeeGap` and holds its gate.

The protocol puts the agent on the payment lane, signing through a claim
sign API. bflow does not build that API. The agent reads the same messages
from the tee instead.

## Persistence

- A station journals every state change with the clock and chain answers it
  read. It saves one JSON file atomically after every step and message, and
  replays it on restart.
- An accepted commitment is answered only once it is on disk. A payee that
  cannot save holds its gate.
- A payee server restores each channel separately. One that fails stays
  held at its snapshot and is retried.
- The journal is limited to 256 MiB. The evidence collector bounds it: a
  period past the specification's floor plus the operator's retention is
  folded into a checkpoint signed by the station (the reconciler and the
  meter as of the collection), and its journal entries, summaries and
  tee records are dropped (the tee only after the state naming the
  checkpoint is saved). Restart, audit and the agent start from the
  checkpoint ([protocol.md](protocol.md#evidence-retention-and-collection)).
- The agent keeps no state file. It rebuilds from the tee.


## The local test chain

`internal/labchain` is a local test chain for development and tests. Flags
and logs call it the lab chain. It has UTXOs, script checks, lock-time
finality, blocks, BUMPs and a header tracker, and mines on demand.
`bflow-sim chain` serves it on loopback with a faucet.

Faucet coins come from a mined transaction that is not a coinbase. So they
are spendable at once under go-sdk's `spv.Verify`, which refuses a coinbase
spent less than 100 blocks deep.

| Route | What |
| --- | --- |
| `POST /v1/tx` | submit a raw transaction; `422` with the reason when refused |
| `POST /v1/mine?n=<1..100>` | mine empty blocks |
| `GET /v1/height` | the tip height |
| `GET /v1/root?height=<h>` | a block's merkle root, for SPV |
| `GET /v1/tx/{txid}/beef` | the transaction's Atomic BEEF |
| `GET /v1/tx/{txid}/status` | its status |
| `POST /v1/faucet` | `{"pubkey":<33-byte hex>,"sats":n}` returns `{"tx":<raw hex>}`, a mined transaction paying the key's P2PKH |

`station.LabChainHandler` mounts the same routes in process.

## A real chain

A station needs four things from a chain (`station.Chain`): a header source,
a way to submit, a transaction's Atomic BEEF by txid, and mining on demand.
`internal/realchain` provides the first three from a real chain's services
and refuses the fourth. A payer also needs a wallet (`station.Wallet`).

![A station reaches a real chain through a broadcaster, a chain view, a header source and the payer's BRC-100 wallet](figures/real-chain.svg)

- **Submit.** The broadcaster is asked first what it knows of the
  transaction. Otherwise the transaction goes out in Extended Format, with
  parents from local copies or the chain view. Submit succeeds only when the
  network took the transaction. On failure the station retries at each
  step.
- **Evidence.** The transaction with its merkle path, as Atomic BEEF, from
  the broadcaster or else the chain view. It is used only once the header
  source reaches the proof's block.
- **SPV.** `settle.VerifyTx` runs go-sdk's `spv.Verify`, then checks
  `confirmation_depth`. A header source other than the host's own loopback
  header daemon must prove its headers' work and show every block counted
  toward depth.
- **Wallet.** For each leg the payer asks a BRC-100 wallet for one output
  to a fresh key of its own (`walletfund.Pay`). The wallet picks coins and
  keeps its change. The payer checks the payment, then funds the leg.
- **Time.** Nothing mines on demand. Funding and settlement wait for real
  blocks. Refund lock times are block heights from the header source.

[seams.md](seams.md#a-real-chain) has the flags and the full rules.

Current limits:

- By default every settlement ends its leg, and the next leg needs new
  funding. A cooperative re-anchor avoids that.
- Change and income stay at derived keys and are not swept.
- The payee process holds its key.
- This path has been tested on a private test chain with real proof of
  work. It has not run on mainnet or the public testnet.

## Integrations

- **bgateway.** The router's usage tap feeds a payee and an agent
  (`-meter bgw-tap:<url>`). The agent's funded-state feed drives the
  router's `funded` policy rule (`bgw-router -funded-feed`). A publisher
  that stops committing is throttled or dropped, as its contract says, and forwarded again
  once it commits. A site gateway's link meter serves `flow5-v1` leaves
  (`-meter flow5-tap:<url>`). Neither repository imports the other's Go
  code. `internal/seam` tests it against bgateway's binaries
  ([examples.md](examples.md#5-the-bgateway-seam-test)).
- **1BSV bound mode.** `meter.UsageRecordConfig` maps the listener's
  metering record: egress per class, the aggregate as class `all`, ingress
  at rate zero. `internal/seam` keeps a field-for-field mirror, checked
  against the listener's source when a checkout is named.

Custody, pricing, admission, disputes, operations and the rest are left to
the operator. [seams.md](seams.md) lists each one.

## Package map

| Package | What |
| --- | --- |
| `core/canon` | canonical JSON: strict parser, encoder, hashes |
| `core/keys` | strict public-key gate, BRC-42/43 key ids, lane and descriptor signatures, test keys |
| `core/contract` | contract versions 3, 4 and 5, validation, hash, segments, propose/accept/reject |
| `internal/leaf`, `internal/summary` | usage leaves, Merkle trees and proofs, summaries, rating |
| `internal/meter` | meter adapters |
| `internal/reconcile` | two-sided reconciliation, tolerance flags, disputes |
| `internal/channel` | 2-of-2 legs, refunds, commitments, re-anchor, close |
| `internal/settle` | `MCH` payload, triggers, SPV wrapper, net summary |
| `internal/lane` | payment lane: framing, signed envelopes, replay window, descriptors |
| `internal/enforce` | funded predicate, gate, escalator, funded-state feed |
| `internal/station` | stations, payee server, tee, agent, sovereign pairing, host, state files, claim, audit |
| `internal/labchain` | the local test chain and its loopback API and faucet |
| `internal/realchain` | the chain interface on a real chain, through bcommon; the real-chain flags |
| bcommon `sigbackend` | native (`-tags bdk`, cgo) and pure-Go signature backends |
| `internal/sweep` | sweeps commitment tokens into the payee's wallet |
| `internal/seam` | integration tests against bgateway and the 1BSV record shape |
| `rxmeter` | a consumer's own receive counter, served on the usage tee wire ([rxmeter/README.md](../rxmeter/README.md)) |
| `cmd/bflow-sim` | the end-to-end simulation; `chain` serves the test chain, `contract` prints an example proposal |
| `cmd/bflow-payer`, `cmd/bflow-payee`, `cmd/bflow-agent` | the daemons |
| `cmd/bflow-station` | the many-channel station and its `close` command |
| `cmd/bflow-rxmeter` | the receive counter as a relay in front of the consumer's receiver |
| `cmd/bflow-claim` | claims a channel's open leg for the payee |
| `cmd/bflow-sweep` | collects commitment tokens paid to a station |
| `cmd/bflow-audit` | keyless audit of a channel's settlements; leaf proofs |

Only `core/canon`, `core/keys`, `core/contract` and `rxmeter` can be
imported. The rest lives under `internal/`.

## Design decisions

| Decision | In bflow |
| --- | --- |
| the `MCH` payload is 104 bytes | `settle.PayloadLen`; a test refuses 105 |
| usage-root trees are RFC 6962 | bcommon `commit`; the root does not bind a leaf count ([protocol.md](protocol.md#usage-summary-and-merkle-tree)) |
| rolling legs are the default | cooperative re-anchor is opt-in (`-reanchor`), with the rolling leg as fallback |
| a stale feed holds, then throttles, never drops | the gate here and the router's `funded` rule; each `channels` entry carries `stale_windows` (bgateway reads one window today) |
| commitments are a floor plus prepaid headroom | `floor <= cumulative <= floor + prepay_cap_sat` |
| the close pays a derived key | `"<channel_id> close"`, carried in every key window |
| the contract has no `operator_output` | a contract carrying it is refused, and the refusal names it ([configuration.md](configuration.md#contract-file)) |
| shared routines come from bcommon | [seams.md](seams.md#bcommon); payments use go-sdk's `spv.Verify`, not bcommon's carrier `verify` |

## Open questions

- **Aggregator tee.** A live read of the 1BSV listener's records needs a
  read-only tee on the operator's usage aggregator. Today the adapter reads
  recorded files.
- **Listener admission input.** A per-consumer admission input that reads
  the funded-state feed belongs to the network side, not to bflow.
- **A meter that reads low.** Each delta is measured from the previous
  settled (lower) cumulative. So a payer meter that always reads low is
  flagged every period until the cumulatives realign
  ([protocol.md](protocol.md#metering)). A gap where the payer counted more
  on a key is flagged only in the period it opens.
