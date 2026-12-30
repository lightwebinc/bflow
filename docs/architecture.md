# Architecture

bflow is a proof of concept of **Pay-Per-Flow**: bilateral BSV payment
channels that settle what two independent meters agreed. This page is the
map of how it is built.

One settlement core serves two modes. The contract's `arrangement.mode`,
`leaf_schema` and `subjects` select the behavior; the packages are the same
in both modes. [protocol.md](protocol.md) walks the Pay-Per-Flow protocol
section by section and records every place the proof of concept simplifies
or reads it; [seams.md](seams.md) lists what a commercial implementation
adds.

By default everything runs on bflow's synthetic lab chain over loopback
([The lab chain](#the-lab-chain)). The daemons can run on a real chain
instead ([A real chain](#a-real-chain)); the stations are the same in both,
and only what sits behind the chain seam differs.

```text
   payer station                      payee station (payee server: one per channel)
   ─────────────                      ──────────────────────────────────────────────
   meter adapter                      meter adapter
     └▶ meter ─▶ METER_SUMMARY ════▶    └▶ meter ─▶ reconcile ◀═ the payer's summary
   reconcile ◀═ the payee's summary                 │ reconciled summary (the lower cumulative)
     └▶ COMMITMENT ═══════════════▶   verify (cheapest first, ECDSA last) ─▶ best commitment
                                      gate: best >= owed + lookahead ─▶ board ─▶ /v1/funded, feed file
                                      trigger (jittered) ─▶ complete leg ─▶ broadcast ─▶ chain
   SPV verify ◀══ LEG_SETTLED ═════   tee ─▶ /v1/tee ─▶ bflow-agent (verify only)

   ═══ payment lane: 4-byte framed, canonical signed envelopes, loopback TCP
```

## Modes

**Bound mode.** The payer is a consumer or a publisher; the payee is the
operator (or, for bgateway, the router). The operator's channel service is
`bflow-payee`, which also holds the payee key (the claim and treasury
stand-in). The verify-only edge agent, `bflow-agent`, runs its own meter,
reconciles the two signed summary streams itself and exposes its own gate,
holding no private key. Leaf schemas: `usage-v1` (the 1BSV listener's usage
record shape, subjects are consumer ids) and `gateway-v1` (the bgateway router's
usage tap, subjects are publisher identity keys).

**Sovereign mode.** Two stations running identical software meter both
directions of a link. Each station is the payer of the half-channel for the
carriage it receives and the payee of the other (`station.Sovereign`), and
each funds its own deposits. Leaf schema `flow5-v1`, subjects are link ids;
the meter is synthetic (`meter.Flow5Synth`). A link settles by `prepay`
(two funded half-channels, each settling its own legs) or, with a contract
v4 `net-settle` discipline, by one net transaction per period from the net
payer's wallet, checked by the net payee against its own net summary
(`Sovereign.Step`; [protocol.md](protocol.md#net-settlement-sovereign)).
Net-settle half-channels hold no deposit. A period counts as paid only once
the payee holds its net transaction with a Merkle proof that checks against
the payee's own headers; the lane messages are hints. The payer's
replacements spend the coin of its first transaction, so at most one mines.
Deadlines count blocks on the payee's own headers: an unproven period, or
one not recorded for any reason (fail closed), throttles the payee half's
gate `settle_blocks` blocks after its end and lapses it `settle_blocks *
stale_windows` blocks later; a stalled tip lapses nothing. The payee also
applies prepay's funded predicate to its own meter: billed use short of it
beyond `reconciliation_tolerance_bp` is held to the same block distance,
then lapses the gate. The payer gives up an unmined period by its own
block count only, never one its chain holds. Close notices settle one final period on both stations;
both pay every period through it before the halves close.
A station refuses a net-settle contract unless its configuration says the
process runs that step (`station.Config.NetSettle`), so `bflow-payer` and
`bflow-payee` refuse one at start. The process that runs it is a `Host`
(below; the `bflow-station` daemon), or `bflow-sim` and the tests.

**A station with many channels.** A `station.Host` serves several
channels in one process, one neighbor each: one payee `Server` holds every
channel a neighbor pays the station on, the station attaches its own payer
half for each net-settle neighbor (`Host.Attach`), and the host's step
(`Host.Step`, looped by `Host.Run`) runs every channel's step and then each
net-settle neighbor's `Sovereign.Step`. The relation on a link (RFC 9234:
customer, provider, peer) sets the channel's terms, not its format:
net-settle by default, prepay for a customer with no standing
(`Neighbor.Discipline`), and, when `Neighbor.ScheduleRef` is set, the rate
schedule every contract from that neighbor must pin. The host's admission
refuses a proposal from a key that is not a neighbor (`not_a_neighbor`),
a discipline that is not the relation's (`discipline_not_for_relation`),
another schedule (`rate_not_for_relation`), and a second open net-settle
channel from one neighbor (`neighbor_has_open_net_channel`). It also
refuses any new net channel from a neighbor while the attached payer half
for that neighbor, open or closed, has a ledger not final
(`previous_channel_not_settled`): one channel per neighbor at a time. The
pairing is kept on both sides, each saved at the first pairing before any
period is netted: the paid half records its payer half (`net_pays`), then
the payer half records its paid half (`net_paid`). Each pairs with the
recorded other half only, forever, after a restart too; a paid half bound
to another payer half is never taken by a fresh one. With nothing
recorded, a payer half pairs only when exactly one open, unbound net
channel exists for the neighbor. A `net_paid` naming a channel the server
does not hold is an error, not a wait. A crash between the two halves'
close saves leaves the paid half open: each step closes the paid half of
an attached payer half that is closed with every period final, and the
daemon does the same for an old payer state file beside `pays.state`
(`Host.ClosePaidOf`). Each channel keeps
its own lock, state file, gate and ledger: one neighbor's step error is
reported under its name and the others still step, and one neighbor's
lapse throttles only that neighbor (the feed is by payer, and each
neighbor pays with its own key). A net-settle paid half closes only with
its payer half (`Sovereign.closeIfPaid`), so a period still sent or
awaiting its proof finishes on that pair. A new net channel whose period
terms differ from the attached, open payer half's is refused at the door
(`terms_not_mirror_of_payer_half`). `Host.Attach` refuses to replace a
payer half whose ledger is not final, or whose paid half is still open: changing channels is close, wait
until final, then attach a new half and admit the neighbor's new channel.
One neighbor's net steps run one at a time.

## Stations

A **station** is one side of one channel (`internal/station.Station`), safe
for concurrent use with one lock per channel.

| Station | Command | Holds | Does |
| --- | --- | --- | --- |
| payer `Station` (`NewPayer`, `Connect`) | `bflow-payer` | the payer identity key, a wallet (the lab faucet, or a BRC-100 wallet on a real chain) | proposes the contract, opens legs (refund counter-signed before funding), meters what it receives, reconciles, signs commitments, SPV-verifies every settlement, refunds a matured unsettled leg, closes |
| payee `Server` (`NewServer`, `Listen`) | `bflow-payee` | the payee identity key | accepts contracts, runs one `Station` per channel: counter-signs refunds, checks funding with SPV, verifies commitments, reconciles, gates, fires settlement triggers, rolls legs, completes and broadcasts, serves the feed and the tee |
| `Agent` (`NewAgent`) | `bflow-agent` | public keys only | follows the payee's tee, verifies every record, reconciles, gates, serves its own feed |
| `Host` (`NewHost`, `Attach`, `Step`, `Run`) | `bflow-station` (lab chain) | the station's identity key, one payer half per net-settle neighbor | one payee server for every neighbor's channels, the payer halves, and each net-settle neighbor's sovereign step every period |
| `Sovereign` | in `Host`, `bflow-sim` | both halves of one station | pairs a payer half and a payee half, computes the net summary and, for net-settle, pays, checks and verifies the net transactions and feeds the payee half's gate |

A payee server bounds what an unfunded proposal can cost it
(`station.Limits`, labeled values): 4,096 stations, 64 unfunded contracts,
2 per payer and 4 accepted per connection, and an accepted contract whose
first leg is not funded within an hour is expired with its state file.

## The payment lane

`internal/lane` carries every Pay-Per-Flow message between a payer and a
payee over TCP on loopback.

- **Frames:** a 4-byte big-endian length, bound-checked before allocation
  (default 1 MiB).
- **Envelopes:** canonical JSON `{body, channel_id, lane_seq, nonce, sender,
  sig, ts, type, v}`, signed by the sender's identity key under
  `[2, "metered channel"]`, key id `"<channel_id> lane"`, counterparty anyone,
  over SHA-256(`"channel-lane-v1"` || the canonical envelope without `sig`).
  Anyone holding the sender's identity key can verify it, so signed
  summaries and contract signatures are dispute evidence.
- **Session:** BRC-103 mutual authentication by default (go-sdk's
  `auth.Peer` over the lane's frames, each envelope a general message's
  payload): the payer accepts only the contract's payee key, the payee
  takes the payer's key as proven only once its first signed message
  verifies, and an envelope must come from the session's peer. `-session plain` keeps the
  bare lane.
- **Replay:** `lane_seq` strictly increasing per (channel, sender), a
  freshness window on `ts` (default 5 minutes), and BRC-103's message
  nonces per session (on the plain lane, a bounded window of 1,024 envelope
  nonces), the window persisted with the station.
- **Connections:** loopback only; per connection a 10-minute idle deadline,
  a 256-frame outbox, a bad-message budget of 16, and at most 64 connections
  per listener.

**Messages:**

| Group | Messages |
| --- | --- |
| contract | `CONTRACT_PROPOSE`, `CONTRACT_ACCEPT`, `CONTRACT_REJECT` |
| legs | `CHANNEL_OPEN`, `CHANNEL_OPEN_ACK`, `CHANNEL_FUNDED`, `SETTLE_INTENT`, `LEG_SETTLED`, `CREDIT_RETURNED`, `CLOSE` |
| payment | `METER_SUMMARY`, `COMMITMENT`, `COMMITMENT_RESULT` |
| re-anchor | `REANCHOR_PROPOSE`, `REANCHOR_SIGNED`, `REANCHOR_COMPLETE` |
| net settlement | `NET_SETTLEMENT`, `NET_ACK`, `NET_REFUSED` |
| tee only | `LEG_DESCRIPTOR`, `KEY_WINDOW` (payee-signed, for the agent) |

On BRC-103 they ride as general messages; certificate policy for
inter-domain peers is a seam.

## Channel lifecycle

1. **Contract.** The payer sends `CONTRACT_PROPOSE {contract}`, a canonical
   version 3 or 4 contract ([configuration.md](configuration.md#contract-file)).
   The payee checks that it names this payee, that the channel id is new
   with this payer, that it holds the pinned rate schedule, and its own
   policy (subject ownership, admission bounds). It answers
   `CONTRACT_ACCEPT` or `CONTRACT_REJECT {reason, counter?}`. A payer takes
   a counter only when it changes nothing but what its operator agreed to
   (`-accept-counter-schedule`).
2. **Leg open.** The payer builds the funding transaction and the refund;
   `CHANNEL_OPEN` carries the unsigned refund and the payer's signature. The
   payee checks the refund's shape, lock time, sequence, destination and fee
   and answers `CHANNEL_OPEN_ACK` with its signature. Only then does the
   payer broadcast the funding, then send `CHANNEL_FUNDED` with Atomic BEEF,
   which the payee SPV-verifies to `confirmation_depth` before it counts any
   commitment.
3. **Commitments.** The first commitment (seq 1) is sent before any service,
   over the empty summary, and is pure prepaid credit (the whole
   `prepay_cap_sat` by default): payment leads service.
   Every later commitment is `COMMITMENT {channel_id, leg, seq,
   cumulative_sat, usage_summary_hash, payer_sig}` with
   `rate(summary) <= cumulative_sat <= rate(summary) + prepay_cap_sat`. The
   payee verifies cheapest first, ECDSA last, and keeps the best.
   Commitments are the settled floor plus prepaid credit; settlement pays
   the settled floor; unused credit returns to the payer
   ([protocol.md](protocol.md#prepaid-credit)).
4. **Legs.** A commitment spends the funding output, so a settlement ends
   its leg. The payee's trigger sends `SETTLE_INTENT`; the payer opens leg
   k+1; once k+1 is funded to depth, the payee settles leg k at its best
   commitment and sends `LEG_SETTLED`; the credit above the settled floor
   carries on as leg k+1's base, and the close returns what is left of it. The payer moves to k+1 on that
   message, when it names the last commitment signed on leg k, and checks
   the settlement by SPV once it is mined
   ([protocol.md](protocol.md#legs)). Service
   does not blink: leg k keeps counting until k+1 is confirmed. The payer
   also opens k+1 early when leg k nears its deposit. Rolling legs wait for
   a funding transaction to confirm at every settlement (design decision
   F4).
   **Cooperative re-anchor.** A payer started with `-reanchor` answers
   `SETTLE_INTENT` another way: the settlement of leg k itself carries leg
   k+1 as its output 1, a new 2-of-2 holding the rest of the deposit. The
   payee signs the settlement first (`REANCHOR_SIGNED`), the payer completes
   it and keeps it, gets the refund of output 1 counter-signed
   (`CHANNEL_OPEN` with `reanchor_of`, `CHANNEL_OPEN_ACK`), broadcasts the
   settlement itself, and only then releases its signature to the payee
   (`REANCHOR_COMPLETE`). Commitments continue on leg k+1 at once; no wallet
   is asked and no block is waited for. If either side goes silent before
   the release, both give the re-anchor up after `ReanchorWait`, the payee
   settles leg k with the commitment it holds, and the payer funds leg k+1
   with new coin. A re-anchor is off unless the payer asks for it and is
   capped (10% of the deposit by default): what it carries on can be held
   up by a payee that signs the settlement twice
   ([protocol.md](protocol.md#what-a-re-anchor-puts-at-risk)).
5. **Close.** The payer sends `CLOSE {reason}` and a close commitment with
   seq `0xFFFFFFFF` paying the payee's freshly derived BRC-42 key
   `"<channel_id> close"` (design decision F9: addresses are never reused, so
   the contract carries no fixed close output); the payee completes and
   broadcasts it, closes the gate and sends `LEG_SETTLED`. The close pays
   what was used: the final reconciled summary's settled floor, or the leg's
   base plus the 21 sat close token when nothing is owed above it.
   It is exempt from "at least the best" but never below its summary's
   floor, and the payee refuses a close over any summary but its latest
   reconciled one (`close_not_final`); the payer closes again over that
   period. Credit earlier rolls carried is returned to the payer's
   `"<channel_id> credit-refund <leg>"` key (never the deposit refund key)
   in a credit refund that spends their tokens. Credit a settlement could
   not return (a token unreadable at the window, a refund refused) is
   recorded as owed and returned later, in as many owed returns as it
   takes, each to its own `"<channel_id> credit-owed <leg> <n>"` key, from
   any coin of the payee's (its wallet funds what the tokens do not); each
   is announced by `CREDIT_RETURNED`, and the leg's net moved, only once
   mined to depth (bumped once by a child from its change if not mined in
   6 blocks). The next leg waits for it at most 144 blocks; one mined after
   the next leg opened is late: no net moves, and it is deducted from the
   next credit due (every later settlement but a roll, and the close, pays
   at least the floor plus the late returns; the payer's commitments target
   floor + late total + headroom; no re-anchor while any are outstanding). No credit is kept for good: only an operator writes it off.
   A payee that settles on its own (refund safety, `bflow-claim`) takes the
   smallest commitment it holds that covers the settled floor and returns
   all the channel paid above the floor (a roll's carried credit included)
   in a credit refund; `LEG_SETTLED` names it,
   and the payer SPV-verifies it before it takes the next leg's base (the
   settlement less the refund). A credit below 20 sat after its fee is
   recorded and logged, not sent. A leg the payer left with no commitment
   on it right after a roll is frozen at the refund-safety height all the
   same, and `LEG_SETTLED` seq 0 names the refund of the credit the roll
   carried. A re-anchor pays the settled floor of its commitment's summary
   and leaves the credit in leg k+1.
   The close covers reconciled periods only: a period delivered but not yet
   reconciled when the channel closes is not paid. The payee bears it.
6. **Refund.** A leg whose refund has matured while unsettled (the payee
   missed its refund-safety settlement, or vanished) is refunded by the
   payer at its next step.

One channel per (payer, payee); the payee server keys stations by channel id
and refuses a reused channel id per payer.

## Metering and reconciliation

Stations never meter; they ingest `meter.Reading` values from a
`meter.Adapter`:

| Adapter | Schema | Source |
| --- | --- | --- |
| `meter.UsageRecordConfig` | `usage-v1` | the 1BSV listener's usage record shape, from recorded files |
| `meter.BgwTap` | `gateway-v1` | the bgateway router's usage tap over loopback |
| `meter.Flow5Synth` | `flow5-v1` | synthetic link flows |

On the 1BSV edge's usage tee (`meter.UsageTee`) only records stamped with
the channel's `channel_id` are billed, and they are billed from the
record's channel-local cumulatives (`channel_bytes_total`,
`channel_packets_total`, `channel_txs_total`, and the `channel_ingress_*`
ones when ingress is metered): the consumer's cumulative over its records
stamped with that channel in the listener's epoch. The lifetime
`bytes_total` also runs over the consumer's free and other-channel periods,
so billing its difference would bill them to the channel. `channel_series`
names the run of those cumulatives and changes whenever they restart at
zero inside an epoch; it is mixed into the reading's epoch, so a new run is
a new mark, never a difference from the old one. A lost channel record
still heals through the channel-local cumulative, and a restart replays the
journalled readings unchanged. A record of the channel without these fields
is refused (`TeeStats.NoChannelTotals`): the edge needs
shard-listener-1bsv v0.51.1 or later, which puts them on its wire.
`rxmeter` writes the same fields. The payee and the agent log it when it begins (`meter: usage tee: a record of this channel carries no channel-local totals`): nothing is metered from such records, so their periods reconcile against zero and are flagged. Every hop from the listener to the tee must carry the members. The agent does not log `ok again` until a poll has read records of the channel and every one was readable.

An unstamped or other-channel record is not billed; it becomes an off
reading (`Reading.Off`) that marks its subject off the channel for the
period whose end it covers (never the period before it), a period the
payee already closed included. Every payee `METER_SUMMARY` lists the marks
of its period and the 63 before it in `off_channel`, as (period, subject)
pairs, so a mark that missed the payer's close still reaches it. A
summary that marks and leaves would put over the body bound
(`MaxMeterBytes`) leaves out its oldest marks until it fits (each was sent
in the summaries before). The
payer's own counter (`rxmeter`) cannot tell an off period from a channel
one, so a payer on a usage tee (`Policy.AwaitPayeeOff`, set by `bflow-payer`
for `-meter usage-tee:`) applies each mark once: it caps what it counted
for the subject in that period at the payee's volume for it (no leaves: it
takes the whole period back). The payee's volume is the rise of its signed
cumulatives over its previous ones (the last reconciled, moved on by its
summaries in between), never its leaves' deltas: reconcile settles on
cumulatives only, so a delta below its cumulative's rise would otherwise
take back volume the payee is still paid. For the open period it takes the volume out before
closing; for a closed one it lowers the channel-local cumulative at its
next close, from the volume it journalled per period. Every adjustment is
journalled with the close and replays exactly. `off_channel` can only lower
what the payee is paid, so the payer takes it unchecked; a mark with leaves
for the subject is a period partly off the channel (a listener restart
inside it), not a contradiction.

So that the common path needs no correction, the payer holds each period's
close until the payee's summary for it is in, or until it is overdue: the
payee's lag (`-payee-lag`, at least 1 with a usage tee) and settle delay
(`-payee-settle-delay`) past the period's end, plus the grace and 5 s, on a
link up for at least 5 s (a payee resends its summaries on a new link; on
a link that keeps dropping, 5 s summed over its connections since the
summary fell due). It holds at most 64 periods, the readings it takes ahead
of its open period. A mark that still arrives after its period closed flags
that period only and is then taken back. One that comes more than 63
periods late, or from a payee away more than 64 periods, is never applied: the payer's count keeps that
volume, the period is flagged once, and the payee is paid its own count.

Known residuals: a payee away for more than 64 periods, or a mark more than
63 periods late, is not applied; a period partly off the channel whose
payee leaves also carry a late channel record of an earlier period is
capped at those leaves.

**Upgrade order.** A receiver built before `off_channel` existed refuses
a summary carrying it. Upgrade payers first, then payees; the edge needs
shard-listener-1bsv v0.51.1 or later (channel totals and `channel_series`)
before either reads a usage tee.

A period closes at its end plus a grace (default 2 s), once the meter holds
an accepted reading covering the period's end (starting before it and
ending at or after it, aligned or not; a reading wholly in a later period
does not count); without one it waits up to
the meter's lag (`bflow-payee -meter-lag`: one period for the 1BSV edge's
usage tee; its listener in channel mode ships each period's record at the
period's end plus its `-meter-grace`, 10 s, and releases before that at the
next period's end; the wait ends as soon as the record is in) plus a settle
delay (`bflow-payee -settle-delay`, 30 s) for the record
to come through a delayed meter path. Each side then signs
its own `METER_SUMMARY`, and both reconcile on cumulatives
(`internal/reconcile`): the lower cumulative settles, a divergence beyond
`reconciliation_tolerance_bp` flags the period, and three consecutive flagged
periods raise a dispute carrying both signed summaries, both usage roots and
Merkle proofs of the most divergent leaves. Both sides compute
byte-identical reconciled summaries. Rating is `rate(summary)` under the
pinned `bflow-rates-v1` schedule, ceil-rounded per priced dimension.

## Settlement

- **Triggers** (`settle.Trigger`, per leg): refund safety, deposit, elapsed
  (`max_unsettled_periods`), amount and units, each jittered once per leg
  from a seed drawn from crypto/rand and persisted, so a restarted station
  keeps its thresholds. Refund safety settles the leg at once; any other
  trigger asks for the next leg, which the payer provides by re-anchor or
  with new coin.
- **Transaction:** output 0 is the commitment token: a PushDrop lock
  (BRC-48) that pays the payee's BRC-42 key `"<channel_id> <seq>"`
  (`"<channel_id> close"` for the close) and carries the `MCH` payload. Its
  value is the payment. Output 1 is change to the payer's derived change
  key (omitted when zero) or, in a re-anchor, the next leg's 2-of-2. Miner
  fees come out of the deposit.
- **Commitment token** (142 bytes): `0x21 <payee key> OP_CHECKSIG
  OP_PUSHDATA1 0x68 <payload> OP_DROP`. The payee alone spends it, with one
  signature, when it collects the payment; that spend retires the token. No
  settlement output is unspendable, and settlements do not spend each
  other's tokens ([protocol.md](protocol.md#transaction-structure)).
- **`MCH` payload** (104 bytes, design decision F1): `"MCH"`, version `0x03`,
  the contract hash (32), seq (4, big-endian), the usage root (32), the
  summary hash (32).
- **Usage root:** each metered direction's leaf hashes, sorted by leaf-key
  hash, in an RFC 6962 tree built by bcommon's `commit` package (design
  decision F2); the usage root is SHA-256(`0x02` || the tree roots, egress
  before ingress). A single leaf's proof verifies against the on-chain usage
  root alone; the simulation plays that auditor.
- **Receipts:** every settlement is SPV-verified by the payer; a settlement
  whose broadcast fails is kept and retried every step, never dropped.
- **Claim:** `bflow-claim` settles a channel's open leg now, from the
  payee's state file and with the payee key: it completes the smallest
  commitment held that covers the settled floor, with the credit refund of
  what it pays above the floor, records both, broadcasts them and verifies
  the settlement by SPV. It is
  for a payer that is gone; a running payee settles by itself at the
  refund-safety trigger at the latest. A state file has one writer: the
  daemons and the claim lock it, and the claim is refused while the payee
  daemon runs.
- **Audit:** `bflow-audit` holds no key. From one side's state file and the
  chain it verifies every settlement by SPV, follows each leg to the
  funding or re-anchor it spends, and checks the amounts against the
  periods rebuilt from the summaries both parties signed
  ([protocol.md](protocol.md#audit)).

## Enforcement

`internal/enforce`:

- **Predicate:** `best_commitment.cumulative_sat >= owed + lookahead_periods
  * expected_period_spend`, where owed is the station's own meter (the
  period in progress included) and the expected spend is the largest owed
  delta over the last 3 periods.
- **Gate states:** `funded`; `lapsed` (the contract's `lapse_action`,
  `throttle` or `drop`); `delinquent` after `max_unsettled_periods` periods
  in lapse; `closed`. A verified commitment that satisfies the predicate
  restores `funded` at once. The gate never escalates a throttle to a drop by
  itself: the `enforce.Escalator` decides from `delinquency_action` and
  writes an evidence record (`-escalations`); without an escalator the gate
  still goes delinquent, keeping the lapse action. A commitment-backed
  (prepay or agent) delinquent gate holds its action until a commitment
  above the best one it held at the escalation makes the predicate true: a
  spend estimate that decays while the payer is quiet never lifts it, nor
  does a restart (the floor is saved with the gate). A net-settle gate
  commits nothing ahead: it recovers when its overdue amount is settled.
- **Fail functional:** a silent meter freezes owed; a stale control input
  (the agent's tee, or a payee that cannot save its state) holds the last
  state for `stale_windows` credit windows (a credit window is
  `lookahead_periods` periods, at least one; `stale_windows` is a contract
  version 4 term, 1 to 4, and 1 for a version 3 contract), then throttles a
  funded payer, and never drops or escalates on an outage alone (design
  decision F7). A net-settle payee half's unproven period is not
  an outage: past its block deadline its gate lapses with `lapse_action`. An agent whose payee key window
  is exhausted cannot verify payment, so it treats that the same way and
  evaluates nothing meanwhile, not even its last verified commitment against
  its growing meter (design decision F8).
- **Funded-state feed:** each payee and agent publishes its gate on a
  `Board`: `GET /v1/funded`, `?payer=<key>`, `?subject=<id>`, and an atomic
  file (`-feed-file`). Subjects of a `gateway-v1` channel appear under
  `publishers`, other schemas under `subjects`, and each payer under
  `payers`. The format and its merge rules are in [seams.md](seams.md#the-funded-state-feed-for-bgateway-routers-and-a-1bsv-listener);
  the golden is `internal/enforce/testdata/feed-v1.json`.

## The verify-only agent

The agent follows `GET /v1/tee?channel=<id>&since=<n>` on the payee's HTTP
address: the payer's and payee's signed envelopes the channel needs, and the
payee-signed leg descriptors and settlement key windows (domain
`"bflow-desc-v1"`, monotonic push counter). Every key window also carries
the payee's close key, one per channel, so the agent verifies a close with
public keys only. It checks every record from the payer's identity key (from
the contract) and the pinned payee identity key, so the tee needs no trust.
The tee is complete: it keeps every record of the channel from the
first, in its own append-only file beside the payee's state file
(`<channel>.json.tee`), so an agent that starts late, restarts or moves
host reads the channel from record 1 and verifies all of it. Each record
carries the payee's chain tip when it was appended; an agent reading
history judges a commitment's refund window at that tip, as the payee did,
and new ones at its own header source's tip. A tee missing records is a
fault on the payee's host: the agent reports `ErrTeeGap` and holds its
gate.

**Reading.** The protocol puts the agent on the payment lane, signing the
payee's messages through a claim sign API. bflow does not build that API:
the lane ends at the key holder and the agent follows it through the tee.
Only the transport of the agent's input differs.

## Persistence

A station journals every mutating call it makes on the core packages (with
the clock and chain answers they read) and snapshots its own state in one
JSON file, rewritten atomically after every step and message, and replays it
on restart. An accepted commitment is answered only once it is on disk, and
a payee that cannot save holds its gate. A payee server restores each
channel on its own; one that fails is kept on disk, held on its snapshot and
retried. The journal is bounded at 256 MiB. The agent keeps no state file
and rebuilds from the tee.

## The lab chain

`internal/labchain` is a synthetic chain: a UTXO set, script checks,
lock-time finality, blocks, BUMPs and a header tracker, with mining on
demand. `bflow-sim chain` serves it on loopback with a faucet. Every coin on
it is minted by the faucet in a lab faucet transaction, mined at once. That
transaction is not a coinbase, so its coin is spendable at once under
go-sdk's `spv.Verify`, which refuses a coinbase spent less than 100 blocks
deep (faucet and coinbase: only on the synthetic lab chain, for development
and tests):

| Route | What |
| --- | --- |
| `POST /v1/tx` | submit a raw transaction; `422` with the reason when refused |
| `POST /v1/mine?n=<1..100>` | mine empty blocks (coinbase: lab chain only) |
| `GET /v1/height` | the tip height |
| `GET /v1/root?height=<h>` | a block's merkle root, for SPV |
| `GET /v1/tx/{txid}/beef` | the transaction's Atomic BEEF |
| `GET /v1/tx/{txid}/status` | its status |
| `POST /v1/faucet` | `{"pubkey":<33-byte hex>,"sats":n}` returns `{"tx":<raw hex>}`, a mined lab faucet transaction paying the key's P2PKH (faucet: lab chain only) |

`station.LabChainHandler` mounts the same in process. The lab chain is one
implementation of the chain seam, `station.Chain`; a real chain is the
other.

## A real chain

A station needs four things of a chain (`station.Chain`): a header source
for SPV, a way to submit a transaction, the Atomic BEEF of a transaction by
txid, and, on the lab chain only, mining on demand. `internal/realchain`
gives the first three from a real chain's services and refuses the fourth.
A payer also needs a wallet (`station.Wallet`).

```text
   station ── Submit(raw) ──▶ realchain.Chain ── status? then Extended Format ──▶ broadcaster (ARC interface)
                                   │  parents of the inputs ◀── chain view (kept copies first)
   station ◀─ AtomicBEEF(txid) ── realchain.Chain ◀── proof: broadcaster, then chain view
                                   │  only once the header source has reached the proof's block
   station ── SPV (settle.VerifyTx: go-sdk spv.Verify, then depth) ──▶ header source (work checked)
   payer   ── Inputs(sats) ──▶ realchain.Wallet ── createAction, one output to the payer's key ──▶ BRC-100 wallet
```

- **Submit.** The broadcaster is asked first what it knows of the
  transaction. One it holds as taken by the network is done, unless the
  chain view shows one of its inputs spent by another transaction, which is
  a refusal; one it holds as refused stays refused; anything else is sent, in Extended Format, with
  each input's parent taken from the copies this process kept or from the
  chain view. Submit succeeds only when the network took the transaction.
  A refusal, or no verdict within the wait, is an error, and the station
  keeps the transaction and submits it again at each step: a settlement
  until it is taken, a leg's funding until it is taken or the leg's refund
  lock time is reached, a refund from its lock time on. A funding submitted
  even once may be on chain whatever the answer was: the payer writes that
  to its state file before the first submission, keeps the contract alive
  for it, and sends the refund at the lock time.
- **Evidence.** A funding or settlement transaction's evidence is the
  transaction with its merkle path as Atomic BEEF, the same bytes the lab
  chain hands out. The proof comes from the broadcaster for a transaction it
  was sent, else from the chain view. It is handed on only once the header
  source's tip has reached the proof's block, so a header source that is a
  block behind delays the check; it does not fail it.
- **SPV.** Unchanged: `settle.VerifyTx` runs go-sdk's `spv.Verify` against
  the header source and then checks `confirmation_depth`. A header source
  that serves header fields has every header hashed and its proof of work
  checked by bcommon's `headers` before its merkle root is believed; the
  host's own header daemon, named by a bare loopback URL, serves no header
  fields and is trusted. A tip is only a source's word, so a source that
  serves header fields must also show the blocks counted toward
  `confirmation_depth`: the header of the transaction's block and of each
  block on top, every one with its work and naming the one below as its
  parent. A root the header source does not hold at a height it has
  reached is a refusal. A proof one or two blocks above the verifier's own
  tip is treated as not deep enough yet and tried again, which is what lets
  a payee whose header source trails the payer's take the funding a moment
  later; a proof further above the tip is refused, and funding evidence
  still waiting at its leg's refund lock time is dropped. A block
  that is reorganized away takes its proof with it: evidence checked later
  against the new chain is refused, and `confirmation_depth` is the
  protection against acting on a shallow block, as on the lab chain. A
  payee and a payer follow the header source's tip while they run, so merkle
  roots they kept for a few minutes are dropped as soon as the source shows
  a reorganization.
- **The wallet.** For each leg the payer asks the BRC-100 wallet for one
  output to a fresh key of its own derivation (`walletfund.Pay`): the wallet
  picks its coins, pays its own fee and keeps its own change. The payer
  checks the answer is the payment it asked for, and funds the leg from it.
  The funding transaction may be sent while the payment is still unmined;
  the payee counts the leg only once the funding has `confirmation_depth`.
  The wallet is asked only once the tip is read and the leg's numbers have
  passed their checks, for at most `-wallet-budget` satoshis over the
  channel's life (counted when asked, given back only on a plain denial),
  and for nothing more after a payment that may have been made and is not
  held. That hold and the count are in the state file, the hold from before
  the wallet is asked, and only an operator lifts it. The coin the wallet
  hands over is written to the state file before the leg is built, so a leg
  that could not be built, or a restart, uses the same coin again. The first
  leg is tried at each step, with the wallet asked only over a live
  connection and within 30 minutes of the acceptance; after that the
  contract is dead, because the payee drops an unfunded contract at one
  hour.
- **Time.** Nothing mines on demand, so funding and settlement each wait for
  a block of the chain's own. Refund lock times are block heights read from
  the header source.

What is still lab-shaped on a real chain: every settlement ends its leg and
needs a new funded leg ([seams.md](seams.md), cooperative re-anchor), change
and income stay at derived keys and are not swept, and the payee process
holds its key. The path has been run on a private test chain with real
proof of work, not on mainnet or the public testnet.

## Seams

**bgateway (built).** A bgateway router feeds bflow and is gated by it, with
no Go import across the two repositories: its usage tap (`bgw-router
-usage-listen`) serves canonical `gateway-v1` leaves that a payee and an agent
read with `-meter bgw-tap:<url>`, and the agent's funded-state feed gates
the router's `funded` policy rule (`bgw-router -funded-feed`). A publisher
that withholds commitments is throttled, then dropped, and forwarded again
once it commits. `internal/seam` proves it against bgateway's own binaries
([examples.md](examples.md#5-the-bgateway-seam-test)). A bgateway site
gateway's link meter serves the same tap document with `flow5-v1` leaves, one
per directed link, read with `-meter flow5-tap:<url>`.

**1BSV bound mode (built to the record shape).** `meter.UsageRecordConfig`
maps the listener's metering record (egress per class, the aggregate as class
`all`, ingress at rate zero), and `internal/seam` carries a field-for-field
mirror of it, checked against the listener's source when a checkout is
named. A live read needs a read-only aggregator tee, and the listener's
admission input reading the feed belongs to the network: both are open
questions on the network side ([below](#open-questions)), not bflow work.

**Commercial seams (named, not built).** Custody, the consumer wallet, value
shaping, rating and invoicing, pricing, subject ownership, admission,
incentivization, durable enforcement, disputes, operations, scale
and BRC-103 certificate policy. Broadcast and the consumer wallet are built as
far as [A real chain](#a-real-chain) says; cooperative re-anchor, the claim
of one channel and the audit are built
([protocol.md](protocol.md#cooperative-re-anchor)).
Each stand-in and interface is in [seams.md](seams.md).

## Package map

| Package | What |
| --- | --- |
| `core/canon` | canonical JSON: strict guarded parser, encoder, hashes |
| `core/keys` | strict public-key gate, BRC-42/43 key ids, lane and descriptor signatures, lab keys |
| `core/contract` | contract versions 3 and 4, validation, hash, segments, propose/accept/reject |
| `internal/leaf`, `internal/summary` | usage leaves (usage-v1, flow5-v1, gateway-v1), Merkle trees and proofs, summaries, rating |
| `internal/meter` | adapter contract; 1BSV usage records, bgateway usage tap, synthetic flow5 |
| `internal/reconcile` | two-sided reconciliation on cumulatives, tolerance flags, disputes |
| `internal/channel` | 2-of-2 legs, refunds, commitments, completion, cooperative re-anchor, close |
| `internal/settle` | `MCH` payload, jittered triggers, SPV wrapper, net summary |
| `internal/lane` | payment lane: framing, signed envelopes, replay window, descriptors |
| `internal/enforce` | funded predicate, gate, escalator seam, funded-state feed |
| `internal/station` | payer and payee stations, payee server, tee, verify-only agent, sovereign pairing, the many-channel host, state files, the claim and the keyless audit |
| `internal/labchain` | synthetic chain: UTXOs, scripts, lock times, BUMPs, tracker, loopback API and faucet |
| `internal/realchain` | the chain seam on a real chain: broadcaster, chain view, header source and BRC-100 wallet, all through bcommon; the daemons' real-chain flags |
| bcommon `sigbackend` | native (`-tags bdk`, cgo) and pure-Go signature backends, shared with other applications |
| `internal/sweep` | the sweep of commitment tokens into the payee's wallet |
| `internal/seam` | integration proofs against bgateway and the 1BSV listener record shape (tests only) |
| `rxmeter` | a channel-mode consumer's own receive counter, served on the usage tee wire ([rxmeter/README.md](../rxmeter/README.md)) |
| `cmd/bflow-sim` | the end-to-end simulation; `chain` serves the lab chain, `contract` prints an example proposal |
| `cmd/bflow-payer`, `cmd/bflow-payee`, `cmd/bflow-agent` | the daemons |
| `cmd/bflow-station` | the many-channel station (`station.Host`) and its `close` command |
| `cmd/bflow-rxmeter` | the receive counter as a relay in front of the consumer's receiver |
| `cmd/bflow-claim` | claims a channel's open leg for the payee from its state file |
| `cmd/bflow-sweep` | collects the commitment tokens paid to a station into its wallet (`internal/sweep`) |
| `cmd/bflow-audit` | keyless audit of a channel's settlements against the chain and the signed summaries; leaf proofs |
| `cmd/bflow-lab` | not built: a stub that prints what replaces it and exits 2 |

Only `core/canon`, `core/keys`, `core/contract` and `rxmeter` are
importable; the rest of the settlement core lives under `internal/`.

## Design decisions

These rules shape bflow. The ids are stable anchors cited across these
documents.

| Id | Decision | In bflow |
| --- | --- | --- |
| F1 | the `MCH` payload is 104 bytes (the protocol's field list sums to 104) | `settle.PayloadLen`; a test refuses 105 |
| F2 | usage-root trees are RFC 6962 before any on-chain anchor | built on bcommon's `commit`; no leaf-count binding in the root ([protocol.md](protocol.md#usage-summary-and-merkle-tree)) |
| F4 | rolling funding legs are a lab-only reading | built, and the default; the cooperative re-anchor used outside the lab is built behind the payer's `-reanchor`, with the rolling leg as its fallback |
| F7 | a stale funded-state feed holds `stale_windows` credit windows (one for contract v3), then throttles, and never drops for staleness alone | the gate here, and the router's `funded` rule in bgateway; the feed's `channels` entry carries the contract's `stale_windows` for a router to apply (bgateway reads one window today) |
| F8 | an exhausted payee key window throttles after the stale hold (`stale_windows` credit windows) | the agent reads it as a stale control input and evaluates nothing meanwhile |
| F9 | commitments are a settled floor plus prepaid headroom; close pays a derived key | `floor <= cumulative <= floor + prepay_cap_sat`; the headroom is prepaid credit, never payment: the opening commitment carries the whole cap, settlement pays the settled floor (the close its final floor, a payee's own settlement the smallest commitment covering it, a re-anchor its commitment's floor), and unused credit returns to the payer in a credit refund to `"<channel_id> credit-refund <leg>"` (spending only settlement tokens of the channel) or stays in its 2-of-2; close pays `"<channel_id> close"`, carried in every key window; the contract has no `operator_output` |
| | shared routines come from bcommon rather than being duplicated | `commit` (roots), `pushdrop` (the anyone-counterparty derivation), `headers`, `publish`, `nodeapi`, `producer`, `walletfund`, `jsonwallet` and `guard` (a real chain); not `verify`, the carrier SPV with no finality rule: funding and settlement are payments and go through go-sdk's `spv.Verify` ([seams.md](seams.md#bcommon)) |

The contract has no `operator_output`: a contract carrying it on either party
is refused as an unknown key, and the refusal names it
([configuration.md](configuration.md#contract-file)).

## Open questions

- **Aggregator tee.** A live read of the 1BSV listener's usage records needs
  a read-only tee on the operator's usage aggregator; today the adapter
  reads recorded files.
- **Listener admission input.** A per-consumer admission input reading the
  funded-state feed belongs to the network side, not to bflow.
- **Reconciliation of a meter that reads low.** Each side's delta is
  measured from the previous settled (lower) cumulative, so a payer meter
  that reads persistently low is flagged every period until the cumulatives
  realign ([protocol.md](protocol.md#metering)). A gap where the payer
  counted more on a key is flagged only in the period it opens.
