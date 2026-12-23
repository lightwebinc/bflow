# bflow and the pay-per-flow protocol

bflow is a runnable proof of concept of the pay-per-flow protocol. The
protocol of record is the pay-per-flow protocol design (not yet published),
with its companion documents on arrangements, metering, enforcement,
accounting and treasury. This document stands on its own: it walks that
design section by section and states, for each, the rule bflow builds,
where, and every place the proof of concept simplifies or reads it.

Citations: **DESIGN** is the pay-per-flow protocol design, and its section
names are quoted ("Usage summary & Merkle tree"). **design N.N** cites a
section of bflow's build design, which accompanies it (also not yet
published), and **design 3.12 Rn** one of its twelve readings of the
protocol. Every rule cited that way is stated here in full. **F1** to
**F9** are bflow's design decisions
([architecture.md](architecture.md#design-decisions)).

Proof of concept means: the mechanism is proved end to end on a synthetic lab
chain over loopback, and the places where a commercial implementation adds
value are named, not built ([seams.md](seams.md)). bflow picks no prices and
no commercial terms. Every rate, deposit, fee, cap and throttle in code,
fixtures and the simulation is a labeled example.

## How to see it work

```sh
make test-race                        # every package, race detector on
go run ./cmd/bflow-sim                # the end-to-end run; exits non-zero on any failed invariant
go run ./cmd/bflow-sim -v             # the same with every station event
go run -tags bdk ./cmd/bflow-sim -sig-backend native   # with the native signature backend
```

The simulation runs in one process over loopback: a lab chain with its HTTP
API and faucet, a payee server, a payer station, a verify-only agent, the
funded-state feed over HTTP, then a second channel for the refund path and a
sovereign link. It checks 37 invariants (listed at the end) and prints a
per-period table.

The daemons run the same code as separate processes on loopback:
`bflow-sim chain` (lab chain and faucet), `bflow-payee`, `bflow-payer`,
`bflow-agent`, with `bflow-sim contract` printing an example proposal.

## Package map

| Package | Role | DESIGN section |
| --- | --- | --- |
| `core/canon` | canonical JSON, strict guarded parser, hashes | Contract (canonical encoding) |
| `core/keys` | strict key gate, BRC-42/43 key ids, lane and descriptor signatures | Identity & session, Payment addresses |
| `core/contract` | contract v3, propose/accept/reject, segments | Contract |
| `internal/leaf`, `internal/summary` | leaves, Merkle trees, proofs, summaries, rating | Settlement engine (usage summary), Metering |
| `internal/meter` | adapter contract, usagerecord, bgw tap, flow5 synthetic | Metering |
| `internal/reconcile` | two-sided reconciliation on cumulatives | Metering (reconciliation) |
| `internal/channel` | 2-of-2 legs, refunds, commitments, completion, close | Channels, Commitments, Close |
| `internal/settle` | PPF payload, triggers, SPV wrapper, net summary | Settlement engine |
| `internal/lane` | framing, signed envelopes, replay window, loopback connections, descriptors | Identity & session |
| `internal/enforce` | funded predicate, gate, escalator seam, funded-state feed | Enforcement |
| `internal/station` | payer and payee stations, payee server, verify-only agent, sovereign pairing, state files | Modes & architecture |
| `cmd/bflow-payer`, `cmd/bflow-payee`, `cmd/bflow-agent` | the daemons | Configuration sketch |
| `cmd/bflow-sim` | the end-to-end simulation, the lab chain server, example contracts | |

`core/canon`, `core/keys` and `core/contract` are importable; the rest of
the settlement core lives under `internal/`.

## Overview and the two modes

DESIGN: one settlement core, two modes, everything between them
configuration. bflow: one set of packages; the contract's
`arrangement.mode`, `leaf_schema` and `subjects` select the behavior.
`internal/station.Station` is one side of one channel in either mode.

## Design principles

| Principle | How bflow holds it |
| --- | --- |
| 1. Payment leads service | The first commitment (seq 1) is sent before any service, over the empty summary, and is pure headroom. Every later commitment is the rated reconciled floor plus headroom within `prepay_cap_sat` (design 3.12 R9). The gate compares the best commitment with the payee's own meter plus lookahead. |
| 2. Two-sided metering is delivery proof | Each side meters on its own adapter, signs a `METER_SUMMARY`, and both reconcile identically (`internal/reconcile`): the lower cumulative settles, divergence beyond tolerance is flagged, persistent divergence raises a dispute with both signed summaries and Merkle proofs. |
| 3. The settlement layer is unit-blind | `COMMITMENT` carries cumulative satoshis and a summary hash only; units live in leaves and dims, rates in the pinned schedule. |
| 4. One admission authority | In bound mode the gate is exported state (the feed). The broker suspend path is the named `enforce.Escalator` seam; the listener admission input is a network question (seams.md). |
| 5. Edges hold no value | `bflow-agent` verifies with public keys only: the payer's identity from the contract, the pinned payee identity, and leg and settlement keys from payee-signed descriptors. A test asserts no agent field can hold a key and its channel core cannot counter-sign. |
| 6. Adopt, don't reinvent | go-sdk v1.7.11 for transactions, scripts, BRC-42, BEEF, SPV; the native libsecp256k1 backend through go-sdk's `transaction/bdk`; bcommon v0.68.0 for RFC 6962 roots (`commit`), the anyone-counterparty derivation (`pushdrop`) and a real chain's header source, broadcaster, chain view and wallet; payments verify through go-sdk's `spv.Verify` ([seams.md](seams.md#bcommon)). Every externally supplied key passes the strict gate first (bcommon `guard.ParsePubKey`; go-sdk up to v1.7.6 accepted a compressed key with x >= p, and the gate does not depend on the SDK refusing it). go-wallet-toolbox is a seam, not used; a broadcaster with the ARC interface is used through bcommon on a real chain. |

## Terminology

bflow uses DESIGN's terms. Additions: a **leg** is one funded 2-of-2 of a
half-channel (design 3.3); a channel rolls through legs because a settlement
spends its leg (design 3.12 R1). A **station** is one side of one channel. The
**tee** is the payee key holder's read-only record stream a verify-only
agent follows.

## Modes and architecture

### Bound mode

DESIGN places a verify-only agent at the edge, a central channel service and
a treasury. bflow:

- `bflow-payee` (station package `Server`) is the operator side: it
  terminates the payment lane, accepts contracts, counter-signs refunds,
  checks funding, verifies commitments, reconciles, gates, settles. It holds
  the payee key, so it plays both the channel service and the key holder
  (the claim and treasury stand-in).
- `bflow-agent` is the verify-only edge agent: its own meter, its own
  reconciliation of the two signed summary streams, its own gate and feed,
  no private key.
- **PoC reading.** DESIGN puts the agent on the payment lane, signing the
  payee's messages through a claim sign API (design 3.8). claim is a later
  build step, so here the lane terminates at the key holder and the agent
  follows it through the tee (`GET /v1/tee`). Every tee record is signed by
  the payer or the pinned payee, so the tee needs no trust; only the
  transport of the agent's input differs from DESIGN.
- The agent's gate treats an unreadable tee as a stale control input (fail
  functional, below).

### Sovereign mode

Two stations, identical software, both directions metered by both parties
(`station.Sovereign`: each station is the payer of the half-channel for the
carriage it receives and the payee of the other). Each station's own wallet
funds its deposits.

**PoC simplification S1 (net settlement).** DESIGN's A4 discipline is
net-settle: one net transaction per period from the net payer. The contract
v3 schema has only `discipline: prepay`, and net-settle is protocol still
to build (DESIGN phase 6, design lever 8.2).
bflow runs the link as two prepay half-channels, each settling its own legs,
and computes DESIGN's SettlementSummary every period (`Sovereign.Net`: owed
each way, net payer, net amount) from the two half-channels' reconciled
summaries; the simulation checks both stations reach identical values. The
net transaction builder exists (`settle.BuildNetTx`, `CheckNetTx`) and is not
wired into the stations. The sovereign meter is synthetic flow5-v1
(`meter.Flow5Synth`); eBPF/XDP is lever 8.7.

## Identity and session

DESIGN: in bound mode no handshake, every PPF message signed by the payment
identity key regardless of transport; in sovereign mode BRC-103/104.

bflow's lane (`internal/lane`):

- Frames: 4-byte big-endian length, bound checked before allocation
  (default 1 MiB).
- Envelope: canonical JSON `{body, channel_id, lane_seq, nonce, sender, sig,
  ts, type, v}`, signed by the sender's identity under `[2, "pay per flow"]`,
  key id `"<channel_id> lane"`, counterparty anyone, over
  SHA-256(`"bflow-lane-v1"` || canonical envelope without sig). Verifiable
  from the identity key alone, so signed summaries and contract signatures
  are dispute evidence.
- Replay: `lane_seq` from 1 to 2^53-1 (so every JSON implementation signs
  the same bytes), strictly increasing per (channel, sender) by at most
  2^20 per envelope, advanced only once the envelope signature verified
  (for a `COMMITMENT`, once payer_sig verified on that same message); a
  bounded window of 1,024 nonces per (channel, sender); and a freshness
  window on `ts` (default 5 minutes). The window is persisted with the
  station.
- A `COMMITMENT` defers only its envelope signature, never its sender: an
  envelope that does not name the payer is refused before the channel core
  sees it. An exact resend of a commitment already accepted (the payee
  answers it again when its `COMMITMENT_RESULT` was lost) proves nothing by
  itself, since anyone can re-wrap an accepted commitment from the tee, so a
  resend must carry a verifying envelope signature before it moves the
  window, takes the connection or is answered. The station tells the two
  apart by whether the core ran its ECDSA on that call.
- Connections: loopback only (listen and dial refuse anything else),
  per-connection bounds: frame size, a 10-minute idle deadline, a 256-frame
  outbox drained by its own writer, a bad-message budget of 16 after which
  the connection is closed, and at most 64 connections per listener.
- A connection becomes the one a station sends on only after a message on it
  authenticated (an envelope signature from the peer, or a fresh payer_sig);
  a refusal is charged to the connection it arrived on.
- Admission (payee server): a proposal is refused when it names a subject
  another payer's open channel holds (`subject_held`), when a bgw-v1 subject
  is not the payer's own key (`subject_not_payer`), or past the server's
  bounds on stations and unfunded contracts, per server, per payer and per
  connection (`station.Limits`); an accepted contract whose first leg is
  not funded within `UnfundedTTL` is expired with its state file. The
  pre-contract replay window evicts its oldest entry when full. These are
  PoC bounds with labeled values; admission control proper is a seam.

**PoC simplification S2 (session).** No BRC-103/104 at the wire (design 3.15:
bound mode needs none, and go-sdk's auth message parses identity keys
without the strict gate). `lane.Session` is the seam; with BRC-103 the
envelope body becomes the general-message payload and BRC-103's nonces
replace the nonce window.

**PoC addition S3.** The `ts` member and its freshness window are not in
design 3.15; bflow adds them so replay protection covers seq, nonce and
freshness. Lane framing, `ts` and message names are not frozen; the
signature triple is.

**Message set.** DESIGN's `CONTRACT_PROPOSE`, `CONTRACT_ACCEPT`,
`CONTRACT_REJECT`, `CHANNEL_OPEN`, `CHANNEL_OPEN_ACK`, `COMMITMENT` and
`METER_SUMMARY`, plus bflow's `CHANNEL_FUNDED`,
`COMMITMENT_RESULT`, `SETTLE_INTENT`, `LEG_SETTLED` and `CLOSE` (DESIGN's
signed "close requests", named in design 3.11 and 3.15), and the three
messages of a cooperative re-anchor, `REANCHOR_PROPOSE`, `REANCHOR_SIGNED`
and `REANCHOR_COMPLETE` (fields under
[Cooperative re-anchor](#cooperative-re-anchor)).
`LEG_SETTLED` carries the txid; the payer fetches the Atomic BEEF from its
own chain source and SPV-verifies it (PoC choice: the body format is the
channel package's and carries no BEEF).

## Contract

DESIGN's canonical JSON contract, `version: 3` (design 3.2): version 2's
document plus `arrangement.subjects`,
`settlement.reconciliation_tolerance_bp`, `amount_threshold_sat`,
`units_threshold`, `prepay_cap_sat`. Exchange: `CONTRACT_PROPOSE {contract}`
signed by the payer; the payee checks it names this payee, that the channel
id is new with this payer (`channel.Registry`), that it holds the pinned rate
schedule, and its own policy; it answers `CONTRACT_ACCEPT {contract_hash}` or
`CONTRACT_REJECT {contract_hash, reason, counter?}`. A payer takes a
counter-proposal when it holds the counter's schedule (policy), and proposes
it. The simulation exercises reject, counter and accept.

**Contract v3 has no `operator_output`.** DESIGN's payee `operator_output`
existed only as the close output; design decision F9 has close pay the payee's
derived `"<channel_id> close"` key, and the contract format is frozen at
first publish, so v3 drops the field. A v3 contract carrying
`parties.payee.operator_output` or `parties.payer.operator_output`, in a
contract file, a `CONTRACT_PROPOSE` or a reject's counter, is refused like
any unknown key, with a message naming the key and decision F9.

**PoC simplification S4.** Only the payer proposes. Segment appends
(renegotiation) are implemented in `core/contract` and `internal/reconcile`
but the stations do not drive a mid-channel segment round.

**PoC simplification S5.** The rate schedule is a local `bflow-rates-v1` file,
a lab stand-in for the rating catalog's resolved plan (design 3.2).

## Channels

### Funding and refund

DESIGN's order holds: the payer builds the funding transaction and the
refund, `CHANNEL_OPEN` carries the unsigned refund and the payer's signature,
the payee checks the refund's shape, lock time, sequence, destination and fee
and answers `CHANNEL_OPEN_ACK` with its signature, and only then does the
payer release and broadcast the funding. The payer then sends
`CHANNEL_FUNDED` with Atomic BEEF, which the payee SPV-verifies to
`confirmation_depth` before counting any commitment (design 3.12 R6). The
simulation asserts the refund signature verified before the funding
broadcast.

**PoC simplification S6.** Deposits are a fixed example per leg
(`Policy.DepositSat`); DESIGN sizes them through the treasury's value
shaping sampler. Miner fees come out of the deposit (`settle_fee_sat`, design
3.12 R3). The lab wallet mints one faucet coin per leg.

### Legs (a reading)

A Spillman commitment spends the funding output, so a settlement ends its
leg (design 3.12 R1). The payee's trigger sends `SETTLE_INTENT`, the payer
opens leg k+1, and once k+1 is funded to depth the payee freezes leg k at
its best, completes and broadcasts it, and sends `LEG_SETTLED`; the payer
verifies it with SPV and moves to k+1 from the settled cumulative. Service
does not blink: leg k keeps counting until k+1 is confirmed. The payer also
opens k+1 early when leg k nears its deposit. Rolling legs suit a chain that
confirms on demand (design decision F4): every settlement waits for a new
funding transaction to confirm. A payer started with `-reanchor` continues
the channel with a cooperative re-anchor instead (lever 8.1, below), and
rolls a leg only when a re-anchor is not taken or not worth its fee.

### Cooperative re-anchor

DESIGN "Settlement and re-anchor": the settlement of leg k carries the next
leg inside itself. Its output 2 is not change to the payer but a new 2-of-2
funding output under leg k+1's keys, holding what is left of the deposit:

```text
input 0 : leg k funding outpoint
out 0   : cumulative - settled_base -> P2PKH(payee key "<channel_id> <seq>")
out 1   : 0 sat, the PPF payload of the settled commitment
out 2   : deposit - out0 - settle_fee -> bare 2-of-2 of leg k+1's funding keys
```

Leg k+1's funding outpoint is `(settlement txid, 2)`. No wallet is asked and
no funding transaction waits for a block: commitments continue on leg k+1 at
once, from the settled cumulative. `seq` and `cumulative_sat` stay
channel-wide.

The order, and who holds what after each step:

| Step | Message | Sender | After it |
| --- | --- | --- | --- |
| 0 | `SETTLE_INTENT {leg}` | payee | The payee has asked to settle leg k. It signs a re-anchor only of a leg it asked to settle. |
| 1 | `REANCHOR_PROPOSE {leg, seq}` | payer | The payer names its latest commitment on leg k and signs nothing more on that leg. Nothing is spendable that was not before. |
| 2 | `REANCHOR_SIGNED {leg, seq, payee_sig}` | payee | The payee has checked that `seq` is the best commitment it holds, rebuilt the re-anchor of it, and signed its half. From here it counts no commitment on leg k. The payer holds a transaction only it can complete; the payee still holds the best commitment, complete-able by itself alone. |
| 3 | `CHANNEL_OPEN {leg k+1, reanchor_of k, funding_txid, funding_vout 2, refund...}` | payer | The payer has verified `payee_sig`, added its own signature and kept the completed settlement to itself. Its txid fixes output 2's outpoint, so it sends the refund of that output for counter-signature, as at open. |
| 4 | `CHANNEL_OPEN_ACK {leg k+1, payee_refund_sig}` | payee | The payee has checked the refund against the re-anchor it signed (outpoint, amount, lock time, destination, fee) and counter-signed it. The payer now holds a refund of the remaining deposit. |
| 5 | `REANCHOR_COMPLETE {leg, payer_sig}` | payer | The payer's state file records the release first. The payee verifies the signature, checks that the completed txid is the outpoint it counter-signed the refund of, makes leg k+1 active, broadcasts the settlement and sends `LEG_SETTLED`. Only the payee broadcasts a re-anchor. |

The payer never shows its signature on the settlement before it holds the
continuation refund, so its remaining deposit is recoverable at every step,
as at open. The settlement counts as settled only at `confirmation_depth`:
the payer verifies it by SPV exactly as it verifies any `LEG_SETTLED`, and
the next re-anchor waits for that.

Fields, all in canonical JSON bodies inside the signed lane envelope:

| Message | Field | Meaning |
| --- | --- | --- |
| `REANCHOR_PROPOSE` | `leg` | The leg to settle. Must be the leg the payee asked for. |
| | `seq` | The commitment to settle it at: the payer's latest on that leg. Never 0 and never the close. |
| `REANCHOR_SIGNED` | `leg`, `seq` | As proposed. |
| | `payee_sig` | The payee's signature on input 0 of the re-anchor settlement (DER plus the sighash byte, hex), by its funding key of the leg. |
| `REANCHOR_COMPLETE` | `leg` | The leg settled. |
| | `payer_sig` | The payer's signature on the same input. |
| `CHANNEL_OPEN` | `reanchor_of` | New member, always written. 0: a funded leg, as before. k: the leg is output 2 of leg k's re-anchor; then `leg` must be k+1 and `funding_vout` 2, or the message is refused when it is decoded. |

A re-anchor leg is never announced with `CHANNEL_FUNDED`: there is no
funding transaction to prove. The payee already knows the output, because it
signed the transaction that makes it. The verify-only agent follows it from
the leg descriptor, which carries the funding outpoint.

What a re-anchor is refused for (payee, before signing): a leg it did not
ask to settle, a `seq` that is not its best on the leg, a leg with no
commitment, a leg in its refund window, a successor leg already open, a
re-anchor already under way, a settlement that would leave nothing for
output 2. Before counter-signing: a refund that does not
spend output 2 of the transaction it signed, for the amount left, with a
lock time inside the same bounds as any leg. Before broadcasting: a payer
signature that does not verify, or a completed txid other than the one the
refund was signed for.

When a re-anchor is abandoned, at any step, nobody is stuck and no coin is
lost. There is no refusal message: silence is the refusal.

- The payee waits `ReanchorWait` (30 seconds by default) from its signature,
  or until the leg reaches its refund window, whichever is first. Then it
  drops the re-anchor and its leg, completes the best commitment it holds on
  leg k and broadcasts that. This is the ordinary settlement, with the rest
  paid to the payer's change key.
- The payer waits the same time, then drops the re-anchor. It signs nothing
  more on leg k. When `LEG_SETTLED` arrives it verifies the settlement and
  funds leg k+1 with new coin, the rolling path. It does not try to
  re-anchor that leg again.
- A payer that released (step 5) keeps the leg as `reanchored` until the
  chain shows which transaction spent leg k: the re-anchor (leg k+1 is real)
  or the plain commitment (leg k+1 never existed; it funds a new one).
  Commitments it signed on leg k+1 meanwhile spend an output that is then
  not on chain, so they bind nobody.
- A re-anchor never mined, or whose input is spent by another transaction,
  is the same case: SPV shows the other spend, or the refund of leg k
  matures and the payer takes the deposit back.
- Every step is in the state file before its message leaves, and a restart
  at any step sends the pending message again or gives the re-anchor up by
  the same rules. Replaying the journal rebuilds the same transactions and
  the same txids.

The payer re-anchors a leg only while that is worth it: the remainder must
cover another settlement fee and the roll margin (`Policy.RollMarginSat`,
by default twice `prepay_cap_sat`). Otherwise it funds a new leg. A settle
request that arrives while the re-anchor before it is still short of depth
is kept and answered once that one is verified.

Known limits of this implementation:

- The payee can sign its half again with another nonce and broadcast a
  re-anchor with another txid. The payer's continuation refund then names an
  outpoint that never exists. The payee gains nothing by it (the amounts are
  the same, and its own commitments on leg k+1 are void too), but the
  remaining deposit then needs the payee's signature to move. The payer
  detects it when it verifies the settlement (the txid is not the one it
  completed), signs nothing more and reports it. Closing this takes a
  signature scheme that fixes the txid, or a refund that both parties can
  re-sign; neither is built.
- A third party that alters a signature's encoding before the transaction is
  mined has the same effect. The chain's own rules on signature encoding
  are what stand against it.
- The fallback after a payee that gave up assumes the payer does not then
  broadcast the re-anchor by itself: it cannot, because only the payee holds
  both signatures on it before step 5, and after step 5 the payee is the one
  that decides which of its two valid spends it sends.

### Cardinality

One channel per (payer, payee). The payee server keys stations by channel id
and refuses a reused channel id per payer.

## Commitments

The payer signs `COMMITMENT {channel_id, leg, seq, cumulative_sat,
usage_summary_hash, payer_sig}`; both sides rebuild the transaction
deterministically. The payee verifies cheapest first, ECDSA last (design
3.4 steps 1 to 8, `channel.Payee.Accept`), and keeps the best. The summary a
commitment hashes is one of the payee's last reconciled summaries re-issued
under the commitment's seq (or the empty opening summary), found by hash
comparison.

**Floor and headroom (design 3.12 R9, design decision F9).** As in DESIGN,
the amount is a floor plus prepaid headroom: `rate(summary) <=
cumulative_sat <= rate(summary) + prepay_cap_sat`, checked by the payer
before it signs and by the payee before it counts (`TestFloorAndCap`). The
payer's headroom policy (`Policy.HeadroomPeriods`, default
lookahead_periods + 2 periods of its recent spend, plus the tolerance on the
floor, within the cap) is a PoC parameter, the `HeadroomPolicy` seam.

**Ban budget.** A refusal counts against the channel only when the envelope
verifies under the payer's identity; otherwise it is charged to the
connection. A test floods forged commitments that claim the payer's identity
and checks none is counted against the channel and the honest payer carries
on.

## Metering

The stations never meter; they ingest `meter.Reading` values from adapters:

- bound mode: `meter.UsageRecordConfig` maps the 1BSV listener's record shape
  (recorded files; `-meter usagerecord:<file>`);
- bgateway: `meter.BgwTap` reads the router's tap over loopback
  (`-meter bgw-tap:<url>`);
- sovereign: `meter.Flow5Synth`, synthetic (`-meter flow5:<link>:<seed>`).

Periods close at their end plus a grace (default 2 s); each side then signs
its own `METER_SUMMARY` and the two reconcile on cumulatives (lower settles,
tolerance flags, dispute after 3 consecutive flagged periods, all in
`internal/reconcile`). Both sides compute byte-identical reconciled
summaries; the simulation compares the hashes every period.

**PoC simplification S7.** No live aggregator tee: its read moves the
journal's served mark (design 5.2, a network question). The simulation feeds
synthetic listener-shaped records to both sides; the payer's is its own
receive count in the same shape.

**Open question: a meter that reads low.** `internal/reconcile`
measures each side's delta from the previous settled (lower) cumulative, so a
payer meter that reads persistently low accumulates a gap that is flagged in
every later period, and a dispute follows every three periods, until the
cumulatives realign. Boundary skew that washes out in cumulative terms is
never flagged. The simulation models the in-tolerance skew as boundary
in-flight bytes (which wash out) and the out-of-tolerance skew as an
application backlog that drains in period 7.

## Settlement engine

### Triggers

`settle.Trigger` per leg: refund safety, deposit, elapsed
(`max_unsettled_periods` periods), amount, units, each jittered once per leg
from a seed drawn from crypto/rand and persisted with the station (so a
restarted station keeps its thresholds). Refund safety settles the leg at
once (`SettleLeg`); any other trigger asks for the next leg with
`SETTLE_INTENT`, which the payer answers with a re-anchor (`-reanchor`) or
with a newly funded leg.

### Usage summary and Merkle tree

Design decision F2: the usage-root trees are RFC 6962 before any on-chain
anchor, built by the `commit` package of bcommon. Each metered direction's leaves are sorted by SHA-256 of the
leaf key, and their leaf hashes (SHA-256 of each leaf's canonical bytes) are
the tree's 32-byte members:

```text
leaf node      = SHA-256(0x00 || leaf hash)
interior node  = SHA-256(0x01 || left || right), split at the largest power of two below the count
empty tree     = SHA-256 of the empty string
usage_root     = SHA-256(0x02 || tree roots in direction order, "egress" before "ingress")
```

The summary's `leaf_root` is the direction's tree root. A
duplicated-last tree would need the leaf count bound into a direction root,
because `[a, b, c]` and `[a, b, c, c]` share a tree root under it. RFC 6962
never duplicates a node and keeps leaves apart from interior nodes by
prefix, so bflow binds no count into the root. The summary
keeps `leaf_count` as a field under `usage_summary_hash`, which the `PPF`
payload carries, and a meter summary whose declared count or root does not
match its leaves is still refused for proofs.

A single-leaf disclosure proof is the leaf, its index, its direction's
leaf count, its sibling path and the other direction's tree root. The index
and count give the side of each sibling, as RFC 6962's own verification
does; the verifier refuses an index at or above the count and a path whose
length is not the one they give. They are not bound into the root, so a
proof proves the leaf is in the tree, not its position. The simulation plays
an auditor: it SPV-verifies a mined settlement, reads the 104-byte PPF
payload from output 1, verifies one leaf's proof against the usage root
there, and shows a tampered leaf refused.

### Net settlement (sovereign)

See S1: computed and cross-checked every period, not broadcast as one net
transaction.

### Payment addresses

Every settlement pays the payee's BRC-42 key `"<channel_id> <seq>"` under
`[2, "pay per flow"]`, and the close pays its `"<channel_id> close"` key
(below); funding, change and refund keys add `fund`, `change` and `refund`
key ids (design 3.8). No address is reused: the close key id is never a
settlement key id, and a test checks the close key against every key of the
first windows. A verify-only agent receives the payee's settlement keys in
signed key windows (1,024 keys each), each window also carrying the close
key (one per channel: a window whose close key differs from an earlier
window's, or equals one of its settlement keys, is refused), and its leg
keys in signed leg descriptors, domain `"bflow-desc-v1"`, with a monotonic
push counter; forged, replayed, payer-signed and wrong-channel descriptors
are refused (tested).

### Transaction structure

DESIGN's outputs: out 0 to the derived payee key, out 1 the PPF OP_RETURN,
out 2 change to the payer's derived change key (omitted when zero), or in a
re-anchor settlement the next leg's 2-of-2 funding output. The
payload is 104 bytes, DESIGN's field list (design 3.12 R4, design decision
F1); a 105-byte payload is refused (tested).

### Broadcast and proofs

**PoC simplification S8.** `station.Chain` is satisfied by the lab chain's
loopback client, which mines on demand (`-lab-mine`) and mints the BUMPs,
and by `realchain.Chain`, which submits through a broadcaster with the ARC
interface, reads proofs from it and from a chain view, and checks them
against a header source ([architecture.md](architecture.md#a-real-chain)).
There are no mined-status callbacks: a station asks at every step. The
fabric-native ingress lane is still the `Chain` seam. A settlement whose
broadcast fails is kept and retried every step, never dropped (tested).

### Close

The payer sends `CLOSE {reason}` and a close commitment with seq
`0xFFFFFFFF` (design 3.11) whose output 0 pays the payee's freshly derived
BRC-42 key, key id `"<channel_id> close"` under `[2, "pay per flow"]`, the
protocol id of the settlement keys (design decision F9, replacing design 3.12
R10's reused `operator_output`: addresses are never reused). The payee
accepts it with the same checks, rebuilding the transaction with that key,
so a close paying any other key or script fails on the signature; it
completes and broadcasts it, closes the gate and sends `LEG_SETTLED`; the
payer verifies it by SPV and refuses a close settlement whose output 0 is
not that key. The verify-only agent verifies the close from the close key in
the payee's signed key windows. The simulation checks the close pays the
derived key, that no settlement's output 0 repeats another's, that the agent
verified the close, and that the sum of output 0 over all settlements equals
the close cumulative. Contract v3 carries no close output: DESIGN's
`parties.payee.operator_output` is not a v3 key (see Contract, above).
Prepaid headroom left at close is at most `prepay_cap_sat`; returning it is
an accounting matter (seams.md).

### Refund

A leg whose refund has matured while unsettled (the payee missed its
refund-safety settlement, or vanished) is refunded by the payer station at
its next step. The simulation runs a second channel whose payee vanishes
after funding: the refund is refused before its lock time, accepted after,
mined, and SPV-verified.

### Claim

DESIGN's treasury "claims" by completing and broadcasting the best
commitment the payee holds, at close or when a payer does not re-anchor. A
running `bflow-payee` does this by itself: at close, at the refund-safety
trigger, and when a re-anchor is given up. `bflow-claim` is the same act
asked for by an operator, for a channel whose payer is gone and that should
be settled now. It restores the payee's station from its state file, gives up
any re-anchor under way, fixes the open leg at its best commitment,
completes it, writes the completed transaction to the state file, and only
then broadcasts it. It then reads the transaction back and verifies it by
SPV to `confirmation_depth`. Running it again changes nothing: a leg already
claimed is not claimed twice, and a claim the chain has not taken is sent
again. A leg with no commitment has nothing to claim; the payer's refund
recovers it. It signs nothing the payee had not already accepted.

Not built: the bound-mode sign service of design 3.8 (an agent that holds no
key and asks a claim service to sign each payee message), and claim batching
across channels. `bflow-payee` holds the payee key itself (seams.md).

### Audit

`bflow-audit` holds no key, writes nothing and submits nothing. From one
side's state file, the rate schedules and the chain it checks that the
settlements match what was metered:

1. The two signed `METER_SUMMARY` envelopes of every reconciled period are
   verified under the contract's payer and payee keys, and the periods are
   reconciled again from them, in order.
2. Every settlement on file is read from the chain and SPV-verified to
   `confirmation_depth` (`settle.VerifyTx`).
3. Its PPF payload must name the contract and the recorded seq, and seqs
   must rise.
4. Its input must be output 2 of the re-anchor before it, or a funding
   transaction that is itself proven to depth. The deposit, the fee and the
   next leg's amount are read from those transactions.
5. Output 0, summed over the settlements, must equal the cumulative on file
   at each step.
6. The summary hash in the payload must be a reconciled period's summary
   under that seq (or the empty opening summary), the usage root must be
   that summary's, and the cumulative paid must lie between that summary's
   rating and the rating plus `prepay_cap_sat`.

Anything that does not check is a finding; the command exits 1 with
findings. It also builds a single-leaf proof from a state file
(`-prove <period>:<direction>`) and verifies such a proof against the usage
root of a mined settlement alone, given only the contract (design 3.5).

Limits: the audit sees the settlements the state file names. A settlement
left out of the file shows as a break in the chain of legs only when a later
one is present; whether the last settlement on file is the last on chain is
not checked (that takes a spend lookup, which the audit does not do). The
payee's output keys are BRC-42 keys that only the two parties can derive, so
the audit checks amounts, not who holds the key of output 0.

## Enforcement

`internal/enforce`:

- Predicate: `best_commitment.cumulative_sat >= owed(own meter, the period in
  progress included) + lookahead_periods * expected_period_spend`, with
  expected spend the largest owed delta over the last 3 periods (design
  3.14).
- Gate states: `funded`; `lapsed` (the contract's `lapse_action`, throttled or
  dropped); `delinquent` after `max_unsettled_periods` periods in lapse, when
  the durable path is asked; `closed`. A verified commitment that makes the
  predicate true restores `funded` at once. The gate never escalates a
  throttle contract to a drop by itself (design 3.12 R12): the `Escalator`
  decides from `delinquency_action` (PoC: `notify` keeps the lapse action,
  `suspend` and `close` drop) and writes an evidence record.
- Fail functional: a silent meter freezes owed; a stale control input (for
  the agent, the tee) holds the last state for one credit window after it
  goes stale, then throttles a funded payer, and never drops or escalates on
  an outage alone.
- The funded-state feed: `GET /v1/funded`, `GET /v1/funded?payer=<key>`
  (strict gate on the key), `GET /v1/funded?subject=<id>`, and an atomic JSON
  file. Per-subject states use design 5.1's vocabulary
  (`funded|throttled|dropped`); bgw-v1 subjects appear under `publishers`
  exactly as design 5.1 specifies, other schemas under `subjects`, and each
  payer under `payers`. The golden is `internal/enforce/testdata/feed-v1.json`.
- A channel reaches the feed with its first funded leg; before that it has
  paid nothing, its gate neither lapses nor escalates, and it names no
  subject. A payer's entry is the most restrictive of its open channels (a
  closed channel counts only when all are closed, so a rollover to a
  replacement channel reads as the replacement). A subject is the most
  permissive of its payer's channels, and the most restrictive across
  payers, so no second payer can lift an owner's throttle or drop.
- A payee that cannot save its state answers no commitment accepted and
  holds its gate (a stale control input: held, then throttled) until a
  save succeeds; `Info.SaveFailing` reports it. A payee never counter-signs
  a refund while it cannot read the chain tip; the payer resends
  `CHANNEL_OPEN` every step until acked.

**PoC simplification S9.** Actuation is proved only through the simulation's
stand-in for the listener's admission input: a throttled payer's next period
is delivered at the feed's token-bucket rate. The listener admission input
and the broker's suspend primitive are seams.

**Reading S10 (stale control).** design 3.14 says a
silent control plane means "state unchanged". The gate keeps the last known
state for one credit window after its control input goes stale, then
throttles, and never drops or escalates for staleness alone, the rule the
protocol's enforcement document states: design 3.12
R11's treatment generalized from an exhausted key window to any stale
control input. Design decision F7 applies it to a stale
funded-state feed (bgateway's router applies the same rule to the feed it
reads); a tolerance of N credit windows as a contract term is recorded as a
possible later upgrade and is not built. Design decision F8 bounds the
bounded exhausted key window: an agent that lacks the payee key for a
commitment's seq cannot verify payment, so it reads the condition as a stale
control input and evaluates nothing until keys arrive, not even its last
verified commitment against its own growing meter (that would lapse, and on a
`drop` contract drop, a payer who may well have paid); it holds, then
throttles, never drops (`TestExhaustedKeyWindowHoldsThenThrottles`).

## Custody and treasury

**PoC simplification S11.** Keys are `keys.LocalDeriver` over a key file or a
lab key label. `bflow-claim` is the one treasury act that is built: an
operator's claim of one channel ([Claim](#claim)). The rest of the treasury
(key hierarchy, hot caps, claims batching, sweeps, governance through
BRC-100 wallets, edge authentication to the signer) is not built;
`keys.Deriver` and `lane.Signer` are the seams.

## Accounting integration

Not built (seams.md): settlement posting, unearned revenue, drift monitors.
Stations record every settlement (leg, seq, txid, cumulative, output 0, the
reconciled period it covers, summary hash) as the input such posting needs.

## Security considerations

| Threat (DESIGN) | Where bflow handles it |
| --- | --- |
| Non-payment | Payment leads service (seq 1 before service; floor plus headroom); the gate lapses when commitments stop covering delivery. |
| Delivery fraud | Two-sided metering; the lower cumulative settles. |
| Replay | Lane replay window (seq, nonce, freshness); commitment seq monotonic; `contract_hash + seq` in every payload. |
| Channel-open floods | One unfunded leg at a time per channel; channel id unique per payer; bounded stations and unfunded contracts per server, payer and connection, with expiry of contracts never funded; unfunded channels stay off the feed. `min_deposit`, `max_channels` and admission proper are seams. |
| Subject squatting | A proposal naming another payer's held subject is refused; bgw-v1 subjects must be the payer's key; the feed merges a subject most restrictive across payers. Ownership records are the broker seam. |
| Lane hijack by re-wrapped commitments | Sender must be the payer; an exact resend needs a verifying envelope signature; `lane_seq` jumps are bounded. |
| Invalid-commitment floods | Cheap checks first; the ban budget moves only for refusals whose envelope verifies; others are charged to the connection, which closes after its budget. |
| Double spend of settlement | SPV to `confirmation_depth` before settled (payer and payee); the lab chain refuses double spends. |
| Metering manipulation | Tolerance flags, signed summaries and Merkle proofs as dispute evidence. |
| Key compromise | Per-period BRC-42 keys; identity keys never on-chain. |
| Payee disappearance | Counter-signed refund; the payer refunds a matured unsettled leg. |
| Payer disappearance | The payee's refund-safety trigger settles before the refund matures; `bflow-claim` settles at once. |
| Re-anchor abandoned | The payee signs first and keeps its best commitment; the payer releases its signature only once it holds the continuation refund; either side gives up on a timeout and the leg settles the ordinary way. |
| Re-anchor with wrong amounts, keys, lock time or a reused seq | Both sides rebuild the transaction and the refund from the contract and their own state; a signature over anything else does not verify. |
| Parser attacks | Every wire and file input is bounded before allocation: frames, envelopes, bodies, descriptors, tee responses, faucet traffic, state files, key and schedule files. |
| Non-canonical keys | Every external key passes the strict gate (bcommon `guard.ParsePubKey` behind `keys.ParsePubKey`) before go-sdk: envelope senders, contract identities, descriptor keys, feed queries, the agent's pinned key. |

## Persistence

**PoC simplification S12.** The core packages keep state in memory and export
none. A station therefore journals every mutating call it makes on them
(with the clock and chain tip those calls read) and, on restart, replays the
journal into fresh cores, then loads its own snapshot (lane counters, replay
window, gate, pending messages, trigger seeds, settlements, a re-anchor
under way with its step). The whole state
file is rewritten atomically after every step and message, and an accepted
commitment is answered only once it is on disk. SPV checks are journalled
with the chain's answers (the tip and the merkle roots it confirmed) and
replay against them, so a station restarts during a chain outage; an older
entry without them re-verifies live, and a failure there is `ErrRetry`
(keep the file), never `ErrState`. A payee server restores each channel on
its own: one that fails is logged, kept on disk, held on its persisted gate
snapshot, refused to new proposals and retried (`Server.Failed`,
`Server.Sweep`). The journal grows with the channel (bound 256 MiB), and
rewriting it whole per step costs O(n^2) writes over a channel's life;
compaction, replication and HA are the operations seam. The verify-only
agent keeps no state file: it rebuilds from the tee, a bounded ring of
4,096 records per channel, which holds only while the ring has not passed
it. An agent that starts or restarts after the ring dropped records it
never read binds the contract from the tee's pinned header (contract
exchange and funded legs' descriptors), holds its gate (stale, then
throttled, never dropped) and reports `ErrTeeWrapped`: its reconciliation
cannot restart mid-stream, and resyncing it from a checkpoint is the
operations seam.

## The simulation's invariants

Contract propose, reject with counter, accept; refund counter-signed before
funding; the opening commitment is pure headroom; both stations restart from
their state files mid-run and carry on; every period reconciled to the same
summary hash on both sides; tolerance flags exactly on the out-of-tolerance
periods; one dispute raised after three flagged periods; funded throughout
while the payer's meter reads low within tolerance; a lapse throttles
delivery and a top-up restores it; periodic settlements on jittered
triggers with leg rolls; every settlement SPV-verified by the payer; a
settlement mined with the PPF payload; one leaf proven to an auditor against
the on-chain usage root; a tampered leaf refused; the verify-only agent
agrees with the payee every period; the agent holds and then throttles
during a control outage and recovers; close with seq 0xFFFFFFFF to the
payee's derived close key, no settlement output reused; settlements conserve
the cumulative; the gate closes, and the agent verifies the close; the
refund path on a second channel; on a third channel two settlements by
cooperative re-anchor with the wallet asked once and the deposit conserved,
a leg the payer left claimed by the payee once, the whole channel audited
with no key, and a leaf proven against a re-anchor; the sovereign net
summary agreed by both
stations every period; the sovereign halves funded and closed.
