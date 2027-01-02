# The Pay-Per-Flow protocol

**Pay-Per-Flow** is a way to pay for metered network service on BSV. Both
sides of a link meter the service and sign what they counted, and the lower
count settles. The payer pays ahead with signed cumulative commitments in a
two-party payment channel. Each settlement pays the payee with a spendable
token that commits to the Merkle root of the usage it pays for.

This document describes the protocol as bflow implements it, with the
package that holds each part. [Limits of this implementation](#limits-of-this-implementation)
lists where bflow narrows the protocol, and [seams.md](seams.md) lists what
a commercial deployment adds. bflow sets no prices. Every rate, deposit,
fee, cap and throttle in the code, fixtures and simulation is an example.

## Pay-Per-Flow in brief

| Step | What happens |
| --- | --- |
| Contract | The payer proposes a canonical JSON contract: parties, a pinned rate schedule, the period, the prepay cap, tolerances and enforcement terms. The payee accepts, rejects or counters. |
| Channel | The payer funds a 2-of-2 deposit (a **leg**), only after the payee has counter-signed a time-locked refund of it. |
| Pay ahead | Before any service, the payer signs a first commitment of prepaid credit. Each later commitment is cumulative: the reconciled usage so far, rated, plus limited headroom. |
| Meter | Each period, both sides sign a `METER_SUMMARY` of their own meter, with usage leaves in an RFC 6962 Merkle tree. Both reconcile the two summaries the same way. The lower cumulative settles. |
| Gate | The payee admits traffic while the best commitment covers what its own meter says is owed, plus a lookahead. Otherwise it throttles or drops. A verified commitment restores service at once. |
| Settle | On a trigger, the payee completes a commitment and broadcasts it. Output 0 pays the payee and carries the 104-byte `MCH` payload: contract hash, seq, usage root and summary hash. Unused credit goes back to the payer. |
| Prove | Anyone with the contract can check one usage leaf against the root in a mined settlement, without the rest of the usage. |

## How to see it work

```sh
make test-race                        # every package, race detector on
go run ./cmd/bflow-sim                # the end-to-end run; exits non-zero on any failed invariant
go run ./cmd/bflow-sim -v             # the same with every station event
go run -tags bdk ./cmd/bflow-sim -sig-backend native   # with the native signature backend
```

bflow develops and tests against a **local test chain** on loopback. It
mines on demand and has a faucet for coins. Flags, packages and logs call
it the **lab chain** (`-lab-key`, `-lab-mine`, `internal/labchain`).

The simulation runs in one process. It starts the test chain, a payee
server, a payer station, a verify-only agent and the funded-state feed.
Then it runs a second channel for the refund path, a third for cooperative
re-anchor, claim and audit, and a net-settling sovereign link. It checks 39
invariants ([listed at the end](#the-simulations-invariants)) and prints a
table per period.

The daemons run the same code as separate processes: `bflow-sim chain`
(the test chain and faucet), `bflow-payee`, `bflow-payer` and
`bflow-agent`. `bflow-sim contract` prints an example proposal
([examples.md](examples.md)).

## Package map

| Package | Role | Sections below |
| --- | --- | --- |
| `core/canon` | canonical JSON, strict guarded parser, hashes | [Contract](#contract) |
| `core/keys` | strict key gate, BRC-42/43 key ids, lane and descriptor signatures | [Identity and session](#identity-and-session), [Payment addresses](#payment-addresses) |
| `core/contract` | contract v3, v4 and v5, propose/accept/reject, segments | [Contract](#contract) |
| `internal/leaf`, `internal/summary` | leaves, Merkle trees, proofs, summaries, rating | [Usage summary](#usage-summary-and-merkle-tree), [Metering](#metering) |
| `internal/meter` | meter adapters: usage records and the usage tee, bgateway taps, synthetic flow5 | [Metering](#metering) |
| `internal/reconcile` | two-sided reconciliation on cumulatives | [Metering](#metering) |
| `internal/channel` | 2-of-2 legs, refunds, commitments, re-anchors, credit refunds, close | [Channels](#channels), [Commitments](#commitments), [Close](#close) |
| `internal/settle` | commitment token and `MCH` payload, triggers, SPV, net transactions | [Settlement engine](#settlement-engine) |
| `internal/lane` | framing, signed envelopes, replay window, loopback connections, BRC-103 sessions, descriptors | [Identity and session](#identity-and-session) |
| `internal/enforce` | funded predicate, gate, escalator seam, funded-state feed | [Enforcement](#enforcement) |
| `internal/station` | payer and payee stations, payee server, verify-only agent, sovereign pairing, multi-channel host, claim, audit, state files | [Modes and architecture](#modes-and-architecture), [Persistence](#persistence) |
| `internal/sweep` | collecting commitment tokens | [Transaction structure](#transaction-structure) |
| `internal/labchain`, `internal/realchain` | the local test chain; the fit to a real chain | [Broadcast and proofs](#broadcast-and-proofs) |
| `rxmeter` | a consumer's own receive counter ([rxmeter/README.md](../rxmeter/README.md)) | [Metering](#metering) |
| `cmd/bflow-payer`, `cmd/bflow-payee`, `cmd/bflow-agent`, `cmd/bflow-station` | the daemons | |
| `cmd/bflow-claim`, `cmd/bflow-audit`, `cmd/bflow-sweep`, `cmd/bflow-rxmeter` | operator tools and the receive-counter relay | |
| `cmd/bflow-sim` | the simulation, the test chain server, example contracts | |

`core/canon`, `core/keys`, `core/contract` and `rxmeter` can be imported.
The rest is under `internal/`.

## Overview and the two modes

Two modes share one settlement core:

- **Bound mode.** A consumer pays a network operator for delivery. A
  verify-only agent at the edge gates the flow.
- **Sovereign mode.** Two stations on a link each pay for what they
  receive, and can net the two directions into one payment per period.

![Bound mode: one channel from a customer to the operator. Sovereign mode: two equal stations pay each other for carriage](figures/modes.svg)

The contract's `arrangement.mode`, `leaf_schema` and `subjects` select the
behavior. `internal/station.Station` is one side of one channel in either
mode.

## Design principles

| Principle | How bflow holds it |
| --- | --- |
| 1. Payment leads service | Commitment seq 1 goes out before any service, over the empty summary. It is pure prepaid credit: all of `prepay_cap_sat` by default. Later commitments are the rated, reconciled floor plus headroom within `prepay_cap_sat`. The gate compares the best commitment with the payee's own meter plus a lookahead. |
| 2. Two-sided metering proves delivery | Each side meters on its own adapter and signs a `METER_SUMMARY`. Both reconcile the same way (`internal/reconcile`). The lower cumulative settles. A difference beyond tolerance is flagged. A lasting difference raises a dispute, with both signed summaries and Merkle proofs. |
| 3. Settlement does not know units | `COMMITMENT` carries cumulative satoshis and a summary hash only. Units live in leaves and dims, rates in the pinned schedule. |
| 4. One admission authority | In bound mode the gate is exported state (the feed). The broker suspend path is the `enforce.Escalator` seam. The listener's admission input is a network question ([seams.md](seams.md)). |
| 5. Edges hold no value | `bflow-agent` verifies with public keys only: the payer's identity from the contract, the pinned payee identity, and leg and settlement keys from payee-signed descriptors. A test checks that no agent field can hold a key and its channel core cannot counter-sign. |
| 6. Adopt, don't reinvent | go-sdk v1.7.11: transactions, scripts, BRC-42, BEEF, SPV (`spv.Verify`), and the native libsecp256k1 backend (`transaction/bdk`). bcommon v0.71.1: RFC 6962 roots (`commit`), the anyone-counterparty derivation (`pushdrop`), and a real chain's header source, ARC-interface broadcaster, chain view and wallet ([seams.md](seams.md#bcommon)). go-wallet-toolbox is a seam, not used. Outside keys pass a strict gate first (bcommon `guard.ParsePubKey`), since go-sdk up to v1.7.6 accepted a compressed key with x >= p. |

## Terminology

| Term | Meaning |
| --- | --- |
| channel | one payer paying one payee under one contract; each direction of a two-way link is a **half-channel** |
| leg | one funded 2-of-2 output of a channel; a settlement spends its leg, so a channel moves through legs |
| commitment | the payer's signature on a transaction that pays the payee a cumulative amount from the leg |
| period | the contract's `interval_sec`; each side signs one meter summary per period |
| settled floor | the latest reconciled summary, rated: what was used, by the lower count |
| headroom, prepaid credit | what a commitment holds above the settled floor |
| roll | settling leg k and moving to a newly funded leg k+1 |
| re-anchor | settling leg k in a transaction that also creates leg k+1, with no new coin |
| credit refund | a payee transaction that returns unused credit from settlement tokens |
| station | one side of one channel |
| tee | the payee key holder's read-only stream of signed records, which a verify-only agent follows |
| gate | the payee's (or agent's) decision to admit, throttle or drop the payer's traffic |
| header tip | the newest block height in a station's own header source |

## Modes and architecture

### Bound mode

Bound mode has three roles: a verify-only agent at the edge, a channel
service, and a treasury that holds the payee's keys.

- `bflow-payee` (station `Server`) is the operator side. It ends the
  payment lane, accepts contracts, counter-signs refunds, checks funding,
  verifies commitments, reconciles, gates and settles. It holds the payee
  key, so it is both the channel service and the key holder.
- `bflow-agent` is the verify-only edge agent: its own meter, its own
  reconciliation of the two signed summary streams, its own gate and feed,
  and no private key.

In a full deployment the agent ends the lane itself and a signing service
signs the payee's messages. That service is not built. So the lane ends at
the key holder, and the agent follows it through the tee (`GET /v1/tee`).
The payer or the pinned payee signs every tee record, so the tee needs no
trust. An unreadable tee is a stale control input to the agent's gate
([Enforcement](#enforcement)).

### Sovereign mode

Two stations run the same software, and both meter both directions
(`station.Sovereign`). Each station pays for the half-channel carrying what
it receives and is paid on the other. Each station's own wallet funds its
deposits.

| Discipline | Contract | How it settles |
| --- | --- | --- |
| `prepay` | v3, v4 or v5 | Each half-channel funds and settles its own legs, as in bound mode. |
| `net-settle` | v4 or v5, sovereign only | The net payer pays one transaction per period ([Net settlement](#net-settlement-sovereign)). The contract check and the verify-only agent refuse it in a bound contract. |

**Net-settle half-channels hold no deposit** and carry no commitments. A
payee keeps every commitment it accepted, spendable while the funding
output is unspent. Gross commitments beside net payments would let a payee
take from the deposit what the net transactions already paid.

So net-settle suits two-way traffic between parties that extend each other
limited trust: fewer transactions, limited exposure both ways. As a payee,
a station is exposed to:

- the peer's unpaid use, until its header tip is
  `settle_blocks * (1 + stale_windows)` blocks past the period
  (throttled from `settle_blocks`). This covers unrecorded periods too
  ([the net payee](#the-net-payee));
- under-reporting within `reconciliation_tolerance_bp`, lost for good,
  since the lower meter settles;
- under-reporting beyond the tolerance, for the same distance from where
  it was first seen;
- a carried change below `minimum_settlement_sat` (at most the minimum less
  one satoshi), written off by both sides if still carried at the final
  period.

A header source that is behind shortens these distances, so the period
must be long compared with the block time. A period is paid only when the
payee holds the net transaction with a Merkle proof that checks against its
own headers, and final once buried 6 blocks. A link that wants a deposit
both ways uses `prepay`.

**Prepay both ways** (`Neighbor.Prepay`) is two prepay channels, one each
way, with the payer and payee rules of bound mode. The halves share nothing
but the two stations. What a link adds (`internal/station/prepaid.go`):

- *Legs ahead of need.* With D the smaller of `2 * confirmation_depth + 6`
  blocks and a third of the leg's refund blocks, the payer opens the next leg
  D blocks before the active one's refund lock time stops it. It also opens
  it when what is left of the deposit is less than D blocks of spending at
  the recent rate (at most half the deposit). A half that carries nothing
  rolls by the first rule.
- *A close on file.* Each half records the close and the period it covers
  before anything is signed, and steps carry it to its end. A payee half
  sends CLOSE until the payer's own close comes, waiting longer each time.
  While a close is on file and its period is over, a leg opens only to pay
  what is owed above the last one.
- *Ending alone.* A half with a close on file, no open leg, and a peer that
  is gone or sends nothing that ends the channel, ends on its own side.
  With nothing unpaid it does so once the last leg's settlement or refund is
  at depth. With service unpaid it waits 36 blocks, in which a next leg can
  still pay the rest: also after a refund, once the payee has said that the
  refunded leg ended with nothing on it. A payer whose own wallet refuses
  that leg does not end: it tries again at each step.
- *Over.* A closed half still has work: a payee's settlement must be mined
  before the payer's refund can be, and a payer's refund must be sent. The
  link is over once each is at depth and no credit return is unsent.

Both stations set the discipline. A contract of the other one is rejected
with `discipline_not_for_relation`.

The sovereign meter is synthetic flow5-v1 (`meter.Flow5Synth`) or a
bgateway site gateway's link meter (`-meter flow5-tap:<url>`).

Both halves must share `interval_sec`, `effective_from`, `expires_at`,
`lookahead_periods`, `stale_windows`, `settle_blocks`,
`confirmation_depth`, `minimum_settlement_sat` and the discipline.
`Sovereign.Check` refuses a pair that does not. A sovereign station refuses
`-session plain`, because the BRC-103 session binds each lane to the peer's
identity.

## Identity and session

The sender's identity key signs every message, whatever the transport, so
a signed message is evidence on its own. On top of that, the lane
(`internal/lane`) runs a BRC-103 mutual-authentication session by default.

### The lane

| Part | Rule |
| --- | --- |
| Frames | 4-byte big-endian length, checked before allocation (default limit 1 MiB). |
| Envelope | Canonical JSON `{body, channel_id, lane_seq, nonce, sender, sig, ts, type, v}`. Signed by the sender's identity under `[2, "metered channel"]`, key id `"<channel_id> lane"`, counterparty anyone, over SHA-256(`"channel-lane-v1"` \|\| canonical envelope without sig). The identity key alone verifies it, so signed summaries and contracts are dispute evidence. |
| Session | `brc103` (default) or the bare lane, `plain`. Both ends choose the same mode ([configuration.md](configuration.md), `-session`). |
| Sequence | `lane_seq` runs from 1 to 2^53-1, so every JSON implementation signs the same bytes. It rises strictly per (channel, sender), by at most 2^20 per envelope. It moves only after the envelope signature verifies (for a `COMMITMENT`, after `payer_sig` verifies on that message). It also refuses an envelope replayed on a later session. |
| Freshness and nonces | `ts` must fall in a window (default 5 minutes; under a version 5 contract its `freshness_sec`, from `CHANNEL_OPEN` on). On BRC-103 the session's message nonces stop replays. On `plain`, a window of 1,024 envelope nonces per (channel, sender) does. The window is saved with the station. |
| Connections | Loopback only. Each has a frame limit, a 10-minute idle deadline, a 256-frame outbox with its own writer, and a budget of 16 bad messages before it closes. At most 64 per listener. |
| Active connection | A station sends on a connection only after a message on it authenticated (a peer envelope signature or a fresh `payer_sig`). A refusal counts against the connection it came on. |

**Commitment resends.** A `COMMITMENT` defers its envelope signature, never
its sender: an envelope that does not name the payer is refused first. The
payee answers an exact resend of an accepted commitment, for when its
`COMMITMENT_RESULT` was lost. Anyone can re-wrap an accepted commitment
from the tee, so a resend must carry a verifying envelope signature before
it moves the window, takes the connection or gets an answer. The station
tells the cases apart by whether the core ran ECDSA on that call.

**Admission on the payee server.** A proposal is refused when it names a
subject another payer's open channel holds (`subject_held`), when a
gateway-v1 subject is not the payer's own key (`subject_not_payer`), when
an operator's owners record does not list the subject for its payer
(`subject_not_owned`, [configuration.md](configuration.md#subject-owners)),
when the payee's meter does not read the contract's leaf schema
(`contract_not_metered`), or past
the server's limits on stations and unfunded contracts per server, payer
and connection (`station.Limits`). A contract whose first leg is not funded
within `UnfundedTTL` expires with its state file. The pre-contract replay
window drops its oldest entry when full.

### The BRC-103 session

Each frame is one BRC-103 `AuthMessage` in go-sdk's JSON form. Each
envelope is the payload of a `general` message, unchanged and still signed.
go-sdk's `auth.Peer` runs the handshake, signs and verifies every message,
and accepts each nonce once per session. bflow adds:

- The dialer (the payer) names the contract's payee key. A handshake
  answered by another key fails before anything is sent.
- A BRC-103 initial request is unsigned. The listener (the payee) treats
  the dialer's key as a claim, reports no peer key and sends nothing, until
  the dialer's first general message verifies under it.
- Every identity key on the wire passes the strict key gate before go-sdk
  parses it.
- The lane refuses an envelope whose `sender` is not the session's peer.
  As a backstop, the station refuses a session whose peer is not the
  contract's counterparty.
- Certificates are carried, not required. bflow asks none of a peer. A peer
  that asks once the session is up gets the configured set (empty by
  default). A certificate request to the dialer before the handshake
  completes fails the handshake.
- Before authentication, frames are limited to 4 KiB plus the configured
  certificates, so a large frame is refused unread. After, the limit is
  four times the envelope limit plus 4 KiB (go-sdk writes a payload as a
  JSON array of numbers), or the certificate response size if larger.

bflow does not use BRC-104 (BRC-103 over HTTP): the lane is one
long-lived connection, not requests. `plain` remains for bound mode, where
the consumer's tunnel is the session, and for tests that put forged
envelopes in front of the station's checks. The envelope keeps `nonce` in
both modes, so its format does not depend on the session. Lane framing,
`ts` and message names are not frozen. The signature triple is.

### Message set

All bodies are canonical JSON inside the signed envelope.

| Group | Messages |
| --- | --- |
| Contract | `CONTRACT_PROPOSE`, `CONTRACT_ACCEPT`, `CONTRACT_REJECT` |
| Legs | `CHANNEL_OPEN`, `CHANNEL_OPEN_ACK`, `CHANNEL_FUNDED` |
| Metering and payment | `METER_SUMMARY`, `COMMITMENT`, `COMMITMENT_RESULT` |
| Settlement | `SETTLE_INTENT`, `LEG_SETTLED`, `CREDIT_RETURNED`, `CLOSE` |
| Cooperative re-anchor | `REANCHOR_PROPOSE`, `REANCHOR_SIGNED`, `REANCHOR_REFUSED`, `REANCHOR_COMPLETE` (fields under [Cooperative re-anchor](#cooperative-re-anchor)) |
| Net settlement | `NET_SETTLEMENT` (Atomic BEEF of at most 64 KiB), `NET_ACK` (with `credit_sat` for a credited late try), `NET_REFUSED` (a reason of at most 256 bytes), `NET_CREDIT_OWED` and `NET_CREDIT_RETURNED` (version 5, credit open after the final period) (under [Net settlement](#net-settlement-sovereign)) |

The tee also serves two payee-signed documents that are not lane messages:
`LEG_DESCRIPTOR` and `KEY_WINDOW` ([Payment addresses](#payment-addresses)).

- `LEG_SETTLED` carries the txid, not BEEF. The payer fetches the Atomic
  BEEF from its own chain source and verifies it by SPV. When the payee
  returned unused credit, it also names the credit refund (`refund_txid`,
  `refund_sat`), and `late_sat`, what it deducted for late returns (for
  information). It is sent again naming the refund when one the payee had
  given up is mined after all. See [Prepaid credit](#prepaid-credit).
- `CREDIT_RETURNED` (`leg`, `n`, `refund_txid`, `refund_sat`) names the
  n-th later return of credit owed on a settled leg. The payee sends it once
  the return is mined to `confirmation_depth`, and again on every
  reconnect. It carries no BEEF. `late: true` means the return was mined
  after the payee counter-signed the next leg on the old base, which only
  versions before this rule did.
- On a net-settle half-channel, a `CLOSE` with `final_period` is a close
  notice.

## Contract

The contract is one canonical JSON document (`core/contract`). Its SHA-256
is the contract hash every settlement carries. Top-level members:
`arrangement` (mode, discipline, leaf schema, metered and billed
directions, subjects), `channel_id`, `effective_from`, `expires_at`,
`parties` (identity keys and roles), `pricing` (the pinned
`rate_schedule_ref`, rounding, `minimum_settlement_sat`), `segments`
(forward-only price changes), `settlement` (period, jitter, lookahead,
tolerance, thresholds, `prepay_cap_sat`, `confirmation_depth`),
`enforcement` (lapse and delinquency actions, `dispute_window_sec`),
`terms` (version 5) and `version`. Example:
[testdata/contract/contract-v3.json](../testdata/contract/contract-v3.json).

| Version | Adds |
| --- | --- |
| 3 | the base document bflow accepts |
| 4 | `enforcement.stale_windows` (required, 1 to 4), `enforcement.settle_blocks` (optional, 1 to 144, default 6), and `arrangement.discipline: net-settle` (sovereign only) |
| 5 | version 4, plus `terms` (0 to 16 agreement documents by SHA-256) and seven party limits, all required ([configuration.md](configuration.md#version-5-agreement-documents-and-party-limits)) |

Unknown keys are refused, so a document with a key of a later version is
refused. bflow reads the BRC-287 contract vectors for versions 4 and 5
(`testdata/vectors`): every accepted contract hashes as given, and every
refused one is refused.

**Agreement documents (version 5).** `terms` lists `{kind, ref}` entries,
sorted by `kind` then `ref`, where `ref` is the SHA-256 of the document's
bytes. A party must hold every document the contract names before it sends
`CONTRACT_PROPOSE` or `CONTRACT_ACCEPT`: proposing or accepting is assent
to each one. The payer refuses to start without them; the payee rejects
the proposal (`terms_not_held`). No step of the channel reads a document,
and where a document and a key differ, the key decides.

**Party limits (version 5).** The contract fixes, for both parties:

| Key | Governs |
| --- | --- |
| `settlement.safety_blocks` | the refund-safety trigger and the payee's `leg_refund_window` check |
| `settlement.min_refund_blocks` | the least a refund lock time may lie above the payee's tip when it counter-signs |
| `settlement.reanchor_cap_bp` | the most a re-anchor carries on, of the leg's deposit ([Cooperative re-anchor](#cooperative-re-anchor)) |
| `enforcement.refusal_budget` | the ban budget per period ([Commitments](#commitments)) |
| `enforcement.freshness_sec` | the envelope freshness window, from `CHANNEL_OPEN` on |
| `enforcement.dispute_after_flags` | flagged periods in a row that raise a dispute |
| `enforcement.header_stale_sec` | the header rule of [Enforcement](#enforcement) |

Under versions 3 and 4 each is the station's own setting. Under version 5:

- A payee refuses a contract whose limits are looser than its own
  settings, with `party_limits_not_acceptable`. Looser is a lower
  `safety_blocks` or `min_refund_blocks`, or a higher `refusal_budget`,
  `freshness_sec`, `header_stale_sec`, `dispute_after_flags` or
  `reanchor_cap_bp`. A limit the station does not set is held to the value
  BRC-287 recommends for versions 3 and 4.
- Stricter limits are accepted, and the contract's govern: a station's own
  setting that differs is ignored and logged.
- A payer takes no counter that loosens a limit past both its own setting
  and its own proposal.
- These checks, and the agreement documents, are checked when a contract is
  proposed, accepted or taken as a counter. A restart only warns: a live
  channel resumes on the contract on file.

The contract messages travel before any contract is agreed, so their
envelopes are checked under the receiver's own freshness window. The two
halves of a sovereign link carry the same version, and under version 5 the
same limits. bflow checks this for `net-settle` links, where a host's payee
compares a proposal with the payer half it attached for that neighbor. A
`prepay` sovereign link has no payer half on the host to compare: each half
is a separate prepaid channel.

1. The payer sends a signed `CONTRACT_PROPOSE {contract}`.
2. The payee checks that it names this payee, that the channel id is new
   with this payer (`channel.Registry`), that it holds the pinned rate
   schedule and every agreement document, that the party limits are no
   looser than its own (version 5), and its own policy.
3. It answers `CONTRACT_ACCEPT {contract_hash}` or
   `CONTRACT_REJECT {contract_hash, reason, counter?}`.
4. The payer takes a counter only if it keeps the channel, parties,
   arrangement and version, the payer holds every schedule and agreement
   document it names, and it loosens no party limit past both the payer's
   own setting and its proposal. Pricing, segments, enforcement,
   settlement, the dates, the party limits and the agreement documents
   must equal the proposal's. The one exception: the rate schedule may
   change to one the operator lists (`-accept-counter-schedule`).
   The payer then proposes the counter.

**No `operator_output`.** The close pays the payee's derived
`"<channel_id> close"` key, so the contract names no payee output. A
contract file, `CONTRACT_PROPOSE` or counter that carries
`parties.payee.operator_output` or `parties.payer.operator_output` is
refused with a message naming the key.

## Channels

![A Pay-Per-Flow channel from contract to close](figures/lifecycle.svg)

### Funding and refund

1. The payer builds the funding transaction and the refund.
2. `CHANNEL_OPEN` carries the unsigned refund and the payer's signature.
3. The payee checks the refund's shape, lock time, sequence, destination
   and fee, and answers `CHANNEL_OPEN_ACK` with its signature.
4. Only then does the payer release and broadcast the funding.
5. `CHANNEL_FUNDED` carries Atomic BEEF. The payee verifies it by SPV to
   `confirmation_depth` before it counts any commitment.

**A stale open is replaced.** If the refund lock time comes within the
payee's minimum refund window of the tip before the payer holds the
payee's signature, the open can never be funded, and no other leg opens
beside it. The payer replaces it with the same leg number and wallet inputs
(so at most one funding can be mined), a funding `nLockTime` of the current
tip (so the output differs), and a fresh refund lock time. Nothing of the
old leg is on chain. A payee that counter-signed the old open takes the
replacement only once it would refuse the old open itself, and never while
the leg's funding evidence waits for depth. It never counter-signs two
refunds of one output.

Miner fees come out of the deposit (`settle_fee_sat`). On the test chain
the wallet mints one faucet coin per leg.

### Legs

A Spillman commitment spends the funding output, so a settlement ends its
leg. A **roll**:

1. The payee's trigger sends `SETTLE_INTENT`.
2. The payer opens leg k+1.
3. Once k+1 is funded to depth, the payee freezes leg k at its best
   commitment, broadcasts it and sends `LEG_SETTLED`.

The credit above the settled floor carries on as leg k+1's base, and the
close returns what is left ([Prepaid credit](#prepaid-credit)). Service
does not pause: leg k keeps counting until k+1 is confirmed. The payer also
opens k+1 early when leg k nears its deposit. Each roll waits for a funding
transaction to confirm, so rolls suit a chain that confirms on demand. A
payer started with `-reanchor` re-anchors instead (below), and rolls only
when the payee does not take a re-anchor or it is not worth its fee.

**The payer's early move.** Once the payee settles leg k it counts nothing
more on it (`leg_frozen`). Waiting for the settlement to be mined would
leave the sender without credit for a block or more. So the payer moves to
leg k+1 on `LEG_SETTLED`, before the settlement is on chain, when:

- leg k+1 is funded to `confirmation_depth` and the payer holds its refund;
- `LEG_SETTLED` names the last commitment the payer signed on leg k.

Leg k+1 then starts from that commitment's cumulative, as on the payee.
This is safe even if the payee lies. The last commitment pays the most of
any on leg k, so whichever one is mined, leg k+1 never pays it again. If
none is mined, the refund returns the whole deposit. The payer books leg k
as settled only when SPV verifies the settlement to depth. If an older
commitment is mined, the payer books it once the payee names it and it is
proven; leg k+1 keeps its base. The payer does not move early while an
earlier leg it signed on is settled only on the payee's word
(`LEG_SETTLED` seq 0).

The payer keeps at most eight pending `LEG_SETTLED` messages, one per leg,
and verifies them oldest first.

**The roll hold.** After leg k+1 is funded, the payer signs nothing on leg
k for `Policy.RollHold` (5 seconds by default, no flag). The payee settles
leg k as soon as it verifies that funding, so `LEG_SETTLED` should follow
at once. Without it, the payer signs on leg k again. The payee refuses that
commitment, and its `LEG_SETTLED` then names an older one. The payer does
not move early and waits for the chain. That costs the sender credit for a
while, and the payer nothing.

### Cooperative re-anchor

A re-anchor settles leg k and creates leg k+1 in the same transaction. Its
output 1 is not change to the payer but a new 2-of-2 under leg k+1's keys,
holding what is left of the deposit:

```text
input 0 : leg k funding outpoint
out 0   : reanchor_cum - settled_base -> the commitment token: the payee key
          "<channel_id> <seq>" and the MCH payload of the settled commitment
out 1   : deposit - out0 - settle_fee -> bare 2-of-2 of leg k+1's funding keys
```

`reanchor_cum` is the settled floor of the commitment's summary: at least
the base plus the 21 sat close token, at most the commitment's cumulative.
A re-anchor pays what was used. Unused credit stays in output 1, which is
leg k+1 with base `reanchor_cum` and outpoint `(settlement txid, 1)`. No
wallet is asked and nothing waits for a block. Commitments continue on leg
k+1 at once. `seq` and `cumulative_sat` count across the whole channel.

| Step | Message | Sender | After it |
| --- | --- | --- | --- |
| 0 | `SETTLE_INTENT {leg}` | payee | The payee asks to settle leg k. It re-anchors only a leg it asked to settle. |
| 1 | `REANCHOR_PROPOSE {leg, seq}` | payer | Names its latest commitment on leg k; signs nothing more there. |
| 2 | `REANCHOR_SIGNED {leg, seq, payee_sig}` | payee | Checks `seq` is its best, rebuilds the re-anchor at that summary's floor, signs its half, and stops counting leg k. It can still complete its best commitment alone. |
| 3 | `CHANNEL_OPEN {leg k+1, reanchor_of k, funding_txid, funding_vout 1, refund...}` | payer | Verifies `payee_sig`, adds its own and keeps the settlement private. Its txid fixes output 1, so the payer asks for that output's refund. |
| 4 | `CHANNEL_OPEN_ACK {leg k+1, payee_refund_sig}` | payee | Checks the refund spends output 1 of its re-anchor, for that amount, within any leg's limits, and counter-signs. (It cannot check the txid yet.) |
| 5 | broadcast | payer | Records the release on file, then broadcasts. |
| 6 | `REANCHOR_COMPLETE {leg, payer_sig}` | payer | Sent once the chain took the broadcast. The payee verifies it and the txid, activates leg k+1, broadcasts too and sends `LEG_SETTLED`. |

The payer shows its signature only once it holds the refund and the chain
has its copy. The settlement counts at `confirmation_depth` on both sides,
and the next re-anchor waits for that.

| Message | Field | Meaning |
| --- | --- | --- |
| `REANCHOR_PROPOSE` | `leg` | The leg to settle. Must be the leg the payee asked for. |
| | `seq` | The payer's latest commitment on that leg. Never 0 and never the close. |
| `REANCHOR_SIGNED` | `leg`, `seq` | As proposed. |
| | `payee_sig` | The payee's signature on input 0, by its funding key of the leg: bare strict DER with low S, in hex, without the sighash byte (as `payer_sig` in a `COMMITMENT`). |
| `REANCHOR_REFUSED` | `leg`, `seq` | As proposed. |
| | `reason` | `reanchor_above_cap`: the re-anchor would carry more than the contract's `reanchor_cap_bp` of the leg's deposit. |
| `REANCHOR_COMPLETE` | `leg` | The leg settled. |
| | `payer_sig` | The payer's signature on the same input, same encoding. |
| `CHANNEL_OPEN` | `reanchor_of` | Always written. 0: a funded leg. k: the leg is output 1 of leg k's re-anchor; then `leg` must be k+1 and `funding_vout` 1, or decoding refuses it. |

`reanchor_of` changes the canonical body of `CHANNEL_OPEN`. Builds with and
without it refuse each other's bodies, so they cannot open legs together.

A re-anchor leg has no `CHANNEL_FUNDED`, and the payee refuses funding
evidence for one: there is no funding transaction to prove. The payee
signed the transaction that makes the output. The verify-only agent learns
the outpoint from the leg descriptor.

**Refusals.**

| Before | The payee refuses |
| --- | --- |
| signing | a leg it did not ask to settle; a `seq` that is not its best; a leg with no commitment; a leg with fewer blocks to its refund lock time than a new leg needs (`MinRefundBlocks`); a successor leg already open; a re-anchor already under way; a leg whose own re-anchor is not yet at depth; nothing left for output 1 |
| counter-signing | a refund that does not spend output 1 of the re-anchor it signed, for exactly its amount, with a lock time within any leg's limits; a refund of an output it counter-signed a refund of before |
| broadcasting | a payer signature that does not verify; a txid other than the one the refund was signed for |

**The cap.** Under a version 5 contract a payer must not propose a
re-anchor whose output 1 is above `reanchor_cap_bp` of the leg's deposit,
and the payee answers one with `REANCHOR_REFUSED {leg, seq, reason:
reanchor_above_cap}` and does not sign it. A payer that is refused, or has
no answer within one credit window, gives the re-anchor up: the payee
settles the leg and the payer funds the next with new coin. Under versions
3 and 4 the cap is the payer's own and the payee signs any re-anchor.

**Abandoned re-anchors.** Apart from `REANCHOR_REFUSED` for the cap,
silence is the refusal. Nobody is stuck and no coin is lost.

- **The payee** waits `ReanchorWait` (30 seconds by default), or until the
  leg's refund window, then asks its chain view what spent leg k. If it is
  the re-anchor with valid signatures, it carries on as if step 6 came.
  Otherwise it settles its best commitment the ordinary way (the best,
  since the payer may broadcast it) with a credit refund. It drops the
  re-anchor only once the chain takes that; if the chain refuses, it looks
  again next step. The chain, not the clock, decides.
- **The payer** waits the same time (under version 5, at most one credit
  window), or until `REANCHOR_REFUSED`, drops the re-anchor and signs nothing
  more on leg k. On `LEG_SETTLED` it verifies and funds leg k+1 with new
  coin. It does not retry the re-anchor on that leg.
- **After step 5** the payer cannot give up. It holds the leg as
  `reanchored`, rebroadcasting, until the chain shows whether the re-anchor
  or the payee's commitment spent leg k (then it funds a new leg). If
  neither is mined, leg k's refund returns the deposit.
- **The payee rebroadcasts** its settlement until it reaches
  `confirmation_depth`. If it is not there when leg k's refund window
  opens, the payee counts nothing on leg k+1 (`leg_refund_window`) until it
  is, since the payer's refund could be mined in its place.
- The payee records every outpoint it signed a refund for, dropped legs
  included. The next leg keeps its number and keys, on new coin.
- From step 1, nothing leaves before its state is on file. A restart
  resends or gives up by the same rules, with the same txids.

**A payer that broadcasts before step 4** holds no refund of output 1, at
its own risk. The payee, once its wait ends or its own settlement is
refused, takes such a spender as the settlement (`reanchor_by_payer`) if it
pays what its commitment pays and both signatures verify. It opens no leg
on an output whose refund it never signed.

**When the payer re-anchors.** Only when the remainder covers another
settlement fee plus the roll margin (`Policy.RollMarginSat`, default twice
`prepay_cap_sat`), and is not above the re-anchor cap: the contract's
`reanchor_cap_bp` of the leg's deposit under version 5, else the payer's own
(default 10% of the deposit, `bflow-payer -reanchor-cap <percent>`). Otherwise it funds a new
leg. A settle request that arrives while the previous re-anchor is short of
depth waits until that one is verified.

#### What a re-anchor puts at risk

A re-anchor is less safe for the payer than a funded leg, so it is off
unless the payer asks for it (`-reanchor`).

The payer's refund for leg k+1 names one outpoint: output 1 of the
settlement with the signatures the payer saw. An ECDSA signer can sign
again and get a different signature, and so a different txid. A payee
holding step 6 can broadcast a second copy with the same outputs and
another txid. If that copy is mined:

- the payee is paid what it was owed, as before;
- the remainder sits in output 1's 2-of-2, which the payer's refund does
  not spend. The payee cannot take it, but the payer cannot get it back
  without the payee. It is held hostage.

What bflow does:

- The payer broadcasts first and releases its signature only after the
  chain took its copy. The second copy is then a double spend. This narrows
  the hole but does not close it: a miner can still pick the second copy,
  and a reorg can swap them.
- The amount at risk is capped (10% of the deposit by default; under
  version 5, the contract's `reanchor_cap_bp`).
- The payer journals the payee's signed `REANCHOR_SIGNED`. With a mined
  settlement under another txid, it proves the payee signed twice.
- A payer told of a leg k settlement that is neither its re-anchor nor a
  commitment it signed refuses it (`settlement_refused`,
  `reanchor_refused`) and signs nothing more on leg k+1.

What stays open: the payee can hold the remainder, up to the cap, until the
two agree. A fix needs a signature scheme that fixes the txid, or a refund
both can sign again. Neither is built. A third party that changes a
signature's encoding before mining would have the same effect. Signatures
are strict DER with low S, and the chain's encoding rules stand against it.

### Cardinality

One channel per (payer, payee). The payee server keys stations by channel
id and refuses a reused channel id per payer.

## Commitments

The payer signs `COMMITMENT {channel_id, leg, seq, cumulative_sat,
usage_summary_hash, payer_sig}`. Both sides rebuild the transaction
deterministically. The payee runs cheap checks first and ECDSA last
(`channel.Payee.Accept`) and keeps the best. The hashed summary is one of
the payee's latest reconciled summaries re-issued under the commitment's
seq, or the empty opening summary.

**Floor and headroom.** Both sides check
`rate(summary) <= cumulative_sat <= rate(summary) + prepay_cap_sat`
(`TestFloorAndCap`). The payer's headroom (`Policy.HeadroomPeriods`, the
`HeadroomPolicy` seam) defaults to lookahead_periods + 2 periods of recent
spend, plus the tolerance on the floor, within the cap. Before the first
reconciled period, the spend estimate (`InitialSpendSat`) is the cap
divided by `HeadroomPeriods`, so the opening commitment carries all of
`prepay_cap_sat`.

**Late returns** (below) add their total (`late_sat`) to the floor. The
payer targets floor + late total + headroom. Both sides admit up to floor +
late total + `prepay_cap_sat`, each with its own total (the payee's is
never below the payer's). The payee's and agent's gates count it as owed.

### Prepaid credit

A settlement pays the settled floor. Unused credit goes back to the payer.
Headroom is credit, never payment.

| Settlement | Pays | Credit above the floor |
| --- | --- | --- |
| Cooperative close | the final settled floor, or the base plus the 21 sat close token when nothing is owed ([Close](#close)) | credit earlier rolls carried, returned from their tokens, newest first |
| Payee alone (refund safety, `bflow-claim`) | the smallest commitment covering the floor; nothing on a leg with no commitment (`LEG_SETTLED` seq 0) | all of it, including rolled credit, from this token and, if short, the roll's |
| Re-anchor given up | the best commitment (the payer may broadcast it) | as above |
| Cooperative re-anchor | its summary's settled floor | stays in output 1 |
| Roll | the best commitment | becomes leg k+1's base; the close returns it |

**Credit refunds.** A credit refund spends only the channel's settlement
tokens (output 0 of this and earlier credit-carrying settlements). Output 0
pays the payer's `"<channel_id> credit-refund <leg>"` key, which nothing
else pays (it is not the deposit refund key `"<channel_id> refund <leg>"`).
Output 1 pays the payee's change to `"<channel_id> credit <leg>"`. The
payee pays the fee (`CreditFeePerKB`, 100 sat/kB by default, at most 1000).
A credit that would leave under 20 sat after the fee is not sent; it is
owed and logged `credit_unsent`.

The payee builds the refund before it settles, fixing its net (the next
leg's base) with the amount `LEG_SETTLED` names. A token spent elsewhere is
skipped. An unreadable token makes the settlement wait while the refund
window leaves a block to spare. At the last block the payee settles with
what it can read and records the rest as owed (`owed_sat`). It broadcasts
the refund right after the settlement and sends `LEG_SETTLED` once the
chain has both. At the close, the refund waits at most 60 steps for every
token to be readable.

**A credit is paid once.** A broadcaster can answer an error for a
transaction it took. So no answer, no text and no count of failed reads
lets the payee pay the same credit from other coins. This holds for credit
refunds and owed returns. The payee keeps the transaction on file and sends
it again at every step. It builds another one for the same credit only when:

- the chain view shows an input of the earlier one spent by a different
  transaction, mined to `confirmation_depth` (the earlier one is dead); or
- the new one spends an input of the earlier one, so the chain takes only
  one of the two.

When the view shows an input spent by the transaction itself, the network
has it, whatever the broadcaster said. With no spend view, none is ever
found dead.

- **Dead refund.** The payee rebuilds it without the tokens found spent, at
  most 4 times, keeping the skip set on file. After that, or with no token
  left, the credit is owed.
- **Refund never taken.** After 144 blocks the payee gives it up
  (`open_refund`): it sends `LEG_SETTLED` without the refund and the whole
  credit is owed, so a close ends. The owed return then spends a token of
  the refund it replaces. If the refund is mined to depth after all, it
  pays the credit and nothing more is owed: the payee lowers the leg's net
  and sends `LEG_SETTLED` again, naming the refund. The payer checks it as
  ever and lowers the net too. While the refund may be mined and is not
  announced, the payee signs no next leg. A refund is not given up while a
  next leg signed on its net can still be funded.
- **Paid for first.** A refund or an owed return is sent only once every
  settlement up to its leg is at `confirmation_depth`, unless it spends that
  settlement's output and so can only be mined with it.
- **Refund dropped.** A refund `LEG_SETTLED` named is sent again at every
  step until it is mined to depth.

Either way the payee adjusts the leg's net (journaled) before
`LEG_SETTLED`.

**Owed credit is returned later.** No credit is kept for good. Credit not
returned with its settlement is recorded as owed (`owed_sat`). If a later
leg carries the net as its base, that leg's settlement or the close settles
it: returned, used up, or for a re-anchor carried in output 1. A roll
carries it on. Otherwise the payee sends owed returns every step, even on a
closed channel:

| Topic | Rule |
| --- | --- |
| Key | Return n of a leg (from 1) pays output 0 to the payer's `"<channel_id> credit-owed <leg> <n>"` key. Only owed returns pay it, so the payer owns any coin there. |
| Inputs | Settlement and close tokens first, then the payee's credit change, then its wallet (`bflow-payee -wallet`; the faucet on the test chain). The payee pays the fee; change goes to `"<channel_id> credit-owed-change <leg> <n>"`. |
| Partial | With too little, the payee returns part, never leaving under 20 sat owed. The next n sends the rest. While the chain view or the wallet has been asked and has not answered, nothing is asked or built. |
| Sending | Filed first, then broadcast each step until at `confirmation_depth` (re-sent if evicted). |
| Fee bump | Unmined after 6 blocks: once, a child spends the change to `"<channel_id> credit-owed-bump <leg> <n>"`, raising the pair to 1000 sat/kB with at most the change above 20 sat. |
| Announcing | Mined to depth: the payee lowers the leg's net (journaled) and the owed amount, and sends `CREDIT_RETURNED` on each connection. |
| Next leg | Until the return is announced, or dead, the payee holds back the next leg's `CHANNEL_OPEN` (`open_deferred`) and keeps funding evidence of one signed before. There is no time limit: on the old base, the next leg or the close would pay back credit the return may still pay. The payer replaces an open that goes stale meanwhile. |
| Lapsed | Unmined 144 blocks after it was sent, or after it was built when the chain never took it: the operator may write the credit off. The return is still sent, and the next leg is still held. One that is mined, or whose state cannot be read, does not lapse. |
| Gate | Credit on its way back is not counted as paid. The verify-only agent, with no leg active, counts no more than the floor the last leg settled at. |
| Late | Mined after the payee signed the next leg on the old base (`late: true`). Only a state file of an earlier version holds such a leg. No net moves. Both add it to the late total (`late_sat`): later settlements except rolls pay floor plus that total, and the payee signs no re-anchor while it is not 0. A payer that closes below the floor plus the late total, before it has verified the return, is refused (`close_not_final`) and closes again once it has. A covered write-off is reversed. |
| Refused | Kept on file and sent again. Only a dead one (see above) is dropped and rebuilt, without the inputs found spent; a wallet coin among them is given up. In a state file of an earlier version, one the chain never took is not sent again once a later leg carries the credit. |
| Limits | One build per step; at most 4 wallet coins per credit. With no inputs and no wallet, the credit stays owed and is an audit finding. |
| Dust | Owed credit under 20 sat is recorded (`dust_sat`), not returned. |
| Write-off | Operator only (`bflow-claim -write-off-owed <leg> -why ...`). Recorded as `unreturned_sat`, still an audit finding. Refused while a return of the leg is in flight and not lapsed. |

**The payer's checks.** For a `CREDIT_RETURNED` the payer checks on its
own chain: SPV to depth, the leg settled, `refund_sat` at most the leg's
end amount, and exactly `refund_sat` paid to that n's key. It takes each
txid once. A normal return lowers the leg's net, the next base and
`credit_short`. A late one lowers only `credit_short` and adds to the late
total (`credit_returned_late`). An excess over the recorded shortfall is
logged (`credit_return_above_short`). While a normal return is unproven,
the payer signs nothing on a next leg with no commitment yet. Other
returns unproven after 144 blocks are dropped until named again. A return
for a leg not yet seen settled waits only while its `LEG_SETTLED` is
pending. The agent mirrors the payee's move once per return.

For a credit refund in `LEG_SETTLED`, the payer checks SPV to depth, that
each input is output 0 of a verified settlement of this channel, and that
it pays exactly `refund_sat` to its credit refund key. Its next base is the
settlement's cumulative less the refund. It does not move early on a
`LEG_SETTLED` that names a refund.

When credit does not carry to a next leg (the close, seq 0, no successor),
the payer compares what the payee kept with its floor plus late returns
(plus the token at a zero-owed close). More than dust plus the refund's fee
at 1000 sat/kB above that is logged `credit_short` and recorded with
`owed_sat`, as dispute evidence.

**Close checks.** The payee refuses a close whose summary is not its latest
reconciled one (`close_not_final`, not counted against the channel). The
payer signs again once it has reconciled that period, at most 16 times;
after that the deposit returns by refund. An observing agent applies the
same check. A close below its summary's floor is refused like any
commitment, and below floor plus late returns as `close_not_final`. The
close is exempt only from "at least the best".

**Credit after a roll.** If the payer disappears or uses nothing right
after a roll, the new leg owes nothing and no trigger fires. The payee still
freezes it at the refund-safety height, also when there is no credit on it
(`LEG_SETTLED` seq 0, zero txid). It returns any excess over the floor from
the roll's token. The deposit returns by the leg's refund, and the next leg
opens on the base the leg ended at.

**The sweep.** `bflow-sweep` holds a token, and the payee's credit change,
while its credit is owed. It holds every token of the channel while a
credit refund or owed return is off chain (for a lapsed return, only its
inputs). Otherwise it sweeps the credit change (output 1, or output 0 of a
mined bump) with the tokens.

**Ban budget.** A refusal counts against the channel only when the envelope
verifies under the payer's identity; otherwise against the connection. A
test floods forged commitments claiming the payer's identity and checks
that none counts against the channel.

## Metering

Stations never meter. They take `meter.Reading` values from adapters
([configuration.md](configuration.md#meter-specs) lists the `-meter`
specs):

| Adapter | Leaf schema | Source |
| --- | --- | --- |
| `meter.UsageRecordConfig` (`usagerecord:<file>`) | `usage-v1` | 1BSV listener records, a file or a live named pipe |
| `meter.UsageTee` (`usage-tee:<url>`) | `usage-v1` | a live usage tee: the 1BSV site aggregator's, or the consumer's own receive counter, [`rxmeter`](../rxmeter/README.md) |
| `meter.BgwTap` (`bgw-tap:<url>`) | `gateway-v1` | the bgateway router's usage tap over loopback |
| `meter.BgwTap` (`flow5-tap:<url>`) | `flow5-v1` | a bgateway site gateway's link meter; the record gives the period |
| `meter.Flow5Synth` (`flow5:<link>:<seed>`) | `flow5-v1` | synthetic link flows, for sovereign tests |

A period closes 2 s after its end once its meter record is in, or at most
`-settle-delay` (plus `-meter-lag` periods) after its end without it. Each
side signs its `METER_SUMMARY`, and both reconcile on cumulatives
(`internal/reconcile`): the lower settles, a difference beyond tolerance is
flagged, and `dispute_after_flags` flagged periods in a row (3 under
versions 3 and 4) raise a dispute. Both compute
byte-identical summaries; the simulation compares hashes every period.

**Checking a peer's summary.** Each leaf is judged alone, and a bad leaf is
set aside. If none is, the peer's summary must match the trees built from
its leaves: root, count, `units_delta` and `units_cumulative` (this
period's sums of primary delta and cumulative, 0 with no leaves), and the
leaves in tree order. A peer that differs is inconsistent. Its leaves still
reconcile, since amounts come from leaves, but no dispute proof comes from
its tree. The rule is per period, so restarts, re-anchors, refunds, net
settlement and capped meters need nothing special. Each fault class (each
summary check, a bad leaf, a summary set aside) is logged once while it
repeats (`peer_fault`), and again if it returns after a clean period.

**Pages (version 5).** One `METER_SUMMARY` message carries at most 1,024
leaves. Under a version 3 or 4 contract a period is one message, and a
summary that carries `page` or `pages` is set aside. Under version 5 a
period with more goes in pages (`summary.Paginate`): `page` and `pages`
members, `pages` from 2 to 64, every page but the last exactly 1,024
leaves and the last 1 to 1,024 (so `pages` is the least number that holds
them). The declared `leaf_count` over the directions is at most 65,536.
Every page repeats the period's channel, schema, seq, bounds,
`pages` and `directions` (counts, roots and totals over the whole period);
`off_channel` rides on page 1 only. Each page is its own signed envelope on
the lane, with its own `lane_seq`. A period of 1,024 leaves or fewer is one
message without `page` or `pages`, byte for byte as before.

- The receiver holds pages until every page of the period is in, in any
  order, then joins them (`summary.JoinPages`) and reconciles the whole.
- A repeat whose body (not its envelope) is byte for byte the page held is
  ignored, before or after the whole period is in.
- The peer's summary of the period is set aside (`peer_fault`), as if it
  sent none, when a page breaks a page rule, two pages differ in a shared
  member, a page's body differs from the copy held, or both an unpaged
  summary and a page come for one period. Set-aside is final: a clean
  resend does not restore it, and the period reconciles without that
  party's summary.
- Pages are held only for periods not yet reconciled that have ended (a
  `period_end` later than the clock plus the freshness window is dropped,
  sent again later). At most 4 paged periods are held incomplete at once,
  and the peer's unreconciled summaries hold at most 256 MiB; past either a
  new one waits (logged), except the next period to reconcile, which is
  always taken.
- Evidence is the JSON array of the page envelopes, in page order: the
  journal, dispute records and the audit carry it, and a checker joins the
  pages and compares the result with the summary reconciled
  (`reconcile.bindPages`).
- Paged summaries are kept out of the state file: each is written once to
  a file named by its SHA-256 in the directory beside the state file
  (`<state>.pages/`), and the state and the journal hold only the reference
  `"pages:<sha256>:<bytes>"`. A reference is checked against its hash when
  read. A summary of one message stays inline, as before.
- What the side files keep: every summary the journal names (each
  reconciled period's two, and each large reading's leaves). The evidence
  collector ([Evidence retention](#evidence-retention-and-collection))
  drops a period from the journal once it is past the floor plus the
  operator's retention, and the side files nothing names any more are
  removed. A side file the state no longer names for other reasons (an own
  summary rebuilt, a peer's summary replaced or set aside) is removed once
  its period's dispute window has passed.
- A kept own summary sent again (a resend or an echo, each page re-sealed)
  is not written to the tee again. While reconciliation does not move, the
  unreconciled own summaries are sent again after 2 steps, then 4, doubling
  to 64.

**Key limit.** Under version 5 a meter tracks at most 65,536 leaf keys per
channel, the most a period's pages carry (64 pages of 1,024, the tree
bound); under versions 3 and 4, 1,024. Keys are
never retired. Use on further keys is not metered and settles nothing
(`meter_full`, logged once). A summary that still cannot be built or is too
large is logged once (`summary_failed`) and never reconciled. On `flow5-v1`
a key is one five-tuple, so a long-lived link with many short flows reaches
the limit.

**Off-channel marks.** A payee's `METER_SUMMARY` may carry `off_channel`:
(period, subject) pairs saying its source saw the subject off this channel
in that period (on the 1BSV edge, an unstamped or other-channel record).
The list is sorted, unique, at most 1,024 pairs, and covers the current
period and the 63 before it (fewer if the body would exceed its limit).
Every summary repeats it. It is absent when empty, so other summaries are
unchanged. Older receivers refuse it, so payers upgrade first. A payer on a
usage tee applies each pair once, capping its volume of the subject in that
period at the payee's (the rise of the payee's cumulatives), at that close
or the next. A mark can only lower what the payee is paid.

The simulation feeds synthetic listener-shaped records to both sides; the
payer's is its own receive count.

**A meter that reads low.** Each side's delta is measured from the
previous settled (lower) cumulative. So a payer meter that reads low builds
a gap that is flagged every later period, with a dispute every three
periods, until the cumulatives realign. A payer counting just under the
tolerance each period is caught once its gap passes it. Boundary skew that
washes out in cumulative terms is never flagged. The simulation models
in-tolerance skew as in-flight bytes at the boundary, and out-of-tolerance
skew as a backlog that drains in period 7.

**A gap where the payer counted more.** Where the payer reported higher,
its delta on that key is measured from its own last report, not the settled
cumulative. A one-time gap (a record the payee never got, a late
off-channel mark, a payee meter a period behind) is flagged once, not every
later period. The payee is paid its own count there, so neither side is
short. This is decided key by key. A period is also flagged when the payee
counted above the payer, summed per key with no credit across keys, beyond
the tolerance of the payee's delta. Padding one key cannot hide a shortfall
on another. An excess that grows past tolerance each period is flagged each
period.

### A settlement that can never be mined

The payer may broadcast its refund once the leg's lock time passes. If the
payee was away, or the network dropped its settlement, the refund may be
mined instead, and the settlement is lost.

**Proof.** The payee gives a settlement up only when its chain view shows
the leg's funding output spent by the payer's refund, SPV-verified to
`confirmation_depth`. It knows the refund by its single input, its sequence
and the leg's lock time. No status, text or timeout counts. Without proof,
only the operator can decide (`bflow-claim -write-off-settlement`).

| The settlement was | The payee | The payer |
| --- | --- | --- |
| not yet followed by an agreed next leg, or announced with a credit refund that spends it | ends the leg with `LEG_SETTLED` seq 0 at its base, and returns what that base holds above the floor. What the settlement would have paid is paid on the next leg, or is lost to the payee if this was the close. | takes seq 0 for a leg its own refund took |
| announced with no credit refund, and followed by an agreed next leg | keeps the net, since commitments may rest on it. The amount counts as settled but was never paid, and the credit due back is that much less. | records the same amount, and expects that much less credit back |

The two sides agree because the payer moves to a next leg before the
settlement is mined only when the `LEG_SETTLED` names no credit refund. The
payer never counts a credit refund on the payee's word: it lowers what was
paid only once the chain shows it, SPV-verified. Until then the leg waits
for the payee's next `LEG_SETTLED`, which replaces the earlier one.

Legs that already ended with nothing settled behind a lost settlement end
at the new base too.

In the second case the settled amount itself stays unpaid: a next leg never
pays for an earlier one. Both state files record it and the audit reports
it. To avoid it, keep the payee running through the refund lock time.

A new credit refund or owed return takes the place of an earlier one only
if the earlier one was never sent, or spends the lost settlement's output
and so can never be mined.

**Quiet channels.** With no new use, the payer signs its earlier best
cumulative again on a new leg, if that is above the leg's base (it is when
the last leg returned credit). The payee can then settle that leg in time.
With nothing above the base, nothing is signed: the payee freezes the empty
leg before its refund lock time, the payer takes the deposit back, and opens
the next leg.

A payee that never heard that a leg was funded refuses the next
`CHANNEL_OPEN`. So the payer sends `CHANNEL_FUNDED` of a leg it took back
again while its next open is not answered.

**A commitment mined after `LEG_SETTLED` seq 0.** The payer watches what
spent each deposit. If it was a commitment after all, the next leg's base
rises by what it paid, so it is not paid twice, and `settlement_refused` is
logged.

**Refused refunds.** A refund of the payer's that the broadcaster refuses is
sent again at every step, also on a leg an earlier version left as
`refund_failed`. The payer stops only once the chain shows the deposit spent
by another transaction, mined to `confirmation_depth` (`refund_lost`).

**Not covered.** A payee that returns owed credit before it hears that the
next leg was funded, with a payer that has already signed on that leg,
leaves the two sides on different bases. The channel then needs replacing
([configuration.md](configuration.md#lost-settlements)).

None of this changes a message or a rule for accepting one.

## Settlement engine

### Triggers

`settle.Trigger` runs per leg: refund safety, deposit, elapsed
(`max_unsettled_periods` periods), amount and units. Each is jittered once
per leg from a crypto/rand seed saved with the station, so a restart keeps
the thresholds. Refund safety settles the leg at once (`SettleLeg`). The
others send `SETTLE_INTENT`, which the payer answers with a re-anchor
(`-reanchor`) or a newly funded leg.

### Usage summary and Merkle tree

Usage roots are RFC 6962 trees, built by bcommon's `commit` package. Each
direction's leaves are sorted by SHA-256 of the leaf key. Their leaf hashes
(SHA-256 of each leaf's canonical bytes) are the tree's members:

```text
leaf node      = SHA-256(0x00 || leaf hash)
interior node  = SHA-256(0x01 || left || right), split at the largest power of two below the count
empty tree     = SHA-256 of the empty string
usage_root     = SHA-256(0x02 || tree roots in direction order, "egress" before "ingress")
```

The summary's `leaf_root` is the direction's root. RFC 6962 never
duplicates a node and keeps leaves and interior nodes apart by prefix, so
`[a, b, c]` and `[a, b, c, c]` have different roots. bflow therefore binds
no leaf count into the root. The summary keeps `leaf_count` under
`usage_summary_hash`, which the `MCH` payload carries. A summary whose
declared count or root does not match its leaves is refused for proofs.

A single-leaf proof is the leaf, its index, its direction's leaf count, its
sibling path and the other direction's root. Index and count give each
sibling's side, as in RFC 6962. The verifier refuses an index at or above
the count and a path of the wrong length. A proof shows a leaf is in the
tree, not its position. In the simulation an auditor verifies a mined
settlement by SPV, reads the MCH payload from output 0, verifies one leaf
against its usage root, and sees a tampered leaf refused.

### Net settlement (sovereign)

Both stations reconcile each half-channel's `METER_SUMMARY` messages every
period, exactly as in prepay, and compute the same net summary. The **net
payer** builds the transaction (`station.Sovereign.Step`,
`settle.BuildNetTx`, `settle.CheckNetTx`).

#### The net amount

1. Once both halves have reconciled period n, each station builds the same
   net document (`settle.NetPeriod`, schema `channel-net-v1`, canonical
   JSON). It holds both identity keys (side a sorts first by key bytes);
   for each half the channel id, reconciled floor, summary hash and usage
   root; and the net payer and amount. Its SHA-256 is the net summary hash.
2. The position through n is what a owes b less what b owes a. Period n's
   payment is the change since n-1: positive, a pays; negative, b pays;
   zero, no transaction.
3. A change below `minimum_settlement_sat` is carried forward until the
   change since the last payment reaches it. Under version 5, in the final
   period (the contract's last, or a close's) a change still below the
   minimum is written off by both sides (under versions 3 and 4 it is
   carried in every period): the period pays nothing (payer `none`) and
   the ledger records the amount written off (logged with `net_summary`).
4. Net periods are the contract's whole periods, the last ending at or
   before `expires_at`.

#### The net payer

**Building.** The net payer builds one transaction from its own coins.
Output 0 is the commitment token: it pays the net amount (less any credit
used, below) to the net payee's key `"<channel_id> net <period>"` on the
paying half-channel and carries the MCH payload (that half's contract
hash, seq = the period, its usage root, and the net summary hash). Output 1
is change, if any. Every input is final (sequence `0xffffffff`).

The wallet is asked once per try, for the net plus three settle fees. That
coin is saved with the period before anything spends it, and every version
of the try spends it, so at most one version of a try can be mined. Each
version is on file before it leaves. Signing is deterministic, so a restart
resends the same transaction. Nothing is built or sent while the state file
cannot be saved. At most 8 periods are built in a step, oldest first.

**Replacement.** The payer sends the current version each step until a
version is mined. On a final refusal:

- not a conflict (refused by the network, or its coin unknown): it builds a
  replacement on the same coin with the fee raised by the settle fee, at
  most twice, then keeps sending the last;
- a conflict (an input already spent, in any SV node, test chain,
  realchain or broadcaster wording, `DOUBLE_SPEND_ATTEMPTED` included): if
  the chain holds another version, that one becomes current; otherwise the
  period stays pending (`net_conflict`). No version spends another coin.

**Sending the proof.** Once its chain shows a version mined, with a Merkle
proof that checks against its own headers, the payer sends
`NET_SETTLEMENT {period, beef}` on its lane: the Atomic BEEF with the
proof, rebuilt from its chain each time.

- Oldest period first, at most 8 a step, from at most 32 chain lookups.
  Each is resent after a sixteenth of a credit window, doubling to half a window, until a
  `NET_ACK {period, txid}` naming that transaction comes back. An ack for
  another transaction is ignored.
- Buried 6 blocks, the period is final for the payer, acked or not. The
  transaction's bytes and coin are dropped; txid and height are kept.
  Unacked periods are still sent, after the final period and the close too.
  They stay in the ledger past the newest 64 final periods until acked, at
  most 4,096 of them (`net_unacked_dropped` past that).
- Unacked periods count toward the 256 open periods. A peer that
  acknowledges nothing is paid no further. The station's own close is
  exempt, so the peer cannot hold it open, and so is any close whose final
  period has ended. A peer's close notice for a later period lifts nothing.
- It never sends a BEEF without a proof: the payee keeps the newest per
  transaction, at most four per period, and an unmined one would take a
  place for nothing.
- If the proof's block leaves its headers, the period goes back to
  following the chain, and is sent again once mined.

**Re-pay (version 5).** A try is held by the network and never mined: no
version of it is mined `settle_blocks` blocks of the payer's own headers
after its tip when the chain first held the try (accepted or mined). A try
the chain never took starts no deadline, and a reorganization that takes a
mined try's block away restarts it from the tip at that step. The payer
then pays the same period again from a fresh coin (`net_repay`): the same
document, payload and amount, output 0 to the key
`"<channel_id> net <period> <c>"` (c from 2 to 4), so no key is reused. At
most 4 tries a period; under versions 3 and 4, one. Earlier tries stay
out: the newest version of each is put to the chain again every step, also
while a re-pay waits for a coin, and any try that mines pays the period
(the payer adopts it). Once the period is final, the payer ends each other
try: a transaction spending that try's coin back to its wallet, paying no
try key, less `settle_fee_sat` (`net_try_end`), put to the chain every step
until it is buried at `confirmation_depth` plus the reorg margin
(`net_try_ended`). A try whose version mines first is credit, as below.

**Credit.** Every try but the one the payee counts as the payment that
mines anyway is an over-payment of its output 0. Once the period is final
the payer sends the proof of each such try (`net_late_mined`), with the
proofs' backoff, until the payee credits it. The payee checks it like a
payment (proven against its own headers, buried 6 blocks, a try key of the
period) and counts its output 0 as credit of the payer (`net_credit`),
answering `NET_ACK {period, txid, credit_sat}`. A try is credited at most
once: one credit per try of a period (at most 3), kept while the period is
held, so a repeated proof gets the same answer and a further version of a
credited try is refused. A period past the newest 64 final ones is rebuilt
from its payment on the chain, so a late try is still credited after a long
backlog. An earlier try whose coin cannot be spent back to the wallet
(no change lock, or too little for the fee) is watched only while its period
is held. A try that is no credit (a version of the paying
try, a version of a try credited already, or a period no longer held) is
answered `NET_REFUSED` (`paid_by_this_try`, `try_credited`, `not_held`)
and no longer sent. The payer's next payment, in a
period where it is the net payer, pays `net_sat` less the credit it was
told of, at least 1 sat at output 0 (`net_credit_used`). The payee checks
output 0 against its own credit, which is never lower than what the payer
was told. The net documents do not change.

**Returning credit (version 5).** Credit still open once the final period
is final is returned, never kept (`netcredit.go`). A close that names an
earlier period than the contract's last can still move to a later one,
whose payment would use the credit. So the statement, the return, the
write-off below dust and the deadline all wait until the station's own
close has completed. That wait ends: once every period is final, a close
waits at most four credit windows after its final period last changed.
A final period that is not recorded (the peer withholds its last
`METER_SUMMARY`, or is away) keeps the credit waiting, also after the close
has ended without the peer. The peer then holds up only its own credit.

| Step | Detail |
| --- | --- |
| Statement | The station that owes it sends `NET_CREDIT_OWED {final_period, credit_sat, used_sat, returned_sat}`: all the credit it counted for the peer, what the peer's payments used, what it returned. The owed station keeps the latest signed envelope as evidence. When the statement shows more credit than it counts (a lost `NET_ACK`), it takes the statement's word; less is logged as a fault (`net_credit_disagrees`) and both are kept. Sent once the final period is final and the close has completed, after each credit or return, on every new connection while any is open or once any was returned, and again with the proofs' backoff while any is open. |
| Return | A transaction from the owing station's wallet: output 0 pays the open credit in full to the owed station's key `"<channel_id> net-return <n>"` (n from 1; the channel is the half on which the owed station pays), change to the wallet. The owing station pays the fee from its own coins, never from the credit. It is on file before it leaves and is put to the chain every step. |
| Announce | Mined to `confirmation_depth`, it is taken off the open credit and `NET_CREDIT_RETURNED {n, txid, return_sat}` goes to the peer, again with each statement, and before it. |
| Check | The owed station verifies it by SPV on its own chain to the same depth: output 0 pays exactly `return_sat` to its key of return n, each txid once, never more than the credit it counts open. A return not yet on its chain, or above that credit, waits and is checked again each step. |
| Dust | Open credit below 20 sat is stated once and then written off by both stations (`net_credit_written_off`): the owing station once its statement says so, the owed station once it holds the statement. Written-off credit stays in the statement's open amount, is not returned by itself, and no longer holds back collection. When later credit makes the owing station return that dust after all, the owed station takes it back from what it wrote off. |
| Deadline | Credit of 20 sat or more still open `settle_blocks` x (1 + `stale_windows`) blocks after the final period is final, after the close completed, or after credit was last granted, whichever is latest, is recorded by the owed station as unpaid, a fault of the peer (`net_credit_unpaid`), once. The credit stays open and its evidence is kept. A try that shares a coin with the try that paid is never ended, only watched. |

Each station's credit is returned on its own: credit owed each way is
never netted. Late credit after a return adds to the open credit and gets a
further return. `Info`, the audit report and the close log (`net_close_credit`)
show the credit open each way and what was returned.

State written by v0.11.0 lacks two records. At every start this version
rebuilds the list of credited tries from the tokens it kept, so no late try
is credited twice. It also takes the tries it still watches as counted in
the peer's last statement. A close that v0.11.0 already returned credit for
keeps its final period.

**Giving up, by blocks only.** From its first step after the final period
ends by the clock, the payer reads its header tip and counts steps that see
a new highest tip (`NetEnd`): at most one block a step, so a source
catching up counts once, and a drop counts nothing. Each period counts from
there, or from when it is recorded or leaves mined, if later. A period not
mined after `settle_blocks * (1 + stale_windows) + 6` blocks is recorded
final but unsettled (`net_unsettled`), on the payer only, and no longer
sent. A period with any try mined or held by the chain is never given up.
A tip that does not move gives nothing up. Only blocks in which the payer
really tried to pay count:

| In this step | The period's count |
| --- | --- |
| The wallet answered and gave no coin: denied, on hold, over its budget, on another network, any other error of its own | goes on |
| The network definitely refused the transaction: invalid, or an input is spent. So does a broadcaster that answers 400, 413, 422 or 460 to 475, unless it says it holds the transaction | goes on |
| The step had no turn for it (at most 8 payments are built a step), or was stopped | starts again |
| The wallet could not be reached, or has not answered yet | starts again |
| The broadcaster gave no verdict: down, a broken connection, a timeout, any other HTTP error (401, 403, 404, 408, 409, 425, 429, every 5xx) | starts again |
| A payment was sent again, and the broadcaster has not answered yet | as its last answer for that payment |
| The broadcaster has not answered yet, and gave no answer before | starts again |
| No header tip could be read, or the state file could not be saved | stands still |

So a broadcaster that never comes back gives nothing up. A close stays open,
its gate closed, while a period has no payment built. Once every payment is
built the close completes. The payments stay on file and are sent at every
step until the broadcaster takes them.

The tries of an unsettled period are still watched: one that mines and that
the payee counts as the payment makes the period paid after all, and the
credit it used is taken again.

Close notices are resent until `stale_windows` plus one credit window after
the final period ends, or after the close records its final period (at
most two credit windows after the peer was told), whichever is later. A
close naming the contract's last period needs no agreement and does not
move this limit. Past the limit, one notice goes out on each new
connection, since the lane may have been down until then. A connected peer
that has named no final period is also told again twice a credit window,
since the notices may have been lost on a connection that stayed up. A peer
whose notice then names another period is answered, at most twice a credit window
and 16 times in all.

#### The net payee

A period is paid only when the payee holds the transaction with a Merkle
proof that checks against its own headers (`settle.MinedProof`). The payee
never judges an unmined transaction, never asks a broadcaster or chain
about one, and has no fee floor. It keeps `NET_SETTLEMENT` messages only
for periods up to its ledger's next period plus `lookahead_periods` plus
two: the newest per transaction, at most four transactions a period and 64
in all. Each step:

| Case | Action |
| --- | --- |
| Proof checks | `CheckNetTx` against its own net document: output 0 byte for byte the token of its own key of some try and payload, paying at least the net amount less the payer's credit (at least 1 sat); at most one change output; at least one input, all final; outputs within the money supply. Pass: the period is paid at the proof's height; the ledger is saved, the message dropped, then `NET_ACK` sent. Fail: `NET_REFUSED`, dropped. |
| No verdict yet | Headers unreadable, or the tip at most 144 blocks below the proof's block: kept for the next step. Not a refusal or a lapse trigger. More than 144 above the tip is refused. |
| No proof | Dropped without a word. |
| Bad proof or not Atomic BEEF of the named transaction | `NET_REFUSED` and dropped (garbage without a txid is only logged). |

`NET_REFUSED` carries a reason code, never text (the detail goes to the
payee's log):

| Reason | When | The payer |
| --- | --- | --- |
| `malformed` | not Atomic BEEF of the named transaction; no input, an input not final, or outputs not one or two within the money supply | stops sending it |
| `proof_failed` | the proof's block has another root in the payee's headers, is more than 144 above its tip, or left its headers after it was acknowledged | sends it again with the backoff |
| `not_this_period` | output 0 is not the token of the period's key and payload | stops sending it |
| `underpaid` | output 0 pays less than owed | sends it again with the backoff |
| `paid_by_this_try`, `try_credited`, `not_held` | a late try that is no credit | stops sending it |

A payer that stops sending the transaction that pays a period still in
its ledger pays the period again at once with its next try (re-pay),
while tries are left. There is one exception: `not_held`,
`paid_by_this_try` and `try_credited` are sent only by a peer that has the
period as paid. The payer then takes the period as acknowledged and never
pays it again. `proof_failed` is not final: a proof fails while
the payee's headers follow another branch, and the transaction may be
mined in the branch that wins, so the payer sends it again with the
backoff.

A proof for a final period with the same transaction is acked again (the
first ack was lost). One for a paid, not-final period is checked again; if
it checks in another block, the period moves there. One for a paid period
naming another transaction is a late try, taken as credit (above) once the
period is final.

**Re-checking.** Each step, the payee re-checks every paid, not-final
proof. Buried 6 blocks, the period is final. If its block left the headers,
the period returns to awaiting payment, its deadline restarted from the
current tip, and `NET_REFUSED` (`proof_failed`) tells the payer. The payee repeats that
refusal, with the backoff and at most 8 a step, until a proof checks again.
A header source error changes nothing. On `NET_REFUSED {period, txid,
proof_failed}` the payer clears the ack and resends at once, at most once
per half credit window per period; extra refusals are counted and ignored.
That holds for a period past the final ones it keeps too: after an outage
many periods become final at once, while the payee's headers may be behind.

**Deadlines in blocks.** For each period the payee records `h_p`, its tip
at its first step after the period ends, reconciled or not. It never
moves, so a header source that dips for a moment costs an honest peer
nothing. One falsely high tip delays the deadline of the periods first seen
at it, and later periods get their own.

After a stop, or an outage of its own meter, a station records `h_p` only once
its own meters have read the period, or its wait for them is over: one wait of
a silent meter, or up to 8 while they do catch up, over all restarts
([Fail functional](architecture.md)). Until then it cannot record the period, so the peer cannot pay
it. This needs a meter that knows how far it has read (`usage-tee`, `bgw-tap`,
`flow5-tap`). The peer's own downtime still counts against the peer.

| Tip reaches | Unpaid period becomes |
| --- | --- |
| `h_p + settle_blocks` | stale: the gate throttles |
| `h_p + settle_blocks * (1 + stale_windows)` | lapsed with the contract's `lapse_action`; a lasting lapse escalates as any lapse |

- Fail closed: a period never recorded lapses at the same tip, once either
  half's meter is closed through it, whatever the cause (the peer's summary
  missing, its own summary unbuildable (`summary_failed`), anything else).
  Periods reconcile in order, so nothing after a missing summary is
  recorded until it arrives. The proof or the summary restores `funded`.
- There is no clock deadline. A tip that does not move makes nothing late.
- A period below the minimum is carried, never owed, and written off if
  still carried at the final period. An owed period stays owed until
  proven; no limit or payer give-up clears it.
- After the final period, the gate is closed for good.
- The control input is as fresh as the last sovereign step that read a
  header tip, or as the first start after it: the time a station was down does
  not count. When steps stop or no tip can be read, it goes stale: the gate
  is held `stale_windows` credit windows, then throttled. While
  the state file cannot be saved, the gate only tightens.

**Shortfall check.** The payee also applies prepay's funded predicate to
its own meter. At each period's close it rates its own meter of the peer's
use (without the period in progress). After reconciling, it compares that
with what the summary bills (both cumulative). If billed plus the
`reconciliation_tolerance_bp` of its use is below its meter, that is a
shortfall (`net_short`). Tolerance the peer does not use is saved for it, but
for no more than 24 periods' use (the largest of the recent ones), so a long
run with no difference does not cover many periods not reported
(`TestNetAllow`). It is stale `settle_blocks` blocks after it is
first seen, and lapses with `lapse_action` at
`settle_blocks * (1 + stale_windows)`. A cure clears it, and a new one
counts again. A period its meter cannot rate is logged and throttles until
a later one rates. So a peer that under-reports stays funded only within
the tolerance or the lapse distance. Boundary skew the next period cures
never lapses.

#### Closing a net-settle link

`Sovereign.Close` first adopts any close notice the peer already sent. The
station then names its own final period: the one holding the close time,
or the next unrecorded period if later, at most the contract's last. It
uses its own when that is earlier than the adopted one and fits. Once the
close is on file, it sends `CLOSE {reason, final_period}` on its paying
lane each step up to the resend limit, even after it completes. A `CLOSE`
without `final_period` on a net-settle half is ignored.

Both stations must make the same period final. Being final changes a
period's document only when it carries a change below the minimum.

- The final period is recorded once the peer's notice names it too, or two
  credit windows after the peer was told. The peer is told when the notice
  first leaves; when none could leave, the time counts from the close. A
  new connection starts the two windows again when less than one of them is
  left, since the notice may have left on a dead connection. That happens
  at most 8 times, so a peer that keeps reconnecting cannot hold the close
  open.
- The earlier of two final periods wins while it fits on both. A station
  adopts an earlier notice if it has not recorded that period, or if it is
  the last one it recorded and that period carried no change.
- Otherwise it names a later one: its next unrecorded period. The peer
  gives way a credit window after its own notice, if its final period would
  not change by not being final.
- A peer that recorded its final period and wrote a change off cannot give
  way. When it still names that period two credit windows after it was told
  the later one, and it is the last period recorded here, this station
  follows it. Under version 5 it then writes off the change it carried, as
  the peer did.
- A station whose final period changed after the peer was told another one
  completes the close only once the peer names the same period, more than a
  credit window after it was told, or after four credit windows without
  that. Until then a write-off can be undone: if the peer moved to the
  later period meanwhile, the change is carried again.
- A station's final period changes at most 8 times.

This gives both stations one final period as long as each hears the other
within those times. Notices can stay lost for longer while other messages
pass. Then one station may record periods past the other's final one:

- The station told too late asks for a later period. Once the peer has named
  its own again, more than a credit window after it was told, and two credit
  windows have passed, the station closes through the last period it
  recorded. Silence alone is not taken for an answer.
- A peer that has closed already moves its final period up to the last one
  both stations reconciled. It records those periods, and the station that
  owes them pays. Both metered them before the close, so no new message is
  needed. Its halves stay closed.
- The peer cannot do that once it has returned credit, since a later payment
  may use that credit again, or once its final period has changed 8 times.
  Those periods then stay unpaid by the peer, for good. The credit it
  returned may already have been used: the station owed the credit may have
  spent it in a payment of one of those periods, so what is still due cannot
  be told from the periods alone. To settle them too, the protocol would
  need a message that names a debt outside the ledger, with the credit
  already returned taken off. There is none.
- Credit below 20 sat that the peer wrote off still counts for such a
  payment.

A station that closes with a period not paid says so: `close` logs which side
owes what and for which periods, `net_unpaid` logs each change, and
[the metrics](configuration.md#metrics) show it. The periods stay on the
ledger, and a later payment is still taken.

A close ends without the peer too. If a period through the final one is
still not reconciled at the contract's end, the station closes then, and
keeps its final period. It waits until four credit windows after the final
period ended, or after a close that began past the contract's end. It
waits longer while ended periods are still to close on its own meter, as
after a long stop: a step closes a bounded number, and a closed half meters
nothing more. A period that cannot be closed holds it four more windows at
most.

- The periods not recorded are open: what they are worth is not agreed. The close log, `Info` and the metrics count them.
- When the peer comes back, also after a restart of either station, each
  sends the summaries the other lacks. Every period through the final one is
  then reconciled, recorded and paid. The gate stays closed.
- If the peer never comes back, they stay open.

A peer that never names a final period does not hold the close open. A
peer that does not send its last `METER_SUMMARY` does, until the contract's
end: the period cannot be reconciled, so there is nothing to record or pay.
The gate is closed for good once the final period ends, so the peer gets no
service meanwhile.

- A notice past the contract's last period is refused.
- A close before period 1 ends names period 1, and the notice goes out at
  once. This includes a link the peer has not paired yet: the notice goes
  out over this station's paying half as soon as the peer has accepted it.
- A net-settle contract too short to hold one whole period has no period to
  net or to close through. It is refused.

The close completes, closing both halves, once every period through the
final one is reconciled on both halves, recorded, and this station's own
payments are built (a change still below the minimum at the final period is
written off). Until then each step
carries it on (`Sovereign.Closing`). Afterwards a paying half still sends
proofs until acked, and a payee half still takes proofs for what it is
owed, gate closed. A net-settle half closes only this way. A peer without
close notices refuses the notice body (strict canonical decoding).

A closed station meters nothing more. It sends the summaries it has again
while the peer lacks them: 16 times on one connection, then once in four
credit windows. It also answers with its own when the peer sends one, at
most once in four credit windows. So a peer that was away can finish too,
and so can a link that lost summaries for a while.

#### After an outage

While the lanes are down both stations go on closing periods and keep their
own summaries. When the lanes return, each sends its summaries in order, at
most 64 periods past the last one it has reconciled. Counting from what it
has reconciled itself keeps the two sides within the 64 periods a peer
keeps, however long the outage was. Periods then reconcile in order, are
recorded, and are paid one by one. Prepay channels recover the same way.

| Bound | Value |
| --- | --- |
| Summaries of the peer kept ahead | 64 periods past the last reconciled; the rest are dropped |
| Own summaries kept | every period not reconciled, and 64 before; the size depends on this station's own meter, never on the peer. Past the 256 MiB state limit saves fail and nothing is paid |
| Periods open or paid and unacknowledged | 256; no later period is recorded until one leaves |
| Net payments built, and proofs sent | 8 each a step |
| Late tries watched | 1,024 |

During the outage the gate throttles and lapses by the block deadlines, so
the unpaid amount stays limited by the contract, not by the length of the
outage.

An outage of a station's own services is no different. `bflow-station` waits
at most 250 ms a step for a broadcaster, a chain view, a header source or a
wallet that does not answer, and takes the answer in a later step. The
gates of all its neighbors are judged at every step meanwhile. The one
exception is the header source: with no tip, block deadlines cannot be
counted. The gate stays as it is for `stale_windows` credit windows and then
throttles. A tip that is read and does not move is bounded by version 5's
`header_stale_sec`, after which the gate throttles.

#### What a peer can float

A net-settle link holds no deposit. A peer can use up to about one period of
carriage it has not paid for. One way to do so, again and again, is to
alternate reports: a low count in one period, then a full count in the next. Each
shortfall is cured before it goes stale, so the gate stays funded. The peer
pays in full, one period late. It gains the use of the money for one
period, and if it leaves, it leaves owing about one period more than an
honest peer would. bflow does not prevent this. Keep periods short, and
net-settle only with a peer you would extend that much credit.

#### The worst debt of a net-settle link

What a peer that stops paying can use before the gate stops it
(`station.NetExposureOf`). The gate counts blocks from the end of the first
unpaid period:

| Stretch | Length | Rate |
| --- | --- | --- |
| the unpaid period | `interval_sec` | full |
| until the payment is late | `settle_blocks` blocks | full |
| until the lapse | `settle_blocks * stale_windows` blocks | the feed's throttle |
| after the lapse, `lapse_action` `drop` | - | none |
| after the lapse, `lapse_action` `throttle` | `max_unsettled_periods` periods when `delinquency_action` is `suspend` or `close` and an escalator acts on it, else without end | the feed's throttle |

The worst debt is the use over these stretches at the contract's prices, plus
a carried change of `minimum_settlement_sat` less one satoshi. It does not
count what the reconciliation tolerance hides. bflow counts a block as 10
minutes. Blocks vary, so plan for twice the figure. Nothing in bflow limits
use within a period: the full rate is what the link carries, and a slower
link or a shaper lowers the figure.

### Payment addresses

All payment keys are BRC-42 keys under `[2, "metered channel"]`:

| Payment | Key id |
| --- | --- |
| Settlement | `"<channel_id> <seq>"` |
| Close | `"<channel_id> close"` |
| Net-settle period | `"<channel_id> net <period>"`, on the net payer's half-channel; a re-pay's try c (2 to 4) `"<channel_id> net <period> <c>"` |
| Net credit return | `"<channel_id> net-return <n>"`, the owed station's key, on the half-channel where it pays |
| Funding, change, refund | with `fund`, `change` and `refund` |

No address is reused, and no key id can take another's form. A test checks
the close key against every key of the first windows. A verify-only agent
gets settlement keys in signed **key windows** of 1,024 keys. Each also
carries the close key, one per channel: a window whose close key differs
from an earlier one, or equals one of its settlement keys, is refused. Leg
keys come in signed **leg descriptors** (domain `"bflow-desc-v1"`) with a
rising counter. Forged, replayed, payer-signed and wrong-channel
descriptors are refused (tested).

### Transaction structure

Every settlement, whether commitment, re-anchor or net transaction, has the
same outputs:

```text
out 0 : the payment -> the commitment token
out 1 : the rest -> P2PKH(payer change), left out when zero;
        in a re-anchor, the next leg's 2-of-2 funding output
```

A net transaction spends the net payer's own coins.

**The payment is the token.** Output 0 is a PushDrop lock (BRC-48, key
first, one field), exactly 142 bytes, whose value is the payment:

![The 142-byte token lock: payee key, OP_CHECKSIG, OP_PUSHDATA1 0x68, the 104-byte MCH payload, OP_DROP; the payload holds MCH, version 0x03, contract hash, seq, usage root and summary hash](figures/token.svg)

The key is the payee's derived key for that seq, close or period. Every
settlement output is spendable; none leaves data in the unspent set for
good. `settle.DecodeTokenLock` accepts only this exact form: length first,
every opcode byte, the key through the strict gate, payload version `0x03`.
It refuses another length or push form, a trailing byte, `OP_2DROP`,
another payload version, and an `OP_FALSE OP_RETURN` output (tested).
go-sdk's PushDrop reader reads the same key and field (tested). State
files hold settlements in this form as state version 2; other versions are
refused on load (tested).

The `MCH` payload is 104 bytes (`settle.Payload`); any other length is
refused (tested):

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 3 | `"MCH"` |
| 3 | 1 | version `0x03` |
| 4 | 32 | contract hash |
| 36 | 4 | seq, big-endian (`0xFFFFFFFF` for the close; the period for a net payment) |
| 40 | 32 | usage root |
| 72 | 32 | summary hash |

**Collecting retires the token.** Only the payee spends output 0, with
`<DER signature || 0x41>` (SIGHASH_ALL | FORKID) under the derived key
(`settle.AddTokenInput`, `settle.SignTokenInput`). Another key, or a
signature over another transaction, does not spend it (tested with go-sdk's
interpreter).

**Settlements never spend earlier tokens.** Prepay commitments replace each
other off chain, so only a leg's last one reaches the chain. Net periods
are independent: spending an earlier period's token would break if a reorg
removed it or it was never mined.

### Broadcast and proofs

`station.Chain` has two implementations: the test chain's loopback client,
which mines on demand (`-lab-mine`) and mints the BUMPs, and
`realchain.Chain`, which submits through an ARC-interface broadcaster,
reads proofs from it and a chain view, and checks them against a header
source ([architecture.md](architecture.md#a-real-chain)). There are no
mined-status callbacks; a station asks each step. A settlement whose
broadcast fails is kept and retried every step (tested). One the chain took
is sent again every step until it is at `confirmation_depth`, also on a
closed channel and after a restart, since the network may drop it. So are
the payer's funding and its refund of a leg. A settlement in a state file
that does not hold its transaction (v0.11.0 and before) is only watched.

### Close

1. The payer sends `CLOSE {reason}` and a close commitment with seq
   `0xFFFFFFFF`. Output 0 pays the payee's fresh key `"<channel_id> close"`
   under `[2, "metered channel"]`.
2. The payee checks it like any commitment, rebuilding with that key, so a
   close to any other key or script fails on the signature. It broadcasts,
   closes the gate and sends `LEG_SETTLED`.
3. The payer verifies by SPV and refuses a close whose output 0 is not the
   token of that key. The agent verifies it from the close key in the
   signed key windows.

The close pays what was used: the final settled floor, not the best
earlier commitment. Its credit refund returns credit that earlier rolls
carried ([Prepaid credit](#prepaid-credit)). The contract names no close
output ([Contract](#contract)).

**No leg funded.** When every leg is settled and the next one is not funded,
there is nothing to sign: the payer sends `CLOSE` alone and both sides close.
It works while a return of credit is not mined, if no service was used since
the last settlement. Both sides refuse such a close while service is owed
above the floor the last leg settled at; the next leg pays that. That floor is
the payee's own, which the payer may not know: the payee may have settled by
an older commitment whose headroom already covered later periods. The payer
counts that service as paid once a verified return of credit for the leg has
a change output, because the payee takes change only after all that was due.
Without one it cannot tell such service from credit still to come, and the
next leg decides. Credit on
its way back pays for nothing. So with service used since and a return not
mined, the channel can neither close nor open a leg until the return is
mined or can never be. Neither side has a deposit at risk then: the payee may
lose the service its gate let through, and the payer is still sent its
credit. Credit still owed back is returned on the closed channel, and
the payee names it to the payer again on each new connection. A close signed
on a leg the payee had settled by itself ends the same way.

**Nothing owed.** A leg with nothing owed above its base (as on a leg just
rolled to) still closes cooperatively. The close pays the base plus a 21
sat token (one above `bflow-sweep`'s 20 sat dust floor) to the close key,
and the rest of the deposit less `settle_fee_sat` to the payer's change.
Only this close may exceed `floor + prepay_cap_sat`, and only by the token;
payee, payer and audit all apply this rule.

A lone 21 sat token takes a sweep of about 159 bytes. At 100 sat/kB the 16
sat fee plus dust is 36 sat, so `bflow-sweep` leaves it and reports
`max_fee_per_kb`, the highest rate for sweeping it alone (6 sat/kB). With
other tokens it sweeps at any rate below 174 sat/kB (each input adds about
115 bytes). From 174 sat/kB it is worth no more than its input fee, so it
is held and reported as a skip, never spent at a loss. No value is
stranded, and a payer with nothing owed pays no more.

### Refund

The payer station refunds a leg whose refund matured unsettled (the payee
missed refund safety, or disappeared) at its next step. The simulation's
second channel shows it: refused before the lock time, accepted after,
mined and verified by SPV.

### Claim

A claim completes and broadcasts a commitment the payee holds, paying the
settled floor and refunding credit above it. `bflow-payee` claims on its
own at close, at the refund-safety trigger, and when a re-anchor is given
up. `bflow-claim` does the same at an operator's request, for a channel
whose payer is gone:

1. It locks the state file and is refused while `bflow-payee` runs on that
   directory (one writer per file).
2. It restores the payee's station.
3. With a re-anchor under way, it asks the chain what spent the leg and
   takes the payer's broadcast re-anchor as the settlement, or gives the
   re-anchor up.
4. It picks the smallest held commitment covering the settled floor (at
   most 256 are held; those below the floor are dropped).
5. It completes it with the credit refund, writes both to the state file,
   then broadcasts.
6. It verifies the result by SPV to `confirmation_depth`.

Running it again changes nothing, and resends a claim the chain has not
taken. A leg with no commitment has nothing to claim; the payer's refund
recovers it. A claim signs nothing the payee had not accepted.

### Audit

`bflow-audit` holds no key, writes nothing and submits nothing. From one
side's state file, the rate schedules and the chain, it checks that
settlements match what was metered:

1. Every reconciled period's two signed `METER_SUMMARY` envelopes (every
   page of a paged one, joined) verify under the contract's keys and
   reconcile again, in order.
2. Every settlement on file verifies by SPV to `confirmation_depth`
   (`settle.VerifyTx`).
3. Its MCH payload names the contract and the recorded seq; seqs rise.
4. Its input is output 1 of the previous re-anchor, or a funding
   transaction proven to depth; deposit, fee and next amount are read from
   them. A leg recorded as ended with nothing settled is reported and not
   followed, and the next settlement must spend its own funding.
5. Output 0 summed over settlements equals the cumulative on file at each
   step.
6. The payload's summary hash is a reconciled summary under that seq (or
   the empty opening summary), the usage root is that summary's, and the
   cumulative lies between its rating and the rating plus `prepay_cap_sat`
   (plus earlier legs' late returns).
7. Each credit refund is proven, spends the settlement's output 0 and pays
   `refund_sat` in output 0; each owed return is proven and pays its
   `refund_sat` in output 0. The paid amount is net of credit returned
   (`returned_sat`). Credit still owed (`owed_sat`), an unannounced owed
   return, and written-off credit (`unreturned_sat`) are findings. So is a
   late return (`late: true`) that no later settlement took off the credit
   it paid back: that credit was returned twice. From the payer's file, a
   return that spends the payer's own coin is a finding. One that spends a
   coin the file does not know is a note, since a payee may pay it from its
   wallet. Credit counts as owed back only as far as more is paid than was
   metered: later service uses it up, and a later settlement returns it.
   A settlement that was never mined, but that the cumulative counts, is a
   finding while less is paid than was metered, else a note.
8. A closed channel has paid at least what was metered. Less is a finding:
   the settlement of the last leg was lost or never taken, and the payer's
   refund took the deposit. So is a lost settlement with no leg left to pay
   for it. A net-settle channel is not compared, since it is paid outside
   the channel.

It exits 0 when all checks pass, 1 with any finding, and 3 when the state
file has no settlement to check and there is no finding. It also builds a single-leaf proof from a
state file (`-prove <period>:<direction>`) and verifies one against a mined
settlement's usage root, given only the contract.

Limits: it sees only the settlements on file, and a missing one shows only
as a break before a later one (it does no spend lookup for the last). It
cannot check who owns output 0, since only the parties can derive those
keys. It takes a leg ended with nothing settled on the file's word; any
payment on it would show as a gap between the chain and the cumulative.

## Enforcement

`internal/enforce`. **The funded predicate** is
`best_commitment.cumulative_sat >= owed(own meter, the period in progress
included) + lookahead_periods * expected_period_spend`, where expected
spend is the largest delta of the payee's meter, rated, over the last 3
periods. Use counted in a later period than its own enters it as the average
of the periods it is of. The agent reads it from the payee's signed
summaries, and takes its own count of a period when that is less: a summary
does not say that it holds use of earlier periods. Each period's use is rated
at the price in force in that period, so a price change moves neither what is
owed for earlier use nor the expected spend. Use the payer reports late is
billed at the price in force when it settles. The gate follows the bill: once
the price has changed, own sat is the settled floor plus what has not settled
yet, each part at the price of the period it came in. So when everything has
settled, owed is what was billed.

**What the gate forgives.** The lower meter settles, and the gate reads the
payee's own. On a path with ordinary loss the two differ a little every
period, so a prepay gate (the payee's and the agent's) takes `forgiven` off
owed. It changes when period n reconciles:

```text
gap(n)      = max(0, own sat at the close of n - settled floor(n))
forgiven(n) = min(forgiven(n-1) + own delta sat(n) * reconciliation_tolerance_bp / 10000, gap(n))
```

- Nothing is forgiven ahead of a reconciled period. A payer that stops
  reporting lapses as soon as one on a path with no loss.
- A run with no difference banks nothing: a payer that then counts low gets
  one period's allowance per period.
- Loss above the tolerance still adds up, and the gate lapses.
- Only the gate changes: not what settles, what is flagged, or a message. A
  steady loss is still flagged once the cumulative gap passes the tolerance
  ([a meter that reads low](#metering)), from then on in every period. With a
  loss of 9% and a tolerance of 10%, 69 of 70 periods are. BRC-287 sets this
  rule: both parties flag alike, and a flag moves no gate and no payment.
- The payee keeps `forgiven` in its state file. One from an earlier version
  starts at 0. The agent works it out on its own meter.

The most use a payer can have unpaid while its gate is funded is

```text
prepay_cap_sat - lookahead_periods * expected_period_spend
    + the sum, over the reconciled periods, of each period's allowance:
      own delta sat(n) * reconciliation_tolerance_bp / 10000
```

The first line is the exposure a prepay gate always had. The second is the
tolerance of all the use on the channel, each period's at its own price,
which the lower meter never bills (`TestMostFreeCarriage`). What flows before a lapsed gate is enforced comes
on top, as before. Set the tolerance to the loss you accept giving away.
After a stop of the payee, or an outage of its meter, the use of the periods it
reported late comes on top too, until the payer signs over them or the wait of
a silent meter is over (`stale_windows` credit windows, at least two periods
and 15 seconds, from the close of the last of them). So a restart can extend
unsigned service by up to one such wait. Further restarts do not give it again:
the payee keeps the time used until the payer signs.

| Gate state | Meaning |
| --- | --- |
| `funded` | traffic admitted |
| `lapsed` | the contract's `lapse_action`: throttled or dropped |
| `delinquent` | `max_unsettled_periods` periods in lapse, when the durable path is asked |
| `closed` | the channel closed |

A verified commitment that makes the predicate true restores `funded` at
once. A delinquent prepay gate also needs a commitment above its best when
it escalated, or a best that covers owed with no less lookahead than it had
then. The second case is late use billed at a lower price: the payer then has
nothing more to commit. The gate never turns a throttle into a drop by itself: the
`Escalator` decides from `delinquency_action` and writes an evidence record
(`notify` keeps the lapse action; `suspend` and `close` drop).

**Stale control.** An outage alone never drops or escalates. A silent meter
freezes the owed amount. So once a payee's own meter has given no usable
answer for `stale_windows` credit windows, and no less than two periods and 15
seconds (none at all, or only records of the channel it must refuse), prepaid
or net-settle, its gate throttles
(`meter_silent`) until the meter answers, with new records or none. A
restart does not start that time again once it has run out. The agent does
the same with its own meter; it keeps no state, so its restart does start the
time again, but the payee's account goes on counting against the payer
(below). A stale control
input (for the agent, the tee) holds the last state for `stale_windows`
credit windows, then throttles a funded payer. Contract v4 `enforcement.stale_windows` is 1 to 4 and
required; v3 holds one window. The payee's gate, the agent's gate and the
feed's `channels` entries all carry it, so a router (bgateway applies the
same rule) holds a stale feed that many windows before throttling; a reader
that ignores it holds one. A net-settle payee counts in blocks instead
([the net payee](#the-net-payee)). An exhausted key window is also a stale
input: an agent without the payee key for a commitment's seq evaluates
nothing until keys arrive, because judging its growing meter against an old
commitment could drop a payer who paid. It holds, then throttles, never
drops (`TestExhaustedKeyWindowHoldsThenThrottles`).

**An agent that starts late.** The agent keeps no state, so every start is a
late one. It decides nothing against a payer on incomplete information:

- Until it has read the tee to its end, it holds the gate's state.
- A period waits for its own meter by the payee's rules, until the meter has
  read past the period's end. After one hold without progress, or 8 in all,
  a payee closes it with what there is, as it has to bill. The agent bills
  nothing: it throttles the payer, as with a silent meter, and waits on.
- A meter with something new at every poll is past a period only once it reads
  records of the next. So the agent takes up its own count one period behind;
  the use of that period counts as the payee reported it until its own record
  comes.
- While it waits for its meter it goes by the payee's signed account: the
  settled floor, and the use the payee reported since. A payer this does not
  fund lapses. So the wait is not kept over restarts, and restarts put off
  nothing that the payee has reported (`TestAgentRestartsPutOffNothing`).
- After that it goes on holding while the payer's last commitment is over a
  summary the payee has collected, which the agent cannot verify, or while
  it cannot read the tee to its end. What it does know may still fund the
  payer.
- The hold is bounded as for any stale input: one period, then
  `stale_windows` credit windows, counted from the agent's start or from the
  last time it was up to date. Then the payer is throttled. It is never
  dropped for the agent's backlog (`TestLateAgentHoldIsBounded`).
- Legs settled over collected summaries are taken from the payer's signed
  envelopes and the payee's signed `LEG_SETTLED` and leg descriptors.
- Its own meter may lack earlier use. On joining, the agent counts as owed
  at least what both parties reconciled and what the payee reported
  since, and adds what it meters itself from there. History its meter
  source delivers later replaces that, and is not taken as the use of one
  period.
- A record its meter loses counts once, when a later cumulative reading makes
  up for it, in however many steps the agent closes those periods
  (`TestAgentLostRecords`). Two limits stay. On a path with loss, lost records
  can cost the payer part of what the gate had forgiven. And over a price
  change, an agent that ran through the loss can rate some of that use at the
  other price.
- One case stays open. Without that history the agent cannot see use carried
  before it joined that the payer has not reported yet. Until that use is
  reported and reconciled, the agent's owed is too low by it, and its gate
  can be funded while the payee's is not. The payee's own gate, which
  metered that use, is right.

**The funded-state feed** serves `GET /v1/funded`,
`GET /v1/funded?payer=<key>` (strict key gate) and
`GET /v1/funded?subject=<id>`, and writes an atomic JSON file. Subject
states are `funded`, `throttled` or `dropped`. gateway-v1 subjects appear
under `publishers`, others under `subjects`, plus `payers` and `channels`
([seams.md](seams.md#the-funded-state-feed-for-bgateway-routers-and-a-1bsv-listener)).
Golden file: `internal/enforce/testdata/feed-v1.json`.

- A channel joins the feed with its first funded leg (a net-settle half
  when its contract is accepted). Before that its gate neither lapses nor
  escalates, and it names no subject.
- A payer's entry is the most restrictive of its open channels (closed
  channels count only when all are closed, so a replacement channel shows
  through).
- A subject is the most permissive of its payer's channels and the most
  restrictive across payers, so no second payer can lift an owner's
  throttle or drop.

A payee that cannot save its state accepts no commitment and holds its gate
(stale: held, then throttled) until a save succeeds (`Info.SaveFailing`).
It never counter-signs a refund while it cannot read the chain tip; the
payer resends `CHANNEL_OPEN` until acked.

**Headers that stop (version 5).** While the newest header of the payee's
header source (or the agent's) carries a time more than the contract's
`header_stale_sec` before the station's clock, every control input of the
channel is stale, and the `stale_windows` hold counts from the moment that
began. So headers that stop cannot keep a gate funded without end: the gate
holds, then throttles, and never drops for it. A newer header lifts it.

| Header source | What bflow measures |
| --- | --- |
| One that serves header fields (`chaintracks:`, `bhs:`, `arcade:`, WhatsOnChain) | the time the tip header carries, read and held to its work, as BRC-287 does. A source that keeps feeding old headers is stale although its tip moves |
| A native source (header fields not served), or the local test chain | how long the tip has gone without moving, by the station's own clock. The tip and when it last moved are kept in the state file, so a restart does not reset the measure |

The payee reads its tip at every step, and an agent at every `Follow`, so an
idle channel does not look stale while the chain moves. When a new tip's
header time cannot be read, the last time read stays the measure, so a
failed read never makes a stale source look fresh. A header dated ahead of
the station's clock counts from when the station saw the tip move. Versions
3 and 4 set no such limit.

### Disputes

A dispute is evidence only: like a flag, it moves no payment and no gate.
`enforcement.dispute_window_sec` bounds how long a period stays open to
dispute, under every contract version. How long its evidence is kept is
the operator's, above the specification's floor
([Evidence retention](#evidence-retention-and-collection)).

| Rule | In bflow |
| --- | --- |
| A period's window opens | when the first channel transaction mined after the period's end reaches `confirmation_depth`; when none is ever mined, at `expires_at`. bflow takes the first settlement on file that pays for the period or a later one, which was built after the period ended, from when the station saw it at depth by SPV: the payer records a settlement only then, and the payee, which records one at broadcast, marks it once it is at depth. A settlement broadcast and not yet at depth opens no window, so bflow never opens a window early. A payee state file written before this rule has no depth times: each settlement is checked again at the first step, and its window opens from then. Under `net-settle` bflow takes the first net transaction of the period or a later one, from when the payer half first saw it at depth (`net_settled_at`; the paid half uses its payer half's record) |
| Disputing a period | a dispute is recorded until `dispute_window_sec` after its window opens; after that the period stands as settled and none is recorded |
| What is kept | the contract, every agreement document it names, the signed `CONTRACT_ACCEPT`, both parties' signed `METER_SUMMARY` envelopes of every period not yet collected, its own leaves and every settlement transaction. The state file holds the contract, the signed `CONTRACT_ACCEPT`, the checkpoint reference and the journal since the checkpoint: both signed summaries of every reconciled period not collected, the station's own meter readings since the checkpoint, and the settlements (the payer's with their Atomic BEEF). The agreement documents stay in `-terms-dir`, which the operator keeps |
| For how long | at least until the period is past the floor below, then as long as `-evidence-retain` says. Dispute records stay on file until every period's window has passed (at most 1,024 while a window is open, then the last 16) |

### Evidence retention and collection

The specification sets a floor: no evidence of a period is discarded
until all of these hold. Above it, retention is the operator's.

| Condition | In bflow |
| --- | --- |
| The dispute window has passed | as above |
| The settling transaction is buried | the first settlement on file at depth that pays for the period or a later one; under `net-settle`, the mined net transaction of the first final period from it on. A period with none (a carried change, a write-off, no later payment) is past this condition at `expires_at` plus the dispute window. Checked by SPV against the station's own headers at `confirmation_depth` + `-reorg-margin` (default and least 6) + the retention's blocks, at every collection: a chain whose blocks are slow only delays it, whatever the clock says, and a reorganization that removed the transaction fails it until it is buried again |
| Nothing depends on it | no re-anchor, refund, settlement or owed return on its way; no prepaid credit of a settlement at or before it still owed; no flag or dispute citing it while any period it cites is in its window (or it is the last reconciled); under `net-settle`, no try of it not final or watched for a late mine (an earlier try is watched until it is ended, below), no proof waiting in the paid half's inbox, no try of the peer's it credited not yet buried, no open credit from it on (written-off dust is closed), no credit return not yet announced. A paid half collects only what its payer half, which holds the ledger, found past the floor, and never at or after a proof in its own inbox |
| Recent periods | the last 4 reconciled periods are never collected: commitments re-issue them |

`-evidence-retain` is `0` (collect at the floor, the default), a block
count (`144b`: that much deeper burial), a duration (`720h`, `30d`: that
long after the dispute window closed) or `forever` (nothing is
collected). The collector runs every `-evidence-collect-every` (default
1 h) and collects at most 256 periods a run, the longest run of periods
from the last checkpoint that are past the floor plus the retention:

1. It writes a checkpoint in `<state>.pages/`, named by the SHA-256 of
   its bytes: a head (channel, role, the last period collected, the body's
   SHA-256) signed by the station's identity key under the domain
   `bflow-ckpt-v1`, and the body: the reconciler's state after the last
   collected period, the meter's state now, each collected period's
   reconciled hash, usage root and floor, the summary hash each of its
   settlements' payloads names (by seq), and the net ledger's base and
   credit counts.
2. It saves the state naming the checkpoint, without the journal's meter
   entries and the collected periods' reconciliations, and without its own
   summaries of those periods.
3. A payee rewrites its tee: each collected period's `METER_SUMMARY`
   record becomes a `gone` record that keeps its number, and the last of
   them carry `ckpt` records: the reconciler's state, signed by the payee
   under the same domain, in parts of at most 4 MiB.
4. It removes every file in `<state>.pages/` the saved state does not name.

A crash or a failed save before step 2 leaves the old state, which
restores as before, and the tee whole; the new checkpoint is a file nothing
names, removed at the next restore or collection, as is anything a crash
leaves after step 2. A tee not yet compacted holds more than the
checkpoint, never less. A restore checks
the checkpoint's hash and signature, loads the reconciler and the meter
from it and replays the rest of the journal. The audit verifies the
checkpoint's signature under the role's key, reconciles the remaining
periods again from their signed summaries starting from it, reports
`collected_through`, and checks a settlement of a collected period
against the checkpoint's usage root, summary hash and floor (marked
`collected`). An
agent reading the tee takes the reconciler from the `ckpt` records when
its summaries are gone.

## Custody and treasury

Keys are `keys.LocalDeriver` over a key file, or a test-chain key label
(`-lab-key`). `bflow-claim` is the one treasury act built. Not built: key
hierarchy, hot caps, claim batching, sweeps, governance through BRC-100
wallets, edge authentication to the signer. `keys.Deriver` and
`lane.Signer` are the seams.

## Accounting integration

Not built ([seams.md](seams.md)): settlement posting, unearned revenue,
drift monitors. Stations record each settlement (leg, seq, txid,
cumulative, output 0, period covered, summary hash) for such posting.

## Security considerations

| Threat | Where bflow handles it |
| --- | --- |
| Non-payment | Payment leads service; the gate lapses when commitments stop covering delivery. |
| Delivery fraud | Two-sided metering; the lower cumulative settles. |
| Replay | BRC-103 nonces per session (plain: an envelope nonce window); `lane_seq` and freshness on every envelope; rising commitment seq; `contract_hash + seq` in every payload. |
| Channel-open floods | One unfunded leg per channel; channel ids unique per payer; limits on stations and unfunded contracts, which expire; unfunded channels stay off the feed. `min_deposit`, `max_channels` and full admission control are seams. |
| Subject squatting | A held subject is refused to another payer; gateway-v1 subjects must be the payer's key; the feed merges subjects most restrictive across payers. Ownership records are the broker seam. |
| Re-wrapped commitments | On BRC-103 the sender must be the proven session peer and the contract's counterparty. In both modes the sender must be the payer, a resend needs a valid envelope signature, and `lane_seq` jumps are limited. |
| Invalid-commitment floods | Cheap checks first; only refusals whose envelope verifies touch the channel's ban budget; others close the connection after its budget. |
| Settlement double spend | SPV to `confirmation_depth` on both sides; the test chain refuses double spends. |
| Metering manipulation | Tolerance flags; signed summaries and Merkle proofs as evidence. |
| Key compromise | Per-period BRC-42 keys; identity keys never on chain. |
| Refund mined in place of a settlement | Given up only on proof; the leg ends at its base, or the loss is recorded on both sides ([A settlement that can never be mined](#a-settlement-that-can-never-be-mined)). |
| Payee disappears | Counter-signed refund; the payer refunds a matured leg. |
| Payer disappears | The refund-safety trigger settles before the refund matures; `bflow-claim` settles at once. Both pay the floor and return the credit. |
| Re-anchor abandoned | The payee signs first and keeps its best commitment; the payer releases its signature only with the refund in hand and its copy on chain; either side times out to an ordinary settlement; no output gets two refunds. |
| Re-anchor signed twice by the payee | Not closed. The payer broadcasts first, caps the remainder, keeps the evidence and stops paying ([What a re-anchor puts at risk](#what-a-re-anchor-puts-at-risk)). |
| Re-anchor with wrong amounts, keys, lock time or seq | Both sides rebuild from the contract and their own state; a signature over anything else fails. |
| Parser attacks | Every wire and file input is size-limited before allocation: frames, envelopes, bodies, descriptors, tee responses, faucet traffic, state, key and schedule files. |
| Non-canonical keys | The strict gate (bcommon `guard.ParsePubKey` behind `keys.ParsePubKey`) runs before go-sdk on envelope senders, contract identities, descriptor keys, feed queries and the agent's pinned key. |

## Persistence

The core packages keep state in memory only. So a station journals every
call that changes them, with the clock and chain tip they read. On restart
it replays the journal into fresh cores, then loads its snapshot: lane
counters, replay window, gate, pending messages, trigger seeds,
settlements, and any re-anchor in progress.

- The state file is rewritten atomically after every step and message. An
  accepted commitment is answered only once on disk.
- SPV checks are journaled with the chain's answers (tip and confirmed
  Merkle roots) and replay against them, so a station restarts during a
  chain outage. Older entries re-verify live; a failure there is `ErrRetry`
  (keep the file), never `ErrState`.
- A payee server restores each channel separately. One that fails is
  logged, kept on disk, held on its saved gate, refused to new proposals
  and retried (`Server.Failed`, `Server.Sweep`).

**The tee log.** The verify-only agent keeps no state; it rebuilds from the
tee. The tee is an append-only file beside the payee's state file
(`<channel>.json.tee`, one record per line), synced before the state file
is written, so the state never names a record the tee lacks. The state
records how many records it covers, and only those are served. A restore
cuts the log to that count, dropping records flushed before a crash and
any torn tail, so no served record is lost or renumbered. A
state without its log, or with a short log, is refused. Each record carries
the payee's chain tip, so an agent judges refund windows as the payee did.
An agent that finds records missing reports `ErrTeeGap` and holds its gate
(stale, then throttled, never dropped).

## Limits of this implementation

| Area | bflow today | Left to a deployment |
| --- | --- | --- |
| Bound-mode lane | Ends at the payee key holder; the agent follows the signed tee. | The agent ends the lane; a signing service signs the payee's messages. |
| Contract | Only the payer proposes. Segment appends are implemented in `core/contract` and `internal/reconcile`, but stations do not run a mid-channel segment round. | Renegotiation. |
| Rate schedule | A local `bflow-rates-v1` file pinned by SHA-256. | An operator's rating catalog. |
| Deposits | A fixed amount per leg (`Policy.DepositSat`), a new one for every leg. | Treasury sizing ([seams.md](seams.md)). |
| Admission | Example limits (`station.Limits`). | Full admission control. |
| `LEG_SETTLED` | Carries no BEEF; the payer fetches it. | - |
| Chain | The test chain or `realchain.Chain`, polled each step. | The fabric-native ingress lane (the `Chain` seam). |
| Actuation | Shown only by the simulation's stand-in for the listener: a throttled payer's next period arrives at the feed's token-bucket rate. | The listener admission input and the broker's suspend primitive. |
| Meter | At most 65,536 keys per channel (64 pages of 1,024 leaves), never retired. No eBPF/XDP meter. | Folding excess keys into one leaf; retiring idle keys. |
| Persistence | The journal is bounded by evidence collection for meter and reconcile entries; channel entries (commitments, legs) still grow with the channel (limit 256 MiB), and the file is rewritten whole each step. A meter keeps 64 periods of folded volume for late off marks, so its checkpoint grows for the first 64 periods. | Compacting channel entries, replication and HA. |
| Net settlement | Runs on the local test chain and on a real chain. No deposit on either half. A peer that alternates low and full reports floats about one period ([What a peer can float](#what-a-peer-can-float)). | Deposits as security for a net; replacing a neighbor's channel in place. |

## The simulation's invariants

| Scenario | Checks |
| --- | --- |
| Contract and funding | propose, reject with counter, accept; refund signed before funding; the opening commitment is pure prepaid credit |
| Restart | both stations restart from their state files mid-run and carry on |
| Metering | the same summary hash on both sides every period; flags exactly on out-of-tolerance periods; one dispute after three; funded while the payer reads low within tolerance |
| Enforcement | a lapse throttles delivery and a top-up restores it |
| Settlement | jittered triggers with leg rolls, each settlement verified; the MCH payload mined; a leaf proven to an auditor; a tampered leaf refused |
| Agent | agrees with the payee every period; holds then throttles in a control outage, and recovers |
| Close | seq 0xFFFFFFFF to the derived close key; no output key reused; the cumulative conserved; the gate closed; the agent verifies the close |
| Second channel | the refund path |
| Third channel | two re-anchors with one wallet call and the deposit conserved; an abandoned leg claimed once; a keyless audit; a leaf proven against a re-anchor |
| Sovereign link | agreed net summary every period; halves funded; identical net transactions to fresh keys, proven to both; closed once the close period is reconciled and paid; net payments plus any final change written off sum to the reconciled difference |
