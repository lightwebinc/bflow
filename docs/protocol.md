# The Pay-Per-Flow protocol

**Pay-Per-Flow** is a way to pay for metered network service on BSV. Both
sides of a link meter the service on their own, sign what they counted, and
reconcile: the lower of the two counts is what settles. The payer pays ahead
with cumulative signed commitments in a bilateral payment channel, and the
channel settles on chain in a transaction whose payment output is a
spendable token committing to the Merkle root of the usage it pays for.

This document is the protocol as bflow builds it: every message, rule and
byte layout below is in the code, with the package that holds it. Where the
proof of concept simplifies, it says so (**PoC simplification**).

Proof of concept means: the mechanism is proved end to end on a synthetic lab
chain over loopback, and the places where a commercial implementation adds
value are named, not built ([seams.md](seams.md)). bflow picks no prices and
no commercial terms. Every rate, deposit, fee, cap and throttle in code,
fixtures and the simulation is a labeled example.

## Pay-Per-Flow in brief

| Step | What happens |
| --- | --- |
| Contract | The payer proposes a canonical JSON contract: parties, a pinned rate schedule, the period, the prepay cap, tolerances and enforcement terms. The payee accepts, rejects or counters. |
| Channel | The payer funds a 2-of-2 deposit (a **leg**) only once the payee has counter-signed a time-locked refund of it. |
| Pay ahead | Before any service, the payer signs a first commitment of prepaid credit. Each later commitment is cumulative: the reconciled usage so far, rated, plus bounded headroom. |
| Meter | Each period both sides sign a `METER_SUMMARY` of their own meter: usage leaves in an RFC 6962 Merkle tree. Both reconcile the two summaries the same way; the lower cumulative settles. |
| Gate | The payee admits traffic while the best commitment covers what its own meter says is owed plus a lookahead; otherwise it throttles or drops, and a verified commitment restores service at once. |
| Settle | On a trigger the payee completes a commitment and broadcasts it. Output 0 pays the payee and carries the 104-byte `MCH` payload: contract hash, seq, usage root and summary hash. Unused credit goes back to the payer. |
| Prove | Anyone holding the contract can check one usage leaf against the root in a mined settlement, without the rest of the usage. |

Two modes share one settlement core. In **bound** mode a consumer pays a
network operator for delivery and a verify-only agent at the edge gates the
flow. In **sovereign** mode two stations on a link each pay for what they
receive, and can net the two directions into one payment per period.

## How to see it work

```sh
make test-race                        # every package, race detector on
go run ./cmd/bflow-sim                # the end-to-end run; exits non-zero on any failed invariant
go run ./cmd/bflow-sim -v             # the same with every station event
go run -tags bdk ./cmd/bflow-sim -sig-backend native   # with the native signature backend
```

The simulation runs in one process over loopback: a lab chain with its HTTP
API and faucet, a payee server, a payer station, a verify-only agent, the
funded-state feed over HTTP, then a second channel for the refund path, a
third for cooperative re-anchor, claim and audit, and a net-settling
sovereign link. It checks 39 invariants (listed at the end) and prints a
per-period table.

The daemons run the same code as separate processes on loopback:
`bflow-sim chain` (lab chain and faucet), `bflow-payee`, `bflow-payer`,
`bflow-agent`, with `bflow-sim contract` printing an example proposal
([examples.md](examples.md)).

## Package map

| Package | Role | Sections below |
| --- | --- | --- |
| `core/canon` | canonical JSON, strict guarded parser, hashes | [Contract](#contract) |
| `core/keys` | strict key gate, BRC-42/43 key ids, lane and descriptor signatures | [Identity and session](#identity-and-session), [Payment addresses](#payment-addresses) |
| `core/contract` | contract v3 and v4, propose/accept/reject, segments | [Contract](#contract) |
| `internal/leaf`, `internal/summary` | leaves, Merkle trees, proofs, summaries, rating | [Usage summary](#usage-summary-and-merkle-tree), [Metering](#metering) |
| `internal/meter` | meter adapters: usage records and the usage tee, bgateway taps, synthetic flow5 | [Metering](#metering) |
| `internal/reconcile` | two-sided reconciliation on cumulatives | [Metering](#metering) |
| `internal/channel` | 2-of-2 legs, refunds, commitments, re-anchors, credit refunds, close | [Channels](#channels), [Commitments](#commitments), [Close](#close) |
| `internal/settle` | commitment token and `MCH` payload, triggers, SPV, net transactions | [Settlement engine](#settlement-engine) |
| `internal/lane` | framing, signed envelopes, replay window, loopback connections, BRC-103 sessions, descriptors | [Identity and session](#identity-and-session) |
| `internal/enforce` | funded predicate, gate, escalator seam, funded-state feed | [Enforcement](#enforcement) |
| `internal/station` | payer and payee stations, payee server, verify-only agent, sovereign pairing, multi-channel host, claim, audit, state files | [Modes and architecture](#modes-and-architecture), [Persistence](#persistence) |
| `internal/sweep` | collecting commitment tokens | [Transaction structure](#transaction-structure) |
| `internal/labchain`, `internal/realchain` | the synthetic lab chain; the fit to a real chain | [Broadcast and proofs](#broadcast-and-proofs) |
| `rxmeter` | a consumer's own receive counter ([rxmeter/README.md](../rxmeter/README.md)) | [Metering](#metering) |
| `cmd/bflow-payer`, `cmd/bflow-payee`, `cmd/bflow-agent`, `cmd/bflow-station` | the daemons | |
| `cmd/bflow-claim`, `cmd/bflow-audit`, `cmd/bflow-sweep`, `cmd/bflow-rxmeter` | operator tools and the receive-counter relay | |
| `cmd/bflow-sim` | the end-to-end simulation, the lab chain server, example contracts | |

`core/canon`, `core/keys`, `core/contract` and `rxmeter` are importable;
the rest lives under `internal/`.

## Overview and the two modes

One set of packages serves both modes; the contract's `arrangement.mode`,
`leaf_schema` and `subjects` select the behavior.
`internal/station.Station` is one side of one channel in either mode.

## Design principles

| Principle | How bflow holds it |
| --- | --- |
| 1. Payment leads service | The first commitment (seq 1) is sent before any service, over the empty summary, and is pure prepaid credit: the whole `prepay_cap_sat` by default. Every later commitment is the rated reconciled floor plus headroom within `prepay_cap_sat`. The gate compares the best commitment with the payee's own meter plus lookahead. |
| 2. Two-sided metering is delivery proof | Each side meters on its own adapter, signs a `METER_SUMMARY`, and both reconcile identically (`internal/reconcile`): the lower cumulative settles, divergence beyond tolerance is flagged, persistent divergence raises a dispute with both signed summaries and Merkle proofs. |
| 3. The settlement layer is unit-blind | `COMMITMENT` carries cumulative satoshis and a summary hash only; units live in leaves and dims, rates in the pinned schedule. |
| 4. One admission authority | In bound mode the gate is exported state (the feed). The broker suspend path is the named `enforce.Escalator` seam; the listener admission input is a network question (seams.md). |
| 5. Edges hold no value | `bflow-agent` verifies with public keys only: the payer's identity from the contract, the pinned payee identity, and leg and settlement keys from payee-signed descriptors. A test asserts no agent field can hold a key and its channel core cannot counter-sign. |
| 6. Adopt, don't reinvent | go-sdk v1.7.11 for transactions, scripts, BRC-42, BEEF, SPV; the native libsecp256k1 backend through go-sdk's `transaction/bdk`; bcommon v0.69.0 for RFC 6962 roots (`commit`), the anyone-counterparty derivation (`pushdrop`) and a real chain's header source, broadcaster, chain view and wallet; payments verify through go-sdk's `spv.Verify` ([seams.md](seams.md#bcommon)). Every externally supplied key passes the strict gate first (bcommon `guard.ParsePubKey`; go-sdk up to v1.7.6 accepted a compressed key with x >= p, and the gate does not depend on the SDK refusing it). go-wallet-toolbox is a seam, not used; a broadcaster with the ARC interface is used through bcommon on a real chain. |

## Terminology

| Term | Meaning |
| --- | --- |
| channel | one payer paying one payee under one contract (a **half-channel** when the link pays both ways) |
| leg | one funded 2-of-2 output of a channel; a channel rolls through legs because a settlement spends its leg |
| commitment | the payer's signature on a transaction that pays the payee a cumulative amount from the leg |
| period | the contract's `interval_sec`; each side closes and signs one meter summary per period |
| settled floor | the latest reconciled summary, rated: what has been used, by the lower count |
| headroom, prepaid credit | what a commitment holds above the settled floor |
| station | one side of one channel |
| tee | the payee key holder's read-only stream of signed records that a verify-only agent follows |
| gate | the payee's (or agent's) decision to admit, throttle or drop the payer's traffic |

## Modes and architecture

### Bound mode

Bound mode has three roles: a verify-only agent at the edge, a channel
service, and a treasury that holds the payee's keys. In bflow:

- `bflow-payee` (station package `Server`) is the operator side: it
  terminates the payment lane, accepts contracts, counter-signs refunds,
  checks funding, verifies commitments, reconciles, gates, settles. It holds
  the payee key, so it plays both the channel service and the key holder
  (the claim and treasury stand-in).
- `bflow-agent` is the verify-only edge agent: its own meter, its own
  reconciliation of the two signed summary streams, its own gate and feed,
  no private key.
- **PoC simplification.** In production the agent would terminate the
  payment lane itself and have a signing service sign the payee's
  messages, so the edge still holds no key. That service is not built, so
  here the lane terminates at the key holder
  and the agent follows it through the tee (`GET /v1/tee`). Every tee
  record is signed by the payer or the pinned payee, so the tee needs no
  trust; only the transport of the agent's input differs.
- The agent's gate treats an unreadable tee as a stale control input (fail
  functional, below).

### Sovereign mode

Two stations, identical software, both directions metered by both parties
(`station.Sovereign`: each station is the payer of the half-channel for the
carriage it receives and the payee of the other). Each station's own wallet
funds its deposits.

A sovereign link settles by either discipline. With `prepay` (contract v3
or v4) each half-channel funds its own legs and settles them as in bound
mode. With `net-settle` (contract v4 only, sovereign only) the stations pay
one net transaction per period from the net payer (see
[Net settlement](#net-settlement-sovereign)). A bound contract with
`net-settle` is refused by the contract check and by the verify-only agent.

**Net-settle half-channels hold no deposit.** bflow does not fund them and
they carry no commitments: a payee keeps every commitment it accepted, and
each stays spendable while the funding output is unspent, so commitments
for the gross amounts next to net payments made outside the channel would
let a payee take from the deposit what the net transactions already paid.
Net-settle is therefore a bounded-window discipline for genuinely
two-way value between parties that extend each other limited trust: fewer
transactions, a bounded exposure both ways. What bounds each station's
exposure as a payee:

- the peer's use it carries from the end of the last period the peer paid
  until its own header tip is `settle_blocks * (1 + stale_windows)` blocks
  further on, throttled from `settle_blocks` blocks, lapsed after. That
  holds for a period recorded and unpaid and, fail closed, for one not
  recorded at all once the meter is closed through it, whatever keeps it
  unrecorded (the peer's summary missing, this side's own summary
  unbuildable, anything else). Nothing is late while its tip does not
  move: a stalled header source carries the peer on;
- what the peer under-reports within `reconciliation_tolerance_bp` of the
  station's own meter, for good (the lower meter sets what is settled, so
  the tolerance is given away); and beyond it, the peer's use until the
  shortfall has stood the same distance from the tip it was first seen
  at: throttled `settle_blocks` blocks on, lapsed
  `settle_blocks * (1 + stale_windows)` blocks on;
- a change below `minimum_settlement_sat` carried forward (at most the
  minimum less one satoshi).

A header source that is behind shortens these distances, and the period
must be long against the block time. A period counts as paid only once the
payee holds the net transaction with a Merkle proof that checks against its
own headers; it is final once buried 6 blocks. A link that wants a deposit
both ways uses `prepay`. The sovereign meter is synthetic flow5-v1
(`meter.Flow5Synth`) or a bgateway site gateway's link meter
(`-meter flow5-tap:<url>`); an eBPF/XDP meter is not built.

Both halves of a sovereign link must share their period terms:
`interval_sec`, `effective_from`, `expires_at`, `lookahead_periods`,
`stale_windows`, `settle_blocks`, `confirmation_depth`,
`minimum_settlement_sat` and the discipline. `Sovereign.Check` refuses a
pair that does not. A sovereign station refuses `-session plain`: the
BRC-103 session is what binds each lane to the peer's identity.

## Identity and session

Every message is signed by the sender's identity key, whatever the
transport, so a signed message is evidence on its own. On top of that the
lane runs a BRC-103 mutual-authentication session by default.

The lane (`internal/lane`):

- Frames: 4-byte big-endian length, bound checked before allocation
  (default 1 MiB).
- Envelope: canonical JSON `{body, channel_id, lane_seq, nonce, sender, sig,
  ts, type, v}`, signed by the sender's identity under `[2, "metered channel"]`,
  key id `"<channel_id> lane"`, counterparty anyone, over
  SHA-256(`"channel-lane-v1"` || canonical envelope without sig). Verifiable
  from the identity key alone, so signed summaries and contract signatures
  are dispute evidence.
- Session: BRC-103 mutual authentication by default (`brc103`), or the
  bare lane (`plain`); both ends choose the same mode
  ([configuration.md](configuration.md), `-session`). On `brc103` each
  frame is one BRC-103 `AuthMessage` in go-sdk's JSON form, and each
  envelope is the payload of a `general` message, unchanged and still
  signed. go-sdk's `auth.Peer` runs the handshake, signs and verifies every
  message, and claims every message nonce once per session. bflow adds:
  - the dialer (the payer) names the contract's payee key, and a handshake
    answered by any other key fails before anything is sent;
  - a BRC-103 initial request is unsigned, so the listener (the payee)
    treats the dialer's key as a claim until the dialer's first general
    message verifies under it; until then the listener reports no peer key
    and sends nothing;
  - every identity key on the wire passes the strict key gate before
    go-sdk parses it;
  - an envelope whose `sender` is not the session's peer key is refused
    by the lane and never reaches the station; the station also refuses a
    session whose peer key is not the contract's counterparty, a backstop
    the lane's checks already cover today;
  - certificates are carried, not required: none are asked of a peer, and
    a peer that asks once the session is up is answered with the
    configured set (empty by default); a certificate request that reaches
    the dialer before the handshake completes fails the handshake;
  - handshake frames are bound to 4 KiB plus the size of the configured
    certificates, so a large frame from a peer that has not yet
    authenticated is refused before it is read; once the session is up the
    bound is four times the envelope bound plus 4 KiB (go-sdk writes a
    payload as a JSON array of numbers), or the certificate response size
    if that is larger.
- Replay: `lane_seq` from 1 to 2^53-1 (so every JSON implementation signs
  the same bytes), strictly increasing per (channel, sender) by at most
  2^20 per envelope, advanced only once the envelope signature verified
  (for a `COMMITMENT`, once payer_sig verified on that same message); and a
  freshness window on `ts` (default 5 minutes). On a BRC-103 session the
  session's message nonces stop a replayed message; on the plain lane a
  bounded window of 1,024 envelope nonces per (channel, sender) does. An
  envelope replayed on a later session is still refused by `lane_seq`. The
  window is persisted with the station.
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
  another payer's open channel holds (`subject_held`), when a gateway-v1 subject
  is not the payer's own key (`subject_not_payer`), or past the server's
  bounds on stations and unfunded contracts, per server, per payer and per
  connection (`station.Limits`); an accepted contract whose first leg is
  not funded within `UnfundedTTL` is expired with its state file. The
  pre-contract replay window evicts its oldest entry when full. These are
  PoC bounds with labeled values; admission control proper is a seam.

**Session.** BRC-103 runs over the lane's own frames on a loopback TCP
connection, one `AuthMessage` per frame. BRC-104 (BRC-103 over HTTP) is not
used: the lane is one long-lived connection, not requests. The `plain` mode
stays for bound mode, where the consumer's tunnel is the session, and for
tests that put forged envelopes in front of the station's own checks. The
envelope's `nonce` member stays in the signed envelope in both modes, so
the envelope format does not depend on the session. The `ts` member and its
freshness window make replay protection cover seq, nonce and freshness.
Lane framing, `ts` and message names are not frozen; the signature triple
is.

**Message set.** All bodies are canonical JSON inside the signed envelope.

| Group | Messages |
| --- | --- |
| Contract | `CONTRACT_PROPOSE`, `CONTRACT_ACCEPT`, `CONTRACT_REJECT` |
| Legs | `CHANNEL_OPEN`, `CHANNEL_OPEN_ACK`, `CHANNEL_FUNDED` |
| Metering and payment | `METER_SUMMARY`, `COMMITMENT`, `COMMITMENT_RESULT` |
| Settlement | `SETTLE_INTENT`, `LEG_SETTLED`, `CREDIT_RETURNED`, `CLOSE` |
| Cooperative re-anchor | `REANCHOR_PROPOSE`, `REANCHOR_SIGNED`, `REANCHOR_COMPLETE` (fields under [Cooperative re-anchor](#cooperative-re-anchor)) |
| Net settlement | `NET_SETTLEMENT` (Atomic BEEF of at most 64 KiB), `NET_ACK`, `NET_REFUSED` (a reason of at most 256 bytes) (under [Net settlement](#net-settlement-sovereign)) |

The tee also serves two payee-signed descriptor documents, which are not
lane messages: `LEG_DESCRIPTOR` and `KEY_WINDOW` (see
[Payment addresses](#payment-addresses)).

On a net-settle half-channel a `CLOSE` with `final_period` is a close
notice ([Net settlement](#net-settlement-sovereign)). `LEG_SETTLED` carries
the txid; the payer fetches the Atomic BEEF from its own chain source and
SPV-verifies it (PoC simplification: the body carries no BEEF). When the
payee returned unused
prepaid credit with the settlement, `LEG_SETTLED` also names the credit
refund (`refund_txid`, `refund_sat`, see
[Prepaid credit](#prepaid-credit)). `CREDIT_RETURNED` (`leg`, `n`,
`refund_txid`, `refund_sat`) names the n-th later return of credit recorded
as owed on a settled leg (under [Prepaid credit](#prepaid-credit)); the
payee sends it only once that return is mined to `confirmation_depth`, and
again whenever the payer reconnects; like `LEG_SETTLED` it carries no
BEEF. `late: true` says the return was mined only after the payee
counter-signed the next leg on the old base: neither side moves its net,
and the amount is deducted from the next credit due (below).
`LEG_SETTLED` names what a settlement took off its credit refund for late
returns (`late_sat`, informational).

## Contract

The contract is one canonical JSON document (`core/contract`); its
SHA-256 is the contract hash every settlement carries. Top-level members:
`arrangement` (mode, discipline, leaf schema, metered and billed
directions, subjects), `channel_id`, `effective_from`, `expires_at`,
`parties` (payer and payee identity keys and roles), `pricing` (the pinned
`rate_schedule_ref`, rounding, `minimum_settlement_sat`), `segments`
(forward-only price changes), `settlement` (period, jitter, lookahead,
tolerance, thresholds, `prepay_cap_sat`, `confirmation_depth`),
`enforcement` (lapse and delinquency actions) and `version`. An example is
[testdata/contract/contract-v3.json](../testdata/contract/contract-v3.json).

| Version | Adds |
| --- | --- |
| 3 | the base document bflow accepts |
| 4 | `enforcement.stale_windows` (required, 1 to 4), `enforcement.settle_blocks` (optional, 1 to 144, default 6), and `arrangement.discipline: net-settle` (sovereign only) |

Unknown keys are refused, so a version 3 document carrying a version 4 key
is refused. Exchange: `CONTRACT_PROPOSE {contract}`
signed by the payer; the payee checks it names this payee, that the channel
id is new with this payer (`channel.Registry`), that it holds the pinned rate
schedule, and its own policy; it answers `CONTRACT_ACCEPT {contract_hash}` or
`CONTRACT_REJECT {contract_hash, reason, counter?}`. A payer takes a
counter-proposal only if it keeps the channel, parties and arrangement, the
payer holds every schedule it pins, and its pricing, segments and
enforcement equal the proposal's, unless the payer's operator lists rate
schedules it agrees to switch to (`-accept-counter-schedule`). It then
proposes the counter. The simulation exercises reject, counter and accept.

**No `operator_output`.** The close pays the payee's derived
`"<channel_id> close"` key (addresses are never reused), so the contract
names no payee output. A contract carrying `parties.payee.operator_output`
or `parties.payer.operator_output`, in a contract file, a
`CONTRACT_PROPOSE` or a reject's counter, is refused with a message naming
the key.

**PoC simplification.** Only the payer proposes. Segment appends
(renegotiation) are implemented in `core/contract` and `internal/reconcile`
but the stations do not drive a mid-channel segment round.

**PoC simplification.** The rate schedule is a local `bflow-rates-v1` file
pinned by its SHA-256, a lab stand-in for an operator's rating catalog.

## Channels

### Funding and refund

The order: the payer builds the funding transaction and the
refund, `CHANNEL_OPEN` carries the unsigned refund and the payer's signature,
the payee checks the refund's shape, lock time, sequence, destination and fee
and answers `CHANNEL_OPEN_ACK` with its signature, and only then does the
payer release and broadcast the funding. The payer then sends
`CHANNEL_FUNDED` with Atomic BEEF, which the payee SPV-verifies to
`confirmation_depth` before counting any commitment. The
simulation asserts the refund signature verified before the funding
broadcast.

**A stale open is replaced.** An open whose refund lock time comes
within the payee's minimum refund window of the tip before the payer holds
the payee's signature (the payer away, or the payee unreachable, that long)
can never be funded, and no other leg opens beside it. The payer replaces
it: the same leg number, the same wallet inputs (so at most one of the two
fundings can ever be mined), a funding `nLockTime` of the current tip (so
the funding output differs: the payee never counter-signs two refunds of
one output) and a fresh refund lock time. Nothing of the old leg is on
chain: its funding is held until the payee's refund signature verifies. A
payee that counter-signed the old open, its answer lost, takes the
replacement only once it would refuse the old open itself, and never while
funding evidence for the leg waits for depth; the old output stays on its
list of outputs it has counter-signed a refund of.

**PoC simplification.** Deposits are a fixed example per leg
(`Policy.DepositSat`); a commercial treasury would size them
([seams.md](seams.md)). Miner fees come out of the deposit
(`settle_fee_sat`). The lab wallet mints one faucet coin per leg.

### Legs

A Spillman commitment spends the funding output, so a settlement ends its
leg. The payee's trigger sends `SETTLE_INTENT`, the payer
opens leg k+1, and once k+1 is funded to depth the payee freezes leg k at
its best, completes and broadcasts it, and sends `LEG_SETTLED`. A roll
settles at the best so that the payer's move below costs it nothing; the
credit above the settled floor carries on as leg k+1's base, where the next
commitments count it, and the close returns what is left of it
([Prepaid credit](#prepaid-credit)). Service
does not blink: leg k keeps counting until k+1 is confirmed, and the payer
moves to k+1 without waiting for the settlement to be mined (below). The
payer also opens k+1 early when leg k nears its deposit. Rolling legs suit
a chain that confirms on demand: every settlement waits for a new funding
transaction to confirm. A payer started with `-reanchor` continues the
channel with a cooperative re-anchor instead (below), and
rolls a leg only when a re-anchor is not taken or not worth its fee.

**The payer's move to leg k+1.** From the moment the payee settles leg k it
counts nothing more on it (`leg_frozen`), so a payer that kept signing on
leg k until the settlement was mined would pay nothing for a block or more,
and its sender would run out of prepaid credit. The payer therefore moves on
the payee's `LEG_SETTLED` itself, before the settlement is on chain, when
all of this holds:

- leg k+1 is funded to `confirmation_depth` and the payer holds its refund;
- `LEG_SETTLED` names the last commitment the payer signed on leg k.

Leg k+1 then starts from that commitment's cumulative, the same base the
payee uses. The move cannot cost the payer anything if the payee's word is
false: the last commitment pays the payee the most any commitment on leg k
pays, so whichever of them is mined, leg k+1 never pays any of it a second
time; and if none is mined, the refund of leg k returns the whole deposit.
The settlement is still verified by SPV to depth when it is mined, and leg k
is settled on the payer's books only then. If what is mined is an older
commitment of leg k than the one named, the payer books leg k as settled by
it once the payee names it and it is proven, with what it paid: the payee
took less on leg k than it could have, and leg k+1 keeps the base its
commitments were signed on. The payer makes no such move while a leg before
leg k is still settled only on the payee's bare word that nothing was
settled on it (`LEG_SETTLED` with seq 0, on a leg the payer had signed on):
what that leg paid is then still open.

Several settlements can wait for depth at once when legs roll faster than
blocks come. The payer keeps one `LEG_SETTLED` per leg, verifies them oldest
leg first, and keeps at most eight.

To keep the second condition true, the payer signs nothing on leg k for a
short time after leg k+1 is funded (`Policy.RollHold`, 5 seconds by default,
no flag): the payee settles leg k as soon as it has verified that funding,
and its `LEG_SETTLED` follows at once. If that message does not come within
the hold, the payer signs on leg k again. A commitment signed on leg k after
the payee settled it is refused, and `LEG_SETTLED` then names an older
commitment than the last one signed: the payer does not move on it and
waits for the settlement on chain, which costs the sender its credit for
that time and the payer nothing.

### Cooperative re-anchor

The settlement of leg k carries the next leg inside itself. Its output 1 is not change to the payer but a new 2-of-2
funding output under leg k+1's keys, holding what is left of the deposit:

```text
input 0 : leg k funding outpoint
out 0   : reanchor_cum - settled_base -> the commitment token: the payee key
          "<channel_id> <seq>" and the MCH payload of the settled commitment
out 1   : deposit - out0 - settle_fee -> bare 2-of-2 of leg k+1's funding keys
```

`reanchor_cum` is the settled floor of the commitment's summary (at least
the base plus the 21 sat close token, at most the commitment's cumulative):
a re-anchor pays what was used, and the commitment's unused credit stays in
output 1, the payer's side of leg k+1, whose base is `reanchor_cum`. Leg
k+1's funding outpoint is `(settlement txid, 1)`. No wallet is asked and
no funding transaction waits for a block: commitments continue on leg k+1 at
once, from the settled cumulative. `seq` and `cumulative_sat` stay
channel-wide.

The order, and who holds what after each step:

| Step | Message | Sender | After it |
| --- | --- | --- | --- |
| 0 | `SETTLE_INTENT {leg}` | payee | The payee has asked to settle leg k. It signs a re-anchor only of a leg it asked to settle. |
| 1 | `REANCHOR_PROPOSE {leg, seq}` | payer | The payer names its latest commitment on leg k and signs nothing more on that leg. Nothing is spendable that was not before. |
| 2 | `REANCHOR_SIGNED {leg, seq, payee_sig}` | payee | The payee has checked that `seq` is the best commitment it holds, rebuilt the re-anchor of it at the settled floor of that commitment's summary, and signed its half. From here it counts no commitment on leg k. The payer can now complete the settlement and broadcast it whenever it likes; the payee still holds the best commitment, which it can complete alone. |
| 3 | `CHANNEL_OPEN {leg k+1, reanchor_of k, funding_txid, funding_vout 1, refund...}` | payer | The payer has verified `payee_sig`, added its own signature and kept the completed settlement to itself. Its txid fixes output 1's outpoint, so it sends the refund of that output for counter-signature, as at open. |
| 4 | `CHANNEL_OPEN_ACK {leg k+1, payee_refund_sig}` | payee | The payee has checked that the refund is for output 1 of a re-anchor it signed and for the amount that output carries, and that its lock time, destination and fee are within the bounds of any leg. It has counter-signed it. It cannot check the txid yet: it does not have the payer's signature. The payer now holds a refund of the remaining deposit, good for the settlement the payer completed. |
| 5 | broadcast | payer | The payer's state file records the release first. Then the payer broadcasts the completed settlement itself. |
| 6 | `REANCHOR_COMPLETE {leg, payer_sig}` | payer | Sent only once the chain has taken the payer's broadcast. The payee verifies the signature, checks that the completed txid is the one whose output 1 it counter-signed the refund of, makes leg k+1 active, broadcasts the settlement too and sends `LEG_SETTLED`. |

The payer never shows its signature on the settlement to the payee before it
holds the continuation refund and its own copy of the settlement is with the
chain. The settlement counts as settled only at `confirmation_depth`: the
payer verifies it by SPV exactly as it verifies any `LEG_SETTLED`, the payee
follows it to the same depth, and the next re-anchor waits for that on both
sides.

Fields, all in canonical JSON bodies inside the signed lane envelope:

| Message | Field | Meaning |
| --- | --- | --- |
| `REANCHOR_PROPOSE` | `leg` | The leg to settle. Must be the leg the payee asked for. |
| | `seq` | The commitment to settle it at: the payer's latest on that leg. Never 0 and never the close. |
| `REANCHOR_SIGNED` | `leg`, `seq` | As proposed. |
| | `payee_sig` | The payee's signature on input 0 of the re-anchor settlement, by its funding key of the leg: bare strict DER with low S, in hex, without the sighash byte (as `payer_sig` in a `COMMITMENT`). |
| `REANCHOR_COMPLETE` | `leg` | The leg settled. |
| | `payer_sig` | The payer's signature on the same input, in the same encoding. |
| `CHANNEL_OPEN` | `reanchor_of` | New member, always written. 0: a funded leg, as before. k: the leg is output 1 of leg k's re-anchor; then `leg` must be k+1 and `funding_vout` 1, or the message is refused when it is decoded. |

`reanchor_of` changes the canonical body of `CHANNEL_OPEN`. A peer built
before this member existed refuses a body that carries it, and this build
refuses a body without it: the two do not open a leg with each other, with
or without a re-anchor.

A re-anchor leg is never announced with `CHANNEL_FUNDED`, and the payee
refuses funding evidence for one: there is no funding transaction to prove.
The payee already knows the output, because it signed the transaction that
makes it. The verify-only agent follows it from the leg descriptor, which
carries the funding outpoint.

What a re-anchor is refused for (payee, before signing): a leg it did not
ask to settle, a `seq` that is not its best on the leg, a leg with no
commitment, a leg with fewer blocks left before its refund lock time than a
new leg is asked for (`MinRefundBlocks`), a successor leg already open, a
re-anchor already under way, a leg whose own re-anchor is not yet on chain
to depth, a settlement that would leave nothing for output 1. Before
counter-signing: a refund that is not for output 1 of the re-anchor it
signed, for exactly the amount that output carries, with a lock time inside
the same bounds as any leg; and a refund of an output it has counter-signed
a refund of before, whatever became of that leg. Before broadcasting: a
payer signature that does not verify, or a completed txid other than the
one the refund was signed for.

When a re-anchor is abandoned before the payer released it, nobody is stuck
and no coin is lost. There is no refusal message: silence is the refusal.

- The payee waits `ReanchorWait` (30 seconds by default) from its signature,
  or until the leg reaches its refund window, whichever is first. It then
  asks its chain view what spent leg k. If that is the re-anchor it signed,
  and both signatures on it verify, the payer broadcast it without sending
  step 6: the payee reads the payer's signature from it and carries on as
  if the message had come. A spender whose signatures do not verify is not
  believed, whatever the chain view says of it.
  Otherwise it completes the best commitment it holds on leg k and
  broadcasts that, the ordinary settlement with the rest paid to the
  payer's change key, and returns what it pays above the settled floor with
  a credit refund ([Prepaid credit](#prepaid-credit)). It takes the best,
  not the smallest commitment above the floor, because the payer may hold
  and broadcast the best itself. Only once the chain has taken the commitment does it
  drop the re-anchor and its leg. If the chain refuses the commitment, the
  payer's broadcast may be under way: the payee keeps the re-anchor and
  looks again at its next step. The chain, not the payee's clock, decides
  which of the two spends ends the leg.
- The payee keeps a record of every funding outpoint whose refund it ever
  counter-signed, dropped legs included, and never counter-signs a second
  refund of the same output. The leg that follows an abandoned re-anchor
  takes the same number and keys, on new coin and so on another outpoint.
- The payer waits the same time, then drops the re-anchor. It signs nothing
  more on leg k. When `LEG_SETTLED` arrives it verifies the settlement and
  funds leg k+1 with new coin, the rolling path. It does not try to
  re-anchor that leg again.
- A payer that released (step 5) cannot give the re-anchor up. It keeps the
  leg as `reanchored` until the chain shows which transaction spent leg k:
  the re-anchor (leg k+1 is real) or the plain commitment (the payee had
  given up first; leg k+1 never existed and the payer funds a new one). If
  the chain does not take its broadcast, it tries again at each step and
  sends no step 6 meanwhile.
- A released re-anchor that is never mined leaves the deposit in leg k: the
  refund of leg k matures and the payer takes the deposit back.
- The payee follows the settlement it completed until it is on chain to
  `confirmation_depth`, and sends it to the chain again meanwhile. If it is
  still not there when leg k's refund window opens, the payee counts no
  commitment on leg k+1 (`leg_refund_window`) until it is: from that height
  the payer's refund of leg k could be mined in its place.
- From step 1 on, every message leaves only once the state it speaks for is
  in the sender's state file, and a settlement is broadcast only once it is
  on file. A
  restart at any step sends the pending message again or gives the
  re-anchor up by the same rules. Replaying the journal rebuilds the same
  transactions and the same txids.

A payer that broadcasts the settlement before step 4 holds no refund of its
output 1. That is the payer's own loss to risk: the payee is paid the same
by either transaction. The payee finds the spender when its wait runs out,
or when the chain refuses its own settlement of the leg. It checks that the
spender pays it what its commitment pays and that the leg's two signatures
verify on it. Only then does it take the spender as the leg's settlement
(`reanchor_by_payer`): it keeps the transaction, sends it to the chain
itself, and follows it to `confirmation_depth` like a settlement of its
own. It opens no leg on an output whose refund it never counter-signed. A
spender that fails either check changes nothing: the payee's own settlement
stays on file and is broadcast again at each step.

The payer re-anchors a leg only while that is worth it and within its cap:

- the remainder must cover another settlement fee and the roll margin
  (`Policy.RollMarginSat`, by default twice `prepay_cap_sat`);
- the remainder must not be above the re-anchor cap: 10% of the payer's
  deposit per leg by default (`bflow-payer -reanchor-cap <percent>`).

Otherwise it funds a new leg. A settle request that arrives while the
re-anchor before it is still short of depth is kept and answered once that
one is verified.

#### What a re-anchor puts at risk

A cooperative re-anchor is not as safe for the payer as a funded leg, and
it is off unless the payer asks for it (`-reanchor`).

The refund the payer holds for leg k+1 names one outpoint: output 1 of the
settlement with the two signatures the payer saw. An ECDSA signer can sign
the same transaction again and get a different signature, and a different
signature gives the transaction a different txid. A payee that has step 6
in hand can therefore sign its half again and broadcast a second copy of
the settlement, with the same outputs and another txid. If that copy is
mined, and not the payer's:

- the payee has been paid what it was owed, as with the payer's copy;
- the remainder sits in the 2-of-2 of output 1, and the payer's refund does
  not spend it. It moves only with the payee's signature. This is a hostage
  position: the payee cannot take the remainder, but the payer cannot get
  it back without the payee.

What this implementation does about it:

- The payer broadcasts its own copy first and releases its signature to the
  payee only once the chain has taken that copy (steps 5 and 6). The
  second copy is then a double spend of an output the network has already
  seen spent. This narrows the hole; it does not close it. A copy can still
  win in a block if a miner takes it in place of the first, and a chain
  reorganization can replace one with the other.
- What can be held hostage is bounded: the payer does not re-anchor a
  remainder above its cap (10% of the deposit by default).
- The payer keeps the payee's signed `REANCHOR_SIGNED` envelope in its
  journal. Together with a mined settlement of the leg under another txid,
  it shows that the payee signed twice.
- A payer that is told of a settlement of leg k that is neither its
  re-anchor nor a commitment it signed refuses it, says so in its report
  (`settlement_refused`, `reanchor_refused`) and signs no commitment on leg
  k+1 from then on.

What stays open: the remainder, up to the cap, can be held by the payee
until the two agree. Closing it takes a signature scheme that fixes the
txid, or a refund both parties can sign again; neither is built. A third
party that alters a signature's encoding before the transaction is mined
would have the same effect; signatures here are strict DER with low S, and
the chain's own rules on signature encoding are what stand against it.

### Cardinality

One channel per (payer, payee). The payee server keys stations by channel id
and refuses a reused channel id per payer.

## Commitments

The payer signs `COMMITMENT {channel_id, leg, seq, cumulative_sat,
usage_summary_hash, payer_sig}`; both sides rebuild the transaction
deterministically. The payee verifies cheapest first, ECDSA last
(`channel.Payee.Accept`), and keeps the best. The summary a
commitment hashes is one of the payee's last reconciled summaries re-issued
under the commitment's seq (or the empty opening summary), found by hash
comparison.

**Floor and headroom.** The amount is a floor plus prepaid headroom: `rate(summary) <=
cumulative_sat <= rate(summary) + prepay_cap_sat`, checked by the payer
before it signs and by the payee before it counts (`TestFloorAndCap`). The
payer's headroom policy (`Policy.HeadroomPeriods`, default
lookahead_periods + 2 periods of its recent spend, plus the tolerance on the
floor, within the cap) is a PoC parameter, the `HeadroomPolicy` seam.
Before any period is reconciled the spend estimate (`InitialSpendSat`)
defaults to the cap divided by `HeadroomPeriods`, so the opening commitment
carries the whole `prepay_cap_sat` as headroom.

After a late owed return (below, `late_sat`) the floor counts that total
on top: the payer's commitments target floor + late total + headroom, and
both sides admit up to floor + late total + `prepay_cap_sat` (each its own
total; the payee's is never below the payer's). The payee's gate, and a
verify-only agent's, count it as owed too.

### Prepaid credit

Commitments are the settled floor plus prepaid credit; settlement pays the
settled floor; unused credit returns to the payer. The settled floor is
the latest reconciled summary, rated (the lower count). Headroom is credit,
never payment.

| Settlement | Cumulative it pays | Credit above the floor |
| --- | --- | --- |
| Cooperative close | the final settled floor, or the leg's base plus the 21 sat close token when nothing is owed above the base (below) | credit an earlier roll carried is returned from the earlier settlement tokens, newest first, in the close's credit refund |
| Payee on its own (refund safety, `bflow-claim`) | the smallest commitment it holds on the leg whose cumulative covers the settled floor; nothing, on a leg with no commitment (`LEG_SETTLED` seq 0) | all of it, the credit an earlier roll carried included, returned in a credit refund from that settlement's token and, when it falls short or there is none, the roll's |
| Re-anchor given up | the best commitment held (the payer may broadcast it) | as above |
| Cooperative re-anchor | the settled floor of its commitment's summary | stays in output 1, leg k+1's 2-of-2 |
| Roll (`SETTLE_INTENT`, leg k+1 funded) | the best commitment | carries on as leg k+1's base; the close returns it |

A **credit refund** is a transaction of the payee's that spends only
settlement tokens of the channel (output 0 of the settlement, and of earlier
settlements that carried credit) and pays output 0 to the payer's
`"<channel_id> credit-refund <leg>"` key, a key no other transaction pays
(not the leg's deposit refund key, `"<channel_id> refund <leg>"`), and
output 1, the payee's change, to its `"<channel_id> credit <leg>"` key. The
payee pays its fee from its own share (`CreditFeePerKB`, 100 sat/kB by
default, at most 1000). A credit that would leave less than 20 sat after the
fee is not sent with the settlement: it is recorded as owed (below) and
logged as `credit_unsent`.

The payee builds the refund before it settles the leg, so the net it keeps
(the settlement less the refund, the next leg's base) is fixed with the
amount `LEG_SETTLED` will name. It looks for the tokens on chain: one spent
elsewhere holds nothing to return and is passed over; one that cannot be
read (the chain view failed) makes the settlement wait, while the leg's
refund window leaves a block to spare. At the last block it settles with
what the tokens it read return and records the rest as owed (`owed_sat`,
below). The payee broadcasts the credit refund right after the
settlement and sends `LEG_SETTLED` only once the chain has both; a refund
the chain refuses for good (an input spent elsewhere, a conflict, a policy
refusal) is built again without every token an earlier refusal of that
leg's refund named (the skip set is kept in the state file, at most 4
rebuilds, no recursion); past that, or when no token is left, the credit is
recorded as owed, and either way the payee moves the leg's net to match
(journaled) before `LEG_SETTLED` names it. At the close the refund waits,
and `LEG_SETTLED` with it, until every token can be read, for at most 60
steps; then the payee settles and records the rest as owed.

**Owed credit is returned later.** No credit is kept for good. Every
credit a settlement does not return (no token left, a token unreadable at
the last block, a refund refused past its rebuilds, a close that waited 60
steps, a refund below dust after its fee) is recorded as owed (`owed_sat`).
When a later leg carries the leg's net as its base, that leg's own
settlement or the close reckons it: returned in full, used up (nothing above
the floor left to return), or, for a re-anchor, carried in its output 1 to
the payer's next 2-of-2; the earlier owed record is then cleared. A roll
carries it on.

Otherwise, on every step, a closed channel included, the payee returns it
in owed returns, as many as it takes:

| Step | Rule |
| --- | --- |
| Number and key | the n-th return of a leg (n from 1) pays output 0 to the payer's `"<channel_id> credit-owed <leg> <n>"` key; only an owed return ever pays it, so the payer takes any coin that pays it exactly as its own |
| Inputs | any coin of the payee's: settlement and close output 0 tokens first, then its own credit change, then a coin from its wallet (`bflow-payee -wallet`, the lab faucet on the lab chain) for what they do not cover; the payee pays the fee, change to `"<channel_id> credit-owed-change <leg> <n>"` |
| Part returns | with too little to return it all, a part now (never leaving less than 20 sat owed); the next return, its own n, sends the rest |
| Sent | on file first; broadcast every step until the chain has it to `confirmation_depth` (an evicted return goes back in) |
| Bump | not mined 6 blocks after it went to the chain, it is bumped once: a child spends its change (output 1) to the payee's `"<channel_id> credit-owed-bump <leg> <n>"` key, its fee raising the pair to 1000 sat/kB (the credit fee cap), at most the change above 20 sat; on file first, sent with the return until mined; the child's output 0 is then the payee's change. No change, or too little to raise the rate: not bumped |
| Announced | only once mined to depth does the payee move the leg's net down by it (journaled), lower the owed amount and send `CREDIT_RETURNED`, again on every connection |
| Next leg | while a return of a leg is built and not announced, the payee counter-signs no `CHANNEL_OPEN` of the next leg (its base would move); the payer sends it again. Deferred at most 144 blocks after the return went to the chain, and never until the open's refund lock time is within the payee's minimum refund window plus one block of the tip (the open could then never be taken) |
| Lapsed | not mined 144 blocks after it went to the chain: the next leg's `CHANNEL_OPEN` is no longer deferred for it and the operator may write the credit off; it is still sent until mined, and its own inputs stay held from the sweep |
| Late | mined only after the payee counter-signed the next leg (on the old base): the payee moves no net; `CREDIT_RETURNED` says `late: true`, and the payer moves no net either. Both add it to the channel's late total (`late_sat`), deducted from the next credit due: every later settlement but a roll (own settlements and the close) settles at the floor plus that total, and the payee signs no re-anchor while it is not 0 (a re-anchor settles at the floor alone; the leg is settled without one). The payer's commitments target floor + late total + headroom, so the payee's own settlement finds one; the gate counts the late total as owed. A payer that closed before it verified the return is refused (`close_not_final`) and closes again once it has. A write-off it covered is taken back. No credit is kept |
| Refused | a return the chain refuses is dropped (no net moved) and built again, its own n, without the inputs the chain shows spent elsewhere (all of them, with no view of spends); a wallet coin among them is given up |
| Bounds | at most one build per step; the wallet is asked for at most 4 coins per credit; with no input left and no wallet the credit stays owed, logged, an audit finding, its tokens and the payee's credit change held from the sweep |
| Dust | owed below 20 sat is recorded (`dust_sat`), not returned |
| Write-off | only the operator writes owed credit off (`bflow-claim -write-off-owed <leg> -why ...`): recorded as not returned (`unreturned_sat`), still an audit finding; refused while a return of the leg is on its way and not lapsed |

The payer verifies a `CREDIT_RETURNED` on its own chain: SPV to depth, the
leg settled, `refund_sat` at most what the leg ends at, and exactly
`refund_sat` paid to that leg's credit-owed key of that n (any inputs). It
takes each txid once, journals the return, lowers the leg's net, the next
leg's base and its `credit_short` by it; a late one (`late: true`) lowers
only `credit_short` and adds to its late total (logged `credit_returned_late`):
its close then pays at least the floor plus that total. A return above the
shortfall it recorded is taken and logged (`credit_return_above_short`,
evidence only). While a return (not late) waits for its chain, the payer
signs no commitment on a next leg that holds none yet, and keeps asking
for it however long that takes (the payee sent it only once mined to
depth); any other return its chain has not proven in 144 blocks is dropped
(the payee names it again on the next connection). A
`CREDIT_RETURNED` for a leg it has not seen settled is kept only while that
leg's `LEG_SETTLED` is pending; otherwise it is dropped. The on-chain return
is what counts; the message only names it. A verify-only agent mirrors the
payee's move once per return (a late one moves nothing).

The payer verifies the refund by SPV to `confirmation_depth`, checks that
each input is output 0 of a settlement of this channel it has verified,
and that it pays exactly `refund_sat` to its credit refund key before it
takes `LEG_SETTLED`; its next leg's base is the settlement's cumulative less
the refund, as the payee's is. The early move on `LEG_SETTLED` is refused
when it names a refund: the payer then waits for the settlement on chain.
When the credit is not carried to a next leg (the close, seq 0, a leg
settled with no successor) the payer compares what the payee kept with its
own settled floor plus its late returns (the close token added at a
zero-owed close); more than
dust and the refund's fee at 1000 sat/kB above it is logged as
`credit_short`, counted in its results and recorded with `owed_sat`, the
payer's evidence for a dispute.

The payee refuses a close whose summary is not its latest reconciled one
(`close_not_final`, not counted against the channel); the payer signs the
close again over that period once it has reconciled it too, at most 16
times (a payee that keeps refusing gets no more closes; the deposit comes
back by the refund at its lock time). An observing agent applies the same
check. A close below
the floor of its summary is refused like any commitment; one below that
floor plus the late returns is refused as `close_not_final` (the payer closes
again once it has verified them). The close is
exempt from "at least the best" only.

A credit carried by a roll sits in that roll's settlement token until the
close or the payee's own settlement of a later leg returns it. A payer gone
right after a roll, before it signed on the new leg, leaves that leg with
nothing owed, so no trigger fires on it; the payee still freezes it at the
refund-safety height when its base is above the settled floor, with nothing
settled on it, and returns the base above the floor from the roll's token:
`LEG_SETTLED` seq 0 (zero txid) then names the credit refund, the payer
verifies it as any other, and the leg ends at its base less the refund. Such
a leg still holds its whole deposit in its 2-of-2: the payer takes it back
with the leg's refund once that matures, and the leg stays settled. A
token is held from the sweep only until a credit is reckoned on a later leg
(returned in full, or recorded as not sendable); a credit recorded as still
owed reckons nothing until an owed return pays it. `bflow-sweep` holds such
a token, and the payee's credit change, while credit is owed; every token
of the channel while a credit refund or owed return is not yet on chain
(a lapsed owed return: only what it spends); and sweeps the payee's credit
change (output 1 of either, or output 0 of an owed return's bump once
mined) with the tokens otherwise.

**Ban budget.** A refusal counts against the channel only when the envelope
verifies under the payer's identity; otherwise it is charged to the
connection. A test floods forged commitments that claim the payer's identity
and checks none is counted against the channel and the honest payer carries
on.

## Metering

The stations never meter; they ingest `meter.Reading` values from adapters
([configuration.md](configuration.md#meter-specs) lists the `-meter` specs):

| Adapter | Leaf schema | Source |
| --- | --- | --- |
| `meter.UsageRecordConfig` (`usagerecord:<file>`) | `usage-v1` | recorded 1BSV listener records |
| `meter.UsageTee` (`usage-tee:<url>`) | `usage-v1` | a live usage tee: the 1BSV site aggregator's, or the consumer's own receive counter, [`rxmeter`](../rxmeter/README.md) |
| `meter.BgwTap` (`bgw-tap:<url>`) | `gateway-v1` | the bgateway router's usage tap over loopback |
| `meter.BgwTap` (`flow5-tap:<url>`) | `flow5-v1` | a bgateway site gateway's link meter, the record giving the period |
| `meter.Flow5Synth` (`flow5:<link>:<seed>`) | `flow5-v1` | synthetic link flows, for sovereign links in the lab |

A period closes 2 s after its end once its meter record is in, and at most
`-settle-delay` (plus `-meter-lag` periods) after its end without it; each
side then signs its own `METER_SUMMARY` and the two reconcile on cumulatives (lower settles,
tolerance flags, dispute after 3 consecutive flagged periods, all in
`internal/reconcile`). Both sides compute byte-identical reconciled
summaries; the simulation compares the hashes every period.

A peer's leaves are judged one by one; a bad leaf is set aside alone. When
none was set aside, each direction's tree is built from its leaves and the
peer's summary must say what they say: the root, the count, `units_delta`
and `units_cumulative` (the sums of this period's leaves' primary delta and
cumulative, never a running total; 0 and 0 with no leaves) and the leaves
in tree order, direction after direction. A peer that differs is
inconsistent: its leaves still reconcile (amounts come from leaves, never
from declared totals), but no dispute proof is drawn from its tree. The
rule is per period, so the first period, a restart, a re-anchor, a credit
refund, net settlement and a capped meter need nothing special. The
station logs each peer fault class once while it repeats (event `peer_fault`): a fixed set of classes (each summary check, any bad leaf, a summary set aside), never keyed on the peer's text, and a class absent for a period is said again when it returns.

A meter tracks at most 1,024 leaf keys over a channel's life, the most one
`METER_SUMMARY` carries: that many of the largest leaves of the three
schemas fit the message's size bound. A summary that still cannot be built
or is too large is said once (event `summary_failed`), and its period is
never reconciled. Keys
are never retired. Use on a key past the limit is not metered on that side
and settles nothing; the station says so once (event `meter_full`). For
`flow5-v1` a key is one five-tuple on one link, so a long-lived link with
many short flows reaches the limit; folding the excess into one leaf and
retiring idle keys are not built.

A payee's `METER_SUMMARY` may carry `off_channel`: (period, subject) pairs,
sorted by period then subject, unique, at most 1,024, for its own period and
the 63 before it (fewer, the oldest left out, when the body would pass
its byte bound). Each says its source reported the contract subject off
this channel for (part of) that period, on the 1BSV edge an unstamped or
other-channel record. Every summary repeats the window. It is absent when
empty, so a summary without it is byte-identical to before; a receiver that
predates it refuses a summary carrying it (canonical round trip), so payers
upgrade first. A payer on a usage tee applies each pair once: it caps its
own volume of the subject in that period at the payee's volume for it (the
rise of the payee's cumulatives, not its leaves' deltas),
before closing the period or, for a mark that came later, at its next
close. The mark can only lower what the payee is paid.

The simulation feeds synthetic listener-shaped records to both sides; the
payer's is its own receive count in the same shape.

**A meter that reads low.** `internal/reconcile`
measures each side's delta from the previous settled (lower) cumulative, so a
payer meter that reads persistently low accumulates a gap that is flagged in
every later period, and a dispute follows every three periods, until the
cumulatives realign. That is meant: a payer counting just under the
tolerance each period on a key is caught once its gap passes it. Boundary skew that
washes out in cumulative terms is never flagged. The simulation models the
in-tolerance skew as boundary in-flight bytes (which wash out) and the
out-of-tolerance skew as an application backlog that drains in period 7.

**A gap where the payer counted more.** The payer's delta on a key is
measured from its own last report of that key, not the settled cumulative,
where its report was the higher one and that brings its delta nearer the
payee's. A one-time gap of that kind (a record the payee never received, an
off mark that came too late to be applied, a payee meter that books its
records a period late) is flagged in the period it opens and not after: the
payee is paid its own count there, so neither side is short. Without the
rule every later payer delta would carry the gap and raise a dispute every
third period. The choice is made key by key, and a period is also flagged
when what the payee counted above the payer, key by key and with no credit
for an excess on another key, passes the tolerance of the payee's delta:
padding one key cannot hide a shortfall on another. A payer whose excess
grows beyond the tolerance each period is still flagged every period.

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

The usage-root trees are RFC 6962 trees, built by the `commit` package of
bcommon. Each metered direction's leaves are sorted by SHA-256 of the leaf
key, and their leaf hashes (SHA-256 of each leaf's canonical bytes) are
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
keeps `leaf_count` as a field under `usage_summary_hash`, which the `MCH`
payload carries, and a meter summary whose declared count or root does not
match its leaves is still refused for proofs.

A single-leaf disclosure proof is the leaf, its index, its direction's
leaf count, its sibling path and the other direction's tree root. The index
and count give the side of each sibling, as RFC 6962's own verification
does; the verifier refuses an index at or above the count and a path whose
length is not the one they give. They are not bound into the root, so a
proof proves the leaf is in the tree, not its position. The simulation plays
an auditor: it SPV-verifies a mined settlement, reads the 104-byte MCH
payload from the commitment token in output 0, verifies one leaf's proof
against the usage root there, and shows a tampered leaf refused.

### Net settlement (sovereign)

Both stations exchange signed `METER_SUMMARY` messages each period,
reconcile them as above, compute the same net summary (amounts owed each
way, net payer, net amount), and the **net payer** builds the settlement
transaction.

As built (`station.Sovereign.Step`, `settle.BuildNetTx`, `settle.CheckNetTx`):

1. Each half-channel exchanges signed `METER_SUMMARY` messages and
   reconciles every period exactly as in prepay (the lower meter settles).
2. Once both halves have reconciled period n, each station builds the same
   net document (`settle.NetPeriod`, schema `channel-net-v1`, canonical JSON):
   both identity keys, sides ordered by key bytes (side a sorts first), each
   half's channel id, reconciled cumulative floor, summary hash and usage
   root, the net payer and the net amount. Its SHA-256 is the period's net
   summary hash. Both stations hold the same document because both halves'
   reconciled summaries are byte for byte the same on both stations.
3. The position through n is the floor a owes b less the floor b owes a.
   The net payment of period n is the change in the position since period
   n-1: positive, side a pays; negative, side b pays; zero, no transaction.
   A reversal is paid by the other side in the same way.
4. A change below the contract's `minimum_settlement_sat` pays nothing that
   period: it is carried forward, and a later period pays everything carried
   once the change since the last payment reaches the minimum. The
   contract's last period, and the final period of a close, pay whatever is
   carried, however small. Both stations carry the same amounts, so their
   documents stay the same.
5. The net payer builds one transaction from its own wallet's coins: output
   0 is the commitment token, which pays the net amount to the net payee's
   key `"<channel_id> net <period>"` on the net payer's half-channel and
   carries the MCH payload (the paying half's contract hash, seq = the
   period, its reconciled usage root, and the net summary hash); output 1
   is change, left out when there is none.
   Every input is final (sequence `0xffffffff`). The wallet is asked once
   per period, for the net plus three settle fees, and that one coin is
   kept on file with the period, with its key id, before anything spends
   it: every version of the period's transaction spends it, so at most one
   version can mine. Each version is on file before it leaves (signing is
   deterministic, so a restart sends that very transaction again and never
   builds another), and nothing is built or sent while the state file
   cannot be saved.
6. Replacement. The payer puts its current version to its own chain at
   every step until one of the period's versions is mined. When its chain
   refuses it for good:
   - a refusal that is no conflict (the network refuses it, or its coin is
     unknown): the payer builds a replacement on the same coin with the fee
     raised by the settle fee, at most twice; past that the current version
     is sent as it is.
   - a conflict (an input already spent by another transaction, worded as
     an SV node, the lab chain, realchain or the broadcaster word it,
     `DOUBLE_SPEND_ATTEMPTED` included): when the chain holds another
     version of the period, that one becomes current; otherwise the period
     stays pending (event `net_conflict`). No version ever spends another
     coin.
7. Once its own chain shows one of the period's versions mined, with a
   Merkle proof that checks against its own headers, the period is mined
   for the payer, and it sends `NET_SETTLEMENT {period, beef}` (the Atomic
   BEEF of that transaction with its proof, rebuilt from its chain each
   time) on its half-channel's lane, oldest period first, at most 8 a step,
   each period again after a sixteenth of a credit window, doubling to half
   a window, until a `NET_ACK {period, txid}` naming that very transaction
   comes back. An ack naming another transaction is ignored. Every step the
   payer checks the proof again; once it is buried 6 blocks in its own
   headers the period is final for the payer, acknowledged or not (the
   transaction's bytes and coin are dropped, its txid and height kept), and
   still sent while unacknowledged, also after the final period and after
   the close (at most 8 a step, with the backoff above). The payer checks
   each BEEF against its own headers before it leaves and sends none that
   carries no proof: the payee keeps only the newest message of a period,
   so a BEEF the chain hands back unmined would push out a good proof. A proof whose
   block left its headers returns the period to following the chain, and
   one mined again is sent at once.
8. Giving up, by blocks only. From its first step at or after the end of
   the final period (the contract's last, or the close's) by the clock, in
   which it reads its own header tip, recorded or not, the payer counts
   the steps that find that tip higher than any it read before (`NetEnd`;
   at most one block a step, so a header source that was behind and
   catches up at once counts one block; a tip that drops counts nothing
   and resets nothing). Each period's own count starts there, or when it
   is recorded or leaves mined, if later. A period of its own whose
   transaction is not mined once its count reaches
   `settle_blocks * (1 + stale_windows) + 6` is recorded final but
   unsettled (event `net_unsettled`) on the payer only, which puts nothing
   of it to the chain again. One its chain shows mined, or holds (took the
   current version), is never given up. A tip that does not move gives
   nothing up, whatever the clock says. Close notices are sent until the resend bound: `stale_windows`
   plus one credit window after the end of the final period, or after the
   time a close records its final period at the latest (two credit windows
   after it was set), whichever is later. A close naming the contract's
   last period needs no agreement, so it does not move the bound.
9. The net payee: a period is paid only when the payee holds the payer's
   transaction with a Merkle proof that checks against its own block
   headers (`settle.MinedProof`). Nothing else moves it toward paid: the
   payee never judges an unmined transaction, never asks a broadcaster or
   a chain about one, and has no fee floor. It keeps a `NET_SETTLEMENT`
   only for a period up to its ledger's next period plus
   `lookahead_periods` plus two, at most one per period (the newest) and
   at most 64 in all. Every step it checks each:
   - the proof checks: the transaction is checked with `CheckNetTx`
     against its own net document (output 0 is byte for byte the
     commitment token of its own derived key and of the payload of its own
     period, usage root and summary hash, and pays at least the net
     amount, at most one change output, at
     least one input, every input final, outputs within the money supply).
     One that checks makes the period paid at the proof's height; the
     ledger is saved, then the message leaves the inbox, then `NET_ACK`
     goes. One that does not is answered `NET_REFUSED` and dropped.
   - the headers give no verdict yet (they cannot be read, or their tip is
     below the proof's block by at most 144 blocks): the message stays for
     the next step. That is no refusal and no lapse trigger. A proof whose
     block is more than 144 above the tip is refused.
   - no proof (an unmined transaction): dropped without a word.
   - a proof that does not check, or evidence that is no Atomic BEEF of
     the named transaction: answered `NET_REFUSED` (garbage without a
     txid is only logged) and dropped.
   A proof for a period final with the same transaction is acknowledged
   again (the first ack was lost); for one paid and not final it is
   checked like the first, and one that checks in another block (the first
   left the chain) moves the period there.
10. Every step the payee checks the proof of each paid period that is not
    final again against its headers: buried 6 blocks it is final (txid and
    height kept). One whose block left its headers returns the period to
    awaiting payment, its deadline restarted from the current tip, and
    `NET_REFUSED` tells the payer. The refusal may be lost, so the payee
    repeats it for a period it once held paid and holds awaiting again, with
    the proofs' backoff and at most 8 a step, until a proof checks again. A
    header source error changes nothing. `NET_REFUSED {period, txid,
    reason}` makes the payer clear the acknowledgment of its mined (or
    final) transaction and send it again at once, at most once per half
    credit window a period: more refusals inside that are counted and
    ignored, so refusals never draw proofs faster than the backoff.
11. The net payee's deadline is counted in blocks of its own headers. For
    each period it records `h_p`, its header tip at its first step at or
    after the period's end. A period not paid by tip
    `h_p + settle_blocks` is stale: the gate throttles. A recorded period
    not paid by tip `h_p + settle_blocks * (1 + stale_windows)` lapses: the
    gate is evaluated with the owed amount and lapses with the contract's
    `lapse_action`, and a lapse that lasts escalates as any lapse does.
    `h_p` is recorded for every ended period, reconciled or not. Fail
    closed: a period not recorded lapses at the same tip as an unpaid one
    once the meter of either half is closed through it, whatever the cause
    (the peer's `METER_SUMMARY` missing; this side's own summary that
    cannot be built, said once by event `summary_failed`; anything else).
    Periods reconcile in order on each half, so none after a missing
    summary is recorded until it arrives. The proof, or the summary,
    restores `funded`. There is no
    clock deadline: a
    header tip that does not move (its header source down or stalled)
    makes nothing late. A period below the minimum is carried forward and
    is never owed. An owed period stays owed until it is proven: neither a
    bound nor the payer's giving up clears it. Once the final period has
    ended the payee's gate is closed for good. The control input is as
    fresh as the last sovereign step: a station whose step stops goes
    stale, held `stale_windows` credit windows, then throttled. While its
    state file cannot be saved the gate only tightens.
    Apart from the blocks, the payee applies prepay's funded predicate to
    its own meter: at each period's close it rates its own meter of the
    peer's use (without the period in progress), and once the period is
    reconciled it compares that with what the reconciled summary bills
    (both cumulative). Billed plus `reconciliation_tolerance_bp` of its own
    meter below its own meter is a shortfall (event `net_short`), held to
    the distance of an unpaid period from the tip it was first seen at:
    stale `settle_blocks` blocks on, lapsed with `lapse_action` (as under
    prepay) `settle_blocks * (1 + stale_windows)` blocks on. Cured, the
    mark clears; a new shortfall counts again. A period whose own meter
    cannot be rated is logged and throttles until a later period rates.
    The lower meter still sets what is settled. So a peer that reports low
    use stays funded only while what it under-reports is within the
    tolerance, or for the lapse distance (a boundary skew that the next
    period cures never lapses).
12. The net periods are the whole periods of the contract: the last is the
    last period whose end is at or before `expires_at`. A partial period
    after it is never a net period.
13. Close (`Sovereign.Close`). A close notice the peer has sent already is
    adopted first; the station's own close then names its own final
    period, the one holding the close time (or the next period not
    recorded, if later, at most the contract's last period), when that is
    earlier than the adopted one and fits, and the rule below settles the
    two. The closing station sends a close notice,
    `CLOSE {reason, final_period}` on its paying half's lane, once the
    close is on its state file, at every step up to the resend bound,
    after its close has completed too. A `CLOSE` without `final_period` on
    a net-settle half is ignored. Both stations must make the same period
    final, and a period's document changes by being final only when it
    carries a change below the minimum. The rule:
    - the final period is recorded once the peer's notice names it too, or
      two credit windows after this station set it (a peer that never
      answers does not hold the close open; the second window leaves room
      for the round trip of a peer that names a later period);
    - the earlier of two final periods wins while it fits on both: a
      station adopts a notice earlier than its own final period if that
      period is not recorded yet, or is the last one recorded and carried
      nothing;
    - a station that cannot honor the peer's earlier period (it recorded
      that period with a carry) keeps, or names, a later one: the next
      period it has not recorded. The peer gives way to the later one a
      credit window after its own notice went out, if its own final period
      would not change by not being final;
    - a peer's notice past the contract's last period is refused.
    A station's close completes, and both its halves close, once every
    period through the final one is reconciled on both halves, recorded,
    and its own payments built (the final one paying any change still
    carried); until then each step carries the close on
    (`Sovereign.Closing`). A closed paying half still sends its proofs
    until each is acknowledged, and a closed payee half still takes proofs
    for the periods it is owed, its gate closed (the books converge). A net-settle half cannot be closed except
    this way. A peer that runs a version without close notices refuses the
    notice body (strict canonical decoding).

### Payment addresses

Every settlement pays the payee's BRC-42 key `"<channel_id> <seq>"` under
`[2, "metered channel"]`, and the close pays its `"<channel_id> close"` key
(below); funding, change and refund keys add `fund`, `change` and `refund`
key ids, and a net-settle period pays the net payee's
`"<channel_id> net <period>"` key on the net payer's half-channel, a key id
no settlement or close key can take. No address is reused: the close key id is never a
settlement key id, and a test checks the close key against every key of the
first windows. A verify-only agent receives the payee's settlement keys in
signed key windows (1,024 keys each), each window also carrying the close
key (one per channel: a window whose close key differs from an earlier
window's, or equals one of its settlement keys, is refused), and its leg
keys in signed leg descriptors, domain `"bflow-desc-v1"`, with a monotonic
push counter; forged, replayed, payer-signed and wrong-channel descriptors
are refused (tested).

### Transaction structure

Every settlement, a commitment, a re-anchor or a net transaction, has the
same outputs:

```text
out 0 : the payment -> the commitment token
out 1 : the rest -> P2PKH(payer change), left out when zero;
        in a re-anchor, the next leg's 2-of-2 funding output
```

A net transaction spends the net payer's own coins and has one or two
outputs.

**The payment is the token.** Output 0 is a PushDrop lock (BRC-48, the key
first, one field), exactly 142 bytes, and its value is the payment:

```text
0x21 <33-byte compressed payee key> OP_CHECKSIG OP_PUSHDATA1 0x68 <104-byte MCH payload> OP_DROP
```

The key is the payee's derived key for that seq, close or net period. The
commitment is state on chain that can be spent: no output of a settlement is
unspendable, and no settlement leaves data in the unspent set for good. A
reader accepts only this exact form (`settle.DecodeTokenLock`): the length
is checked first, every opcode byte is compared, the key goes through the
strict key gate, and the payload must carry version `0x03`. Another length,
another push form, a trailing byte, `OP_2DROP` in place of `OP_DROP`,
another payload version, or an `OP_FALSE OP_RETURN` data output is refused
(tested). go-sdk's PushDrop reader reads the same key and the same single
field from the lock (tested). A station's state file holds settlements in
this form under state version 2; a file of another version is refused when
it is loaded (tested).

The `MCH` payload is 104 bytes (`settle.Payload`):

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 3 | `"MCH"` |
| 3 | 1 | version `0x03` |
| 4 | 32 | contract hash |
| 36 | 4 | seq, big-endian (`0xFFFFFFFF` for the close; the period for a net payment) |
| 40 | 32 | usage root |
| 72 | 32 | summary hash |

A payload of any other length, a 105-byte one included, is refused
(tested).

**Collecting retires the token.** The payee alone spends output 0, with the
unlocking script `<DER signature || 0x41>` (SIGHASH_ALL | FORKID) under the
derived key (`settle.AddTokenInput`, `settle.SignTokenInput`). The token is
live from the settlement until the payee collects the payment; the spend
retires it. A signature by another key, or one made over another
transaction, does not spend it (tested through go-sdk's script
interpreter).

**Settlements do not spend each other's tokens.** A settlement has no input
from an earlier settlement's token, for two reasons:

- Prepay commitments replace each other off chain. Only the last commitment
  of a leg reaches the chain, so on a leg there is no earlier token to
  spend.
- Net periods are independent of each other. A period's payment that spent
  an earlier period's token would stop being valid when a reorg removed the
  earlier transaction or when the earlier period was never mined. Each
  period's payment stands on the payer's own coins alone.

### Broadcast and proofs

**PoC simplification.** `station.Chain` is satisfied by the lab chain's
loopback client, which mines on demand (`-lab-mine`) and mints the BUMPs,
and by `realchain.Chain`, which submits through a broadcaster with the ARC
interface, reads proofs from it and from a chain view, and checks them
against a header source ([architecture.md](architecture.md#a-real-chain)).
There are no mined-status callbacks: a station asks at every step. The
fabric-native ingress lane is still the `Chain` seam. A settlement whose
broadcast fails is kept and retried every step, never dropped (tested).

### Close

The payer sends `CLOSE {reason}` and a close commitment with seq
`0xFFFFFFFF` whose output 0 pays the payee's freshly derived BRC-42 key,
key id `"<channel_id> close"` under `[2, "metered channel"]`, the protocol
id of the settlement keys (addresses are never reused). The payee
accepts it with the same checks, rebuilding the transaction with that key,
so a close paying any other key or script fails on the signature; it
completes and broadcasts it, closes the gate and sends `LEG_SETTLED`; the
payer verifies it by SPV and refuses a close settlement whose output 0 is
not the commitment token of that key. The verify-only agent verifies the close from the close key in
the payee's signed key windows. The simulation checks the close pays the
derived key, that no settlement's output 0 key repeats another's, that the agent
verified the close, and that the sum of output 0 over all settlements equals
the close cumulative. The contract names no close output (see
[Contract](#contract)). The close pays what was used: its cumulative is the final settled floor,
not the best commitment signed before it, whose headroom is prepaid credit.
Credit that earlier rolls carried is returned by the close's credit refund
([Prepaid credit](#prepaid-credit)).

A leg with nothing owed above its settled base (the final floor at most the
base, as on a leg just rolled to, whatever the payer signed before) still closes
cooperatively, with no new message or format: the close commitment's
cumulative is the base plus the close token, 21 sat (one above the 20 sat
dust floor of `bflow-sweep`). Output 0 pays that token to the close key and
output 1 the rest of the deposit less `settle_fee_sat` to the payer's change,
signed and verified as any close. Only this exact close may exceed
`floor + prepay_cap_sat`, and only by the token; the payee, the payer and
the audit apply the same rule, and every other bound is unchanged. A lone
21 sat token needs a sweep of about 159 bytes: at the default 100 sat/kB its
16 sat fee plus the dust floor is 36 sat, so `bflow-sweep` leaves it and
reports `max_fee_per_kb`, the highest rate at which it sweeps alone (6 sat/kB).
It sweeps at that rate, or with other tokens at any rate below 174 sat/kB
(each further input adds about 115 bytes). From 174 sat/kB a 21 sat token is
worth no more than its own input fee: it is held, reported as a skip, never
spent at a loss, and a sweep holding every token still reports
`max_fee_per_kb`. The token stays 21 sat: value is never stranded, and a payer with
nothing owed pays no more.

### Refund

A leg whose refund has matured while unsettled (the payee missed its
refund-safety settlement, or vanished) is refunded by the payer station at
its next step. The simulation runs a second channel whose payee vanishes
after funding: the refund is refused before its lock time, accepted after,
mined, and SPV-verified.

### Claim

A claim completes and broadcasts a commitment the payee holds, paying the
settled floor and returning the credit above it
([Prepaid credit](#prepaid-credit)). A running `bflow-payee` claims by
itself: at close, at the refund-safety
trigger, and when a re-anchor is given up. `bflow-claim` is the same act
asked for by an operator, for a channel whose payer is gone and that should
be settled now. It takes a lock on the state file and is refused while
`bflow-payee` is running on that state directory: a state file has one
writer. It restores the payee's station from its state file. If a re-anchor
is under way it asks the chain first what spent the leg, and takes a
re-anchor the payer broadcast as the leg's settlement; otherwise it gives
the re-anchor up. It fixes the open leg at the smallest commitment it holds
whose cumulative covers the settled floor (at most 256 are held, those below
the latest floor dropped), completes it with the credit refund of what it
pays above the floor, writes both to the state file, and only then
broadcasts them. It then reads the transaction back and verifies it by SPV to
`confirmation_depth`. Running it again changes nothing: a leg already
claimed is not claimed twice, and a claim the chain has not taken is sent
again. A leg with no commitment has nothing to claim; the payer's refund
recovers it. It signs nothing the payee had not already accepted.

Not built: a bound-mode signing service (an agent that holds no key and
asks a claim service to sign each payee message), and claim batching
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
3. Its MCH payload must name the contract and the recorded seq, and seqs
   must rise.
4. Its input must be output 1 of the re-anchor before it, or a funding
   transaction that is itself proven to depth. The deposit, the fee and the
   next leg's amount are read from those transactions. A leg that the state
   file records as ended with nothing settled (the leg a re-anchor made,
   closed with no commitment on it) is named in the report and not
   followed; the settlement after it must then spend a funding transaction
   of its own.
5. Output 0, summed over the settlements, must equal the cumulative on file
   at each step.
6. The summary hash in the payload must be a reconciled period's summary
   under that seq (or the empty opening summary), the usage root must be
   that summary's, and the cumulative paid must lie between that summary's
   rating and the rating plus `prepay_cap_sat` (plus the late owed returns
   of earlier legs).
7. A credit refund on file must be proven to depth, spend the settlement's
   output 0, and pay its `refund_sat` in output 0. The report's paid amount
   is net of the credit returned (`returned_sat`), owed returns included
   (each proven to depth and paying its `refund_sat` in output 0, from any
   inputs). A credit recorded as still owed back (`owed_sat`), an owed
   return not yet announced, or credit an operator wrote off
   (`unreturned_sat`) is a finding.

Anything that does not check is a finding; the command exits 1 with
findings. A state file with no settlement gives the audit nothing to prove
on chain: the command says that nothing was checked and exits 3, not 0. It
also builds a single-leaf proof from a state file
(`-prove <period>:<direction>`) and verifies such a proof against the usage
root of a mined settlement alone, given only the contract.

Limits:

- The audit sees the settlements the state file names. A settlement left
  out of the file shows as a break in the chain of legs only when a later
  one is present; whether the last settlement on file is the last on chain
  is not checked (that takes a spend lookup, which the audit does not do).
- The owner of output 0 is not checked. The payee's output keys are BRC-42
  keys that only the two parties can derive, so the audit checks that the
  amounts were paid to some key, and how much, not that the key is the
  payee's.
- A leg ended with nothing settled is taken from the file's word. Its
  deposit went back to the payer by refund, which the audit does not look
  for; anything paid on it would show as a gap between the amounts on chain
  and the cumulative on file.

## Enforcement

`internal/enforce`:

- Predicate: `best_commitment.cumulative_sat >= owed(own meter, the period in
  progress included) + lookahead_periods * expected_period_spend`, with
  expected spend the largest owed delta over the last 3 periods.
- Gate states: `funded`; `lapsed` (the contract's `lapse_action`, throttled or
  dropped); `delinquent` after `max_unsettled_periods` periods in lapse, when
  the durable path is asked; `closed`. A verified commitment that makes the
  predicate true restores `funded` at once; a delinquent prepay gate also
  needs a commitment above the best it held when it escalated. The gate never escalates a
  throttle contract to a drop by itself: the `Escalator`
  decides from `delinquency_action` (PoC: `notify` keeps the lapse action,
  `suspend` and `close` drop) and writes an evidence record.
- Fail functional: a silent meter freezes owed; a stale control input (for
  the agent, the tee) holds the last state for `stale_windows` credit
  windows after it goes stale (one for contract v3), then throttles a funded
  payer, and never drops or escalates on an outage alone. A net-settle
  payee half counts its deadline in blocks of its own headers: a period
  without a proof is stale `settle_blocks` blocks after its end, and lapses
  with `lapse_action` `settle_blocks * stale_windows` blocks later; a
  header source that is down or stalled makes nothing late (see
  [Net settlement](#net-settlement-sovereign)).
- The funded-state feed: `GET /v1/funded`, `GET /v1/funded?payer=<key>`
  (strict gate on the key), `GET /v1/funded?subject=<id>`, and an atomic JSON
  file. Per-subject states are `funded`, `throttled` or `dropped`;
  gateway-v1 subjects appear under `publishers`, other schemas under
  `subjects`, each payer under `payers` and each channel under `channels`
  ([seams.md](seams.md#the-funded-state-feed-for-bgateway-routers-and-a-1bsv-listener)). The golden is `internal/enforce/testdata/feed-v1.json`.
- A channel reaches the feed with its first funded leg (a net-settle half,
  which has no legs, once its contract is accepted); before that it has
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

**PoC simplification.** Actuation is proved only through the simulation's
stand-in for the listener's admission input: a throttled payer's next period
is delivered at the feed's token-bucket rate. The listener admission input
and the broker's suspend primitive are seams.

**Stale control.** A silent control input leaves the state unchanged for a
while: the gate keeps the last known state for `stale_windows` credit
windows after its control input goes stale, then throttles, and never
drops or escalates for staleness alone. The same rule covers a stale
funded-state feed (bgateway's router applies it to the feed it reads).
**Contract v4 `enforcement.stale_windows`** sets the hold: an integer 1 to
4, required in version 4 and refused outside that range; a version 3
contract has no such key and holds one window. The payee's gate, the
verify-only agent's gate and the feed's per-channel entry all carry it: the
feed writes `stale_windows` in each `channels` entry (an additive member),
so a router can hold a stale feed that many windows before it throttles
that channel's payer; a reader that ignores it holds one. An exhausted key
window is a stale control input too: an agent that lacks the payee key for a
commitment's seq cannot verify payment, so it reads the condition as a stale
control input and evaluates nothing until keys arrive, not even its last
verified commitment against its own growing meter (that would lapse, and on a
`drop` contract drop, a payer who may well have paid); it holds, then
throttles, never drops (`TestExhaustedKeyWindowHoldsThenThrottles`).

## Custody and treasury

**PoC simplification.** Keys are `keys.LocalDeriver` over a key file or a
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

| Threat | Where bflow handles it |
| --- | --- |
| Non-payment | Payment leads service (seq 1 before service; floor plus headroom); the gate lapses when commitments stop covering delivery. |
| Delivery fraud | Two-sided metering; the lower cumulative settles. |
| Replay | BRC-103 message nonces per session (plain lane: an envelope nonce window); `lane_seq` and freshness on every envelope; commitment seq monotonic; `contract_hash + seq` in every payload. |
| Channel-open floods | One unfunded leg at a time per channel; channel id unique per payer; bounded stations and unfunded contracts per server, payer and connection, with expiry of contracts never funded; unfunded channels stay off the feed. `min_deposit`, `max_channels` and admission proper are seams. |
| Subject squatting | A proposal naming another payer's held subject is refused; gateway-v1 subjects must be the payer's key; the feed merges a subject most restrictive across payers. Ownership records are the broker seam. |
| Lane hijack by re-wrapped commitments | On BRC-103 the envelope sender must be the session's peer, whose key is proven by a verified signed message, and that peer the contract's counterparty; on both modes the sender must be the payer, an exact resend needs a verifying envelope signature, and `lane_seq` jumps are bounded. |
| Invalid-commitment floods | Cheap checks first; the ban budget moves only for refusals whose envelope verifies; others are charged to the connection, which closes after its budget. |
| Double spend of settlement | SPV to `confirmation_depth` before settled (payer and payee); the lab chain refuses double spends. |
| Metering manipulation | Tolerance flags, signed summaries and Merkle proofs as dispute evidence. |
| Key compromise | Per-period BRC-42 keys; identity keys never on-chain. |
| Payee disappearance | Counter-signed refund; the payer refunds a matured unsettled leg. |
| Payer disappearance | The payee's refund-safety trigger settles before the refund matures; `bflow-claim` settles at once. Either pays the settled floor and returns the credit above it to the payer. |
| Re-anchor abandoned | The payee signs first and keeps its best commitment; the payer releases its signature only once it holds the continuation refund and the chain has its own copy of the settlement; either side gives up on a timeout and the leg settles the ordinary way. The payee never counter-signs two refunds of one output. |
| Re-anchor signed twice by the payee | Not closed. The payer broadcasts first, carries at most its cap into a re-anchor, keeps the payee's signed message and stops paying; the remainder can still be held until the two agree ([What a re-anchor puts at risk](#what-a-re-anchor-puts-at-risk)). |
| Re-anchor with wrong amounts, keys, lock time or a reused seq | Both sides rebuild the transaction and the refund from the contract and their own state; a signature over anything else does not verify. |
| Parser attacks | Every wire and file input is bounded before allocation: frames, envelopes, bodies, descriptors, tee responses, faucet traffic, state files, key and schedule files. |
| Non-canonical keys | Every external key passes the strict gate (bcommon `guard.ParsePubKey` behind `keys.ParsePubKey`) before go-sdk: envelope senders, contract identities, descriptor keys, feed queries, the agent's pinned key. |

## Persistence

**PoC simplification.** The core packages keep state in memory and export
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
agent keeps no state file: it rebuilds from the tee, which keeps every
record of the channel in an append-only file beside the payee's
state file (`<channel>.json.tee`, one record a line, synced before the
state file is written, so the state never names an envelope the tee
lacks). The state records how many records it covers: only those are
served, and a restore cuts the log back to that count (records flushed
before a crash stopped the state write, or a torn tail, are dropped and
numbered again), so no served record is ever lost or renumbered. A payee
state without its tee log, or whose log is short of that count, is
refused at restore. Each
record carries the payee's chain tip when it was appended, so an agent
reading history judges a commitment's refund window as the payee did. An
agent that finds the tee missing records reports `ErrTeeGap` and holds its
gate (stale, then throttled, never dropped).

## The simulation's invariants

Contract propose, reject with counter, accept; refund counter-signed before
funding; the opening commitment is pure prepaid credit; both stations restart from
their state files mid-run and carry on; every period reconciled to the same
summary hash on both sides; tolerance flags exactly on the out-of-tolerance
periods; one dispute raised after three flagged periods; funded throughout
while the payer's meter reads low within tolerance; a lapse throttles
delivery and a top-up restores it; periodic settlements on jittered
triggers with leg rolls; every settlement SPV-verified by the payer; a
settlement mined with the MCH payload; one leaf proven to an auditor against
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
stations every period; the sovereign halves funded; every net transaction
the same on both stations, proven by its Merkle proof to both, to a fresh
key; the link closed
once the period holding the close time was reconciled and paid; the net
payments through that period summing to the reconciled difference.
