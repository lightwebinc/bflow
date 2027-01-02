# Configuration

Settings for every bflow command. Settings are command-line flags. The
only files are the contract, rate schedules, key files and the station's
host config. The only environment variables are the usage tee's
credentials ([Meter specs](#meter-specs)). The tables match each command's
`-h` output.

Rates, deposits, fees and limits on this page are examples, not commercial
terms ([seams.md](seams.md)). Flags whose help says "test chain only" are
for development and tests.

## Install

```sh
go install github.com/lightwebinc/bflow/cmd/...@latest
```

GitHub Releases has a tarball per platform,
`bflow_<version>_<os>_<arch>.tar.gz`, for linux and darwin on amd64 and
arm64. Each holds every command plus `LICENSE`, `NOTICE`,
`LICENSE-THIRD-PARTY` and `README.md`. Check it against the release's
`SHA256SUMS`. Release binaries are pure Go (no cgo), so they use the `go`
signature backend. There is also a [container image](#container-image).

| Command | What it is |
| --- | --- |
| [`bflow-payee`](#bflow-payee) | the payee daemon: payment lane, one station per channel, feed and tee |
| [`bflow-payer`](#bflow-payer) | the payer daemon |
| [`bflow-agent`](#bflow-agent) | the verify-only edge agent; it holds no private key |
| [`bflow-station`](#bflow-station) | a station with one channel per neighbor |
| [`bflow-claim`](#bflow-claim) | settles a channel's open leg for the payee |
| [`bflow-audit`](#bflow-audit) | checks a channel's settlements, with no key |
| [`bflow-sweep`](#bflow-sweep) | collects a station's commitment tokens into its wallet |
| [`bflow-sim`](#bflow-sim) | the end-to-end simulation, the local test chain and an example contract |
| `bflow-rxmeter` | a consumer's own receive counter ([rxmeter/README.md](../rxmeter/README.md)) |

## Networks

By default bflow runs on a local test chain, for development and tests.
`bflow-sim chain` serves it on loopback, and `bflow-sim` runs one in
process. Its faucet mints every coin. Flag and package names call it the
lab chain (`-lab-key`, `-lab-mine`, `labchain`).

`-header-source` runs on a real chain instead
([A real chain](#a-real-chain)). This mode has been run on a private test
chain with real proof of work, not yet on mainnet or the public testnet.

Two rules apply to every command:

- **Loopback only.** Every listen address, payment lane, tee, local chain
  and wallet is a `host:port` whose host is a loopback IP literal
  (`127.0.0.1` or `[::1]`). Names, even `localhost`, are refused at start
  (`labchain: address is not a loopback IP literal`). A `bgw-tap` or
  `flow5-tap` URL must be plain `http` to a loopback IP. Two things may be
  on other hosts:
  - a `usage-tee` URL over `https` ([Meter specs](#meter-specs)); plain
    `http` stays loopback only;
  - the payee's tee read by `bflow-agent -tee` over `https`
    ([The payee's tee over https](#the-payees-tee-over-https)); plain
    `http` stays loopback only;
  - a real chain's broadcaster, chain view, and a header source whose
    headers are checked ([A real chain](#a-real-chain)).
- **Exit codes.** `2`: a flag or input refused before the command runs.
  `1`: a failure while running (for `bflow-sim`, a failed invariant). `0`:
  a normal finish. The daemons and `bflow-sim chain` also exit `0` on
  SIGINT, the image's stop signal.

## Shared flags of the daemons

`bflow-payee`, `bflow-payer` and `bflow-agent` share these.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-key-file` | none | identity private key file |
| `-lab-key` | none | a test identity derived from a label (`payer`, `payee`, ...) |
| `-chain` | `127.0.0.1:18332`; none on the agent | the local test chain's API (`bflow-sim chain`) |
| `-header-source`, `-regtest` | none | run on a real chain ([A real chain](#a-real-chain)) |
| `-schedule` | the example schedule | a `bflow-rates-v1` rate-schedule file; repeatable |
| `-meter` | `none` | the meter adapter ([Meter specs](#meter-specs)) |
| `-tick` | `1s` | step interval (payee, payer) or follow interval (agent) |
| `-session` | `brc103` | the payment lane's session: `brc103` or `plain` |
| `-sig-backend` | native when compiled in, else `go` | `native` or `go` |

- `-key-file` holds one line of 64 lowercase hex characters (32 bytes). The
  file is at most 256 bytes and must be mode 0600 or tighter. A file that
  group or others may read or write is refused.
- Give either `-key-file` or `-lab-key`, never both and never neither.
  `bflow-agent` takes neither: it holds no private key.
- The payer takes every deposit from the `-chain` faucet. On the agent,
  `-chain` is optional and only reads the chain tip for the refund window.
  `-chain` cannot be combined with `-header-source`.
- With `-schedule`, a daemon holds only the listed schedules. List every
  schedule the contract pins.
- `-tick` must be positive. Zero or less panics at start.
- `-session brc103` is BRC-103 mutual authentication. The payer accepts only
  the contract's payee key. The payee binds each connection to the key the
  payer's handshake claims. It treats that key as proven once the payer's
  first signed message verifies. It refuses envelopes signed by any other
  key. Certificates are carried but never required.
- `-session plain` is the bare loopback lane with an envelope nonce window
  ([protocol.md](protocol.md#identity-and-session)). Payee and payer must
  use the same session. `bflow-agent` has no `-session`.
- `-sig-backend native` in a binary built without `-tags bdk` is an error.
  It never falls back silently.

## bflow-payee

The payee daemon. It listens on the payment lane, runs one station per
channel, and serves the funded-state feed and the tee. It holds the payee
key, which also stands in for the claim and treasury keys.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-listen` | `127.0.0.1:9600` | the payment lane |
| `-http` | `127.0.0.1:9601` | serves `GET /v1/funded` (the feed), `GET /v1/tee` (for agents) and `GET /metrics` ([Metrics](#metrics)); empty disables them |
| `-feed-file` | none | also write the feed to this file every tick |
| `-state-dir` | none (memory only) | one state file per channel, resumed on restart |
| `-terms-dir` | none | the agreement documents this payee holds ([Version 5](#version-5-agreement-documents-and-party-limits)) |
| `-escalations` | none | append escalation records to this file |
| `-throttle-bps` | `8333` | the feed's throttle, bytes per second |
| `-closed-grace` | `1h` | how long a closed channel stays listed in the feed |
| `-lab-mine` | `true` | mine blocks after each broadcast (local test chain) |
| `-settle-delay` | `30s`, at most half the period | how long a period waits for its meter record |
| `-meter-lag` | `-1` (auto) | whole periods the meter's records arrive late |
| `-no-reanchor` | off | sign no cooperative re-anchor |
| `-subject-owners` | none | the subject owners document, a file or an `https` URL ([Subject owners](#subject-owners)) |
| `-subject-owners-refresh` | `1m` | with a URL: how often it is fetched again |
| `-settle`, `-chain-view` | none | real chain only ([A real chain](#a-real-chain)) |
| `-wallet`, `-wallet-budget`, `-wallet-clear-hold` | none | real chain only, optional: a wallet for owed credit returns |

- State files are named `<channel id>.json`. A file that does not restore
  is logged, kept on disk and retried. It is never deleted.
- Escalation records are one canonical JSON line each. This file is the
  durable-path seam.
- The feed's packet rate when throttled is fixed at 10 per second.
- `-closed-grace 0` means the default. A consumer treats a channel the feed
  does not list as not funded.
- `-lab-mine` mines `confirmation_depth` blocks. It is off on a real chain,
  and setting it there is refused.
- `-no-reanchor`: every leg settles once the payer funds the next leg with
  new coin. Under a version 5 contract the payee also refuses a re-anchor
  above the contract's `reanchor_cap_bp` with `REANCHOR_REFUSED`.
- `-wallet` funds an owed credit return that the channel's tokens and the
  payee's credit change do not cover. `-wallet-budget` caps that per
  channel. `-wallet-clear-hold` releases a wallet hold. On the local test
  chain the faucet does this.

### Waiting for the meter record

A period waits for the meter's record until its end, plus `-meter-lag`
periods, plus `-settle-delay`. With the record in, the period closes 2 s
after its end. Without it, the period closes when the wait ends. Only the
close and the summary wait. The feed follows the live meter.

After a stop, or an outage of the meter, a period also waits until the meter
has read its source past the period's end (`usage-tee`, `bgw-tap` and
`flow5-tap`). If the meter gets no further for the wait of a silent meter, the
log says `meter_behind` and the period closes with what was read. Use the
payee reported late is not held against the payer for that same wait; then the
log says `backlog` if use is unpaid ([rules](architecture.md)).

Do not go back to an older release after an outage of more than 4 periods.
v0.12.0 and older refuse the state file then (`period 12 is more than 4 past the
open period`). The file is kept: start this release or a later one again, and
do so before the refund lock time of the open leg, or its deposit can go back
to the payer with use unpaid.

- The record is an accepted reading that covers the period's end. It starts
  before that end and ends at or after it. A reading wholly in the next
  period does not count.
- Only an in-channel reading, at most one period past now, counts.
- Keep `-settle-delay` above the meter path's delay, for example an
  aggregator tee scraped every 15 s. If a period closes before its record
  arrives, that use moves into the next period. The station logs
  `late_record` once per late period. Reconciliation flags the period where
  the gap opens.
- Left unset, `-settle-delay` is 30 s or half the contract's period
  (`settlement.interval_sec`), whichever is shorter. A channel with
  5-second periods waits 2.5 s. A period of 60 s or more keeps 30 s.
- Set by hand, `-settle-delay` must be at least 0 and under the contract's
  period. A negative value stops the command. A channel whose period is not
  longer is refused.
- `-meter-lag` is how many whole periods after a period's end the meter's
  source ships that period's record. `-1` means `1` for `usage-tee` and `0`
  otherwise. The most is `3`.
- The 1BSV listener in channel mode (aligned and stamped) ships each record
  at the period's end plus its `-meter-grace` (10 s). Older listener
  releases ship it at the next period's end.
- With older releases, a lag of `0` lands every edge record after its period
  closed, so it is booked into the next period. The payee's cumulative then
  trails the payer's by one period of use. The payee logs `late_record`
  each period. Reconciliation flags the period where the gap opens
  (10,000 bp, since the payee has nothing for it). It also flags any period
  where use changes beyond the tolerance.
- A lag of `1` is safe for both, since the wait ends as soon as the record
  is in. A lag of `0` suits the newer listener only while `-settle-delay`
  stays above its grace plus the tee path's delay.

### Owed credit returns

Sometimes the payee cannot return prepaid credit when it settles. That
credit is then owed back, and the payee returns it later on its own
([protocol.md](protocol.md#prepaid-credit)). It pays first from the
channel's tokens and its credit change, then from the wallet.

- On a real chain without `-wallet`, such a return waits and is logged. The
  audit reports the credit as still owed. Only
  `bflow-claim -write-off-owed` stops it.
- A return not mined within 6 blocks is bumped once by a child transaction
  from its change.
- A refund or return that the broadcaster refuses is kept and sent again: a
  broadcaster can refuse a transaction it took. It is replaced only once the
  chain view shows it can never be mined. A refund not taken in 144 blocks
  is given up, so a close ends with the credit owed
  ([protocol.md](protocol.md#prepaid-credit)).
- The payer's next leg waits until the return is mined to depth, or can
  never be mined (`open_deferred`). Until then no new service is paid for.
  A payer that used no service after the last settlement can stop waiting:
  it closes the channel and opens another ([Closing](#closing)). The payer can replace
  an open that goes stale while it waits only with `-refund-blocks` of at
  least twice the payee's minimum refund window plus 3.
- After 144 blocks the return lapses (`credit_return_lapsed`): the operator
  may write the credit off. The return is still sent.
- A state file of an earlier version may hold a next leg opened before the
  return was mined. Such a return is late (`credit_returned_late`).
  The payee keeps the leg's net and deducts the return from the next credit
  due. The close and every own settlement pay at least the floor plus the
  late returns. The payer's commitments target the floor, plus the late
  total, plus headroom.

### Lost settlements

A leg can be taken by the payer's refund after the payee settled it: the
payee was away while the refund lock time passed, or the network dropped
the settlement. That settlement can never be mined, and every credit refund
and next leg behind it waits.

- The payee gives it up by itself (`settlement_lost`) once the chain proves
  that the payer's refund spent the leg, mined to `confirmation_depth`.
  Nothing else counts as proof: no status, no error and no waiting time
  ([protocol.md](protocol.md#a-settlement-that-can-never-be-mined)).
- The proof needs a chain view that says which transaction spent an output.
  Without one, or when the log says the channel needs the operator, look up
  the leg's funding output in a block explorer. If the payer's refund spent
  it, stop `bflow-payee` and run `bflow-claim -write-off-settlement <leg>
  -refund-txid <txid> -why ...`.
- **Keep `bflow-payee` running after a close until it logs
  `settlement_verified`.** `channel closed` only means that the settlement
  was sent. If the network drops it, only a running payee sends it again. At
  the refund lock time the payer's refund takes the deposit, and nothing
  pays for the last leg.
- While a settlement the chain took stays unmined, the payee logs
  `settlement_unmined`: once a few blocks after it should be at depth, and
  once shortly before the payer's refund can be mined. A restart repeats
  neither. The settlement is sent at every step meanwhile. On the second
  warning, check the broadcaster, or send the transaction through another.
- `bflow-audit` reports the loss from either side's state file: `the channel
  is closed with N sat paid of the M sat metered`, exit status `1`.
- State files of v0.11.0 and earlier may hold a dropped settlement without
  its raw transaction, so it cannot be sent again. The same two rules apply.

**When the channel stops for good.** One known sequence leaves the two sides
on different bases: the payee returns owed credit while it has not heard that
the next leg was funded, and the payer has already signed on that leg. The
payer logs `credit_return_refused` (the leg after "holds commitments signed
on the old base"), the payee refuses each later commitment
(`bad_signature`), and no new service is paid for. Nothing is paid twice. To
recover:

1. Keep the payer running until its refunds of the open legs are mined.
2. Stop both sides.
3. Open a new channel, with a new state file on both sides. Keep the old
   files as the record of the old channel.

**When the payer opens no further leg.** A payer that could pay nothing on
the next leg does not fund it. It logs `open_held` once with the reason, and
goes on by itself when the cause is gone. There are two causes:

- The deposit is too small for the best commitment already signed. Start the
  payer again with the `-deposit` the log names.
- The payee took no commitment on the last two legs. The next leg waits until
  it takes one, or until one of the two deposits is back. Look for
  `commitment_refused` in the payer's log.

Releases up to v0.12.0 could lose a leg's base after light use on a large
deposit, and then funded a new leg about every block. Upgrade and start the
payer with the same state file: it puts the base right (`base_repaired`) and
goes on. The deposits of the extra legs come back at their refund lock times.

### Admission

The payee accepts any valid contract that names it and pins a schedule it
holds, within subject ownership and its admission limits. It makes no
counter-proposals. A proposal that pins a schedule it does not hold is
rejected with `rate_schedule_not_held`. A version 5 proposal that names an
agreement document not in `-terms-dir` is rejected with `terms_not_held`,
and one whose party limits are looser than the payee's own with
`party_limits_not_acceptable` ([Version 5](#version-5-agreement-documents-and-party-limits)).
A proposal whose leaf schema the configured meter does not read is rejected
with `contract_not_metered`.

A channel already on file that the configured meter cannot serve carries
nothing until it can. The same holds on a `bflow-station` neighbor with a
`meter`.

- Its gate is closed: the feed lists it `dropped`, reason `no_meter`.
- The payee counter-signs no new leg and signs no re-anchor.
- A commitment over a period that closed with no meter is left unanswered
  (`commitment_deferred`). The payer sends it again.
- What was signed before is still settled: the payee settles its best
  commitment before the leg's refund can be mined at the latest, net payments
  go out, and the payer can close.
- The meter is tried again every step. The log says `no_meter` and then
  `meter` when it serves the channel again, and [the metrics](#metrics) show it.

`-meter none` is the operator's choice to count nothing, and changes none of
this. A meter that was made and whose source does not answer is not this case:

- Its errors are logged, and it is asked again every step.
- After `stale_windows` credit windows with no usable answer the log says
  `meter_silent` with the cause and the feed lists the channel `throttled`, reason
  `meter_silent`. It is never dropped for this alone. With short periods the
  wait is at least two periods and at least 15 seconds.
- Only time in which the meter was asked counts. A suspended host, or a clock
  set forward, does not throttle a channel: each failed poll adds at most a
  quarter of the wait. So it takes at least five failed polls in a row, also
  when they are far apart.
- Started with `-meter none`, or with no meter for the neighbor, a channel
  that was throttled for this is throttled no more.
- Cause `no_answer`: the meter cannot be read. Cause `records_refused`: the
  tee answers, but this channel's records have the wrong period length or no
  channel totals, so nothing is counted. The newest record of each edge
  decides. This ends with the edge's next good record, or when a period passes
  with no new refused one (two periods if it was not the only one), so one
  stray record throttles nobody. The period is the record's own if that is
  longer, and half of it more is given for a late record.
- Of two edges on one channel, one that sends only bad records keeps the
  channel throttled, whatever the other sends: part of the use is not counted.
- An answer with no new record counts, so an idle customer is not throttled.
  The same holds for an idle `usagerecord` pipe that a process holds open for
  writing; one that nobody writes is `no_answer`.
- The gate recovers at the first usable answer (`meter` in the log).
- On a paying half, and in `bflow-payer`, which have no gate, it is only
  said.

The admission limits (`station.Limits`) are fixed in code:

- 4,096 stations;
- 64 unfunded contracts, at most 2 per payer;
- 4 accepted contracts per connection;
- a contract never funded expires after one hour.

### Subject owners

A subject is a consumer id, a publisher key or a link id. By default a
payee holds a subject for the first payer whose open channel names it
(`subject_held`). A `gateway-v1` subject must be the payer's own key
(`subject_not_payer`).

With `-subject-owners`, the operator's records decide. A broker or portal
writes a document that lists, for each payer identity key, the subjects it
may name. A proposal that names any subject not listed for its payer is
rejected with `subject_not_owned`. A payer the document does not list owns
nothing. The `subject_held` rule still applies on top.

```json
{"v":1,"owners":{
  "02<64 hex>":["consumer-7","consumer-9"],
  "03<64 hex>":["link-12"]
}}
```

| Member | Rule |
| --- | --- |
| `v` | `1` |
| `owners` | payer identity key to its subjects |
| key | 33-byte compressed key, 66 lowercase hex characters, through the strict key gate |
| subjects | a list; each 1 to 128 bytes of printable ASCII without spaces; no duplicates |

- Canonical or plain JSON. Duplicate keys, unknown members and other
  versions are refused. At most 16 MiB.
- With this flag set, a `gateway-v1` publisher that pays for itself must
  list its own key.
- A bad document at start exits 2.

**Reload.** SIGHUP reloads the document. A file is also reloaded on a
proposal after its modification time or size changes; proposals check it
at most once a second. A URL is
fetched again every `-subject-owners-refresh`. A reload swaps the whole
table at once. A reload that fails is logged and keeps the last good
table. Write the file to a temporary name and rename it into place.

**From a service.** `-subject-owners https://...` fetches the same
document with `GET`. Plain `http` is allowed on a loopback address only. A
URL may not carry credentials or a query.

| Variable | Meaning |
| --- | --- |
| `BFLOW_OWNERS_TOKEN` | sent as a bearer token on every fetch |
| `BFLOW_OWNERS_CA` | the CA that signs the owners server's certificate; unset: the system roots |
| `BFLOW_OWNERS_CERT`, `BFLOW_OWNERS_KEY` | a client certificate and its key, for mutual TLS; set both or neither |

The fetch uses TLS 1.3, ignores proxy settings and does not follow
redirects. It must answer `200` within 10 seconds.

`bflow-station` does not take this flag. It admits only its configured
neighbors, each pinned by key (`not_a_neighbor`).

## bflow-payer

The payer daemon. It proposes the contract and funds each leg: from the
faucet on the local test chain, or from a BRC-100 wallet on a real chain. It
meters, reconciles and commits. It checks every settlement by SPV, takes
refunds, and closes.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-payee` | `127.0.0.1:9600` | the payee's payment lane; redialed every tick while down |
| `-contract` | none | the proposal: a canonical contract file, version 3, 4 or 5 ([Contract file](#contract-file)) |
| `-state` | none, **required** | the payer's state file |
| `-terms-dir` | none | the agreement documents this payer holds ([Version 5](#version-5-agreement-documents-and-party-limits)) |
| `-deposit` | `100000` | satoshis per leg |
| `-refund-blocks` | `144` | refund lock time above the tip, in blocks |
| `-reanchor` | off | settle by cooperative re-anchor |
| `-reanchor-cap` | `10` | with `-reanchor`: the most a re-anchor may carry on, in percent of `-deposit`; a version 5 contract's `reanchor_cap_bp` replaces it |
| `-close-after` | `0` (never) | close the channel this long after start |
| `-credit-wait` | `72h` | how long to run on after the close while the payee has yet to return credit; then exit `3`. `0`: do not wait ([Closing](#closing)) |
| `-accept-counter-schedule` | none | accept a counter-proposal that only switches to this rate-schedule ref; repeatable |
| `-lab-mine` | `true` | as on the payee |
| `-payee-lag` | `-1` (auto) | whole periods the payee's summaries lag (its `-meter-lag`) |
| `-payee-settle-delay` | `30s`, at most half the period | the payee's `-settle-delay`; set by hand, it must be under the contract's period |
| `-settle`, `-chain-view`, `-wallet`, `-wallet-budget`, `-wallet-clear-hold` | none | real chain only ([A real chain](#a-real-chain)) |

- A `-contract` with a `channel_id` of 64 zeros draws a fresh one. The flag
  is ignored once the state file exists.
- A state file whose channel is closed takes no new contract. Given
  `-contract`, the payer stops with `channel closed` and names the file.
  Give a new `-state` path to open a channel on the new contract. Without
  `-contract`, the payer resumes, sees the channel closed and exits `0`.
  While the payee has yet to return credit, or a leg still holds its
  deposit, the payer does start on the closed file, and says in its first
  lines that `-contract` is not used.
- A leg can still hold its deposit when the channel closes. The payer then
  runs on, or starts on the closed file again, until the refund is mined to
  depth. The log names the leg, its deposit and the block from which the
  refund can be mined. Only a running payer sends the refund. A deposit the
  chain shows spent by another transaction, to depth, is not waited for.
  `-credit-wait` counts from when no deposit is out.
- The payer also steps while the payee cannot be reached or the receive
  counter does not answer, so a refund goes out at its lock time. Until the
  counter has been read once, no period closes and nothing is committed.
- The state file is written atomically after every step and message. If it
  exists, the payer resumes.
- For `-deposit` and `-refund-blocks`, `0` means the default. Value shaping
  is left to the operator. The payee refuses a refund lock below the larger of
  6 and `confirmation_depth` + 3 blocks. Under a version 5 contract the
  bound is its `min_refund_blocks`, and a `-refund-blocks` below it stops
  the payer at start.
- Without `-accept-counter-schedule`, the payer refuses any counter that
  changes pricing, segments, enforcement, settlement, the dates, the party
  limits or the agreement documents. It never accepts a counter that changes the channel, the
  parties, the arrangement or the contract version, one that names a
  document it does not hold, or one that loosens a party limit past both
  its own setting and its own proposal (`party_limits_not_acceptable`).

### The smallest deposit

A leg must hold the roll margin (twice `prepay_cap_sat`), the settlement fee
of 300 and one more `prepay_cap_sat`, which the payer may commit ahead of what
is used. With less, a busy leg is replaced as soon as it is funded, and about
every block takes a new deposit from the wallet. So the smallest deposit is
three times `prepay_cap_sat` plus 300: 30,300 for a cap of 10,000, and 3,300
for a cap of 1,000. Well above it is better: each leg costs transactions.

- A new channel with a smaller `-deposit` is refused (exit 2). The error names
  the smallest accepted value.
- With the state file of an open channel the payer warns with the same value
  and runs on, so that the channel can be closed and its deposits come back.

### Re-anchor

With `-reanchor`, when the payee asks to settle, the rest of the leg's
deposit becomes the next leg inside the settlement itself. No new coin is
needed and there is no wait for a block. The payer funds a new leg instead
when:

- the payee does not take the re-anchor within 30 seconds (under a version
  5 contract, within at most one credit window);
- the payee refuses it with `REANCHOR_REFUSED`;
- the re-anchor would leave less than a settlement fee plus the roll margin
  (twice `prepay_cap_sat`);
- it would carry on more than `-reanchor-cap` (1 to 100). Under a version 5
  contract the cap is its `reanchor_cap_bp`, in basis points of the leg's
  deposit, and `0` forbids re-anchors.

With a deposit below about 20 times `prepay_cap_sat`, nothing passes both
limits at the default cap, so every settlement funds a new leg.

Re-anchor is off by default. A payee that signs the settlement twice can
hold up what a re-anchor carries on
([protocol.md](protocol.md#what-a-re-anchor-puts-at-risk)).

### Closing

`-close-after` closes the channel after the given time.

- The close pays the final settled floor: what both sides have reconciled when
  it is signed. With a leg funded, `bflow-payer` signs it at once, and service
  in the running period is not in it: stop the service first. With nothing owed
  above the leg's base, it pays the 21 sat close token. Prepaid credit above the floor is
  not paid. The payee returns credit that an earlier roll carried on.
- The payee may refuse the close as not final (`close_not_final`). It has
  then reconciled a later period, or holds late owed returns the payer has
  not verified yet. The payer signs again over that period, or after it
  verifies them.
- A close that is not yet possible is retried every tick. For example, a
  leg that has just rolled owes nothing yet.
- With every leg settled and none funded, the channel closes without a
  transaction.
- If service was used after the last settlement, in the running period too,
  that close is refused: only
  a next leg can pay for it, and the next leg waits for a return of credit
  that is not mined. Leave both sides running: once the return is mined, or
  can never be, the next leg opens, pays and closes. Or stop the payer: it
  has no deposit in the channel then. The channel stays open on file, the
  payee is not paid for that service, and its daemon still sends the return.
- A close of a leg the payee had settled by itself is dropped. The payer
  asks again until the channel is closed.
- The payer exits `0` once the channel is closed. If the payee has yet to
  return credit, the payer says how much and runs on until it has verified
  the return, for at most `-credit-wait` (72 hours by default). It then
  exits `3` and says what is still due. The payee's operator may have
  written the credit off, and no message tells the payer so: ask them. It
  can be started again with the same `-state` to go on waiting, also with
  `-contract`, which is then not used. Where a service manager restarts the
  payer on failure, exclude status `3`.
- Opt a 1BSV channel-mode consumer out first. Close only after the boundary
  the broker returns for the opt-out has passed. Otherwise the edge agent
  serves the channel as `dropped`/`closed`, and delivery to the consumer is
  refused until the opt-out takes effect (up to two periods).

### Payee lag

Until `-payee-lag` periods pass, an own summary waiting for the payee's
holds no commitment and is not sent again. `-1` means `1` with a
`usage-tee` meter and `0` otherwise. With a `usage-tee` meter it must be at
least `1`; `0` stops the command.

With a `usage-tee` meter, the payer holds each period's close until the
payee's summary for that period is in or overdue. Overdue means the lag,
`-payee-settle-delay` and the grace have passed, and the link has then been
up for 5 s. On a link that keeps dropping, those 5 s are summed over its
connections.

The payee marks a subject `off_channel` for a period when the edge's
records show it was off the channel. The payer then caps its own volume of
that subject at the payee's (the rise of the payee's signed cumulatives). A
mark that arrives later is taken back at the next close. The payer's own
counter stamps every period, so only the edge's records can show a period
off the channel ([architecture.md](architecture.md)).

`-payee-settle-delay` matters because a payee's summary of a period with a
late record comes that much later. The payer waits that much longer before
it treats the summary as overdue. Left unset on both sides, it follows the
payee's own default: 30 s or half the period, whichever is shorter.

### Fixed in code

These are example values in `station.Policy`:

- Fees: settlement 300, refund 200 and funding 100 satoshis.
- Headroom: `lookahead_periods` + 2 periods of recent spend, within
  `prepay_cap_sat`.
- The opening commitment, before any period is reconciled, is the whole
  `prepay_cap_sat`. It is prepaid credit, not payment. The gate wants what
  is owed plus `lookahead_periods` of spend. So at a rate above
  `prepay_cap_sat` / (1 + `lookahead_periods`) per period, the opening is
  throttled. Size the cap above that.
- Credit refund fee rate: 100 sat/kB (`CreditFeePerKB`), paid from the
  payee's share. A refund below 20 sat after the fee is not sent. It is
  recorded and logged as `credit_unsent`.
- Period grace: 2 s.
- Under `net-settle`, the net payer pays the settlement fee on each net
  transaction. It asks its wallet for three fees more than the net. That
  leaves room for two replacements on the same coin, each with a higher
  fee. The net payee sets no fee floor: a net transaction counts once it is
  mined and proven. A net-settle half opens no leg, so the wallet budget is
  not checked against a leg's need.

## bflow-agent

The verify-only edge agent. No flag loads a private key.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-payee-key` | none, **required** | the operator's payee identity key, 33-byte compressed hex |
| `-channel` | none, **required** | a channel id, 64 hex; repeat once per channel, at most 256 |
| `-meter` | none, **required** | the agent's own meter ([Meter specs](#meter-specs)) |
| `-follow-timeout` | `5s` | time limit on one channel's tee read and meter poll per tick |
| `-tee` | `127.0.0.1:9601` | the payee's tee: its `-http` address on loopback, or an `https` URL ([The payee's tee over https](#the-payees-tee-over-https)) |
| `-http` | `127.0.0.1:9602` | the agent's own feed, `GET /v1/funded` |
| `-feed-file` | none | also write the feed to this file every tick |
| `-stale-after` | one contract period | tee silence before the gate holds |
| `-escalations` | none | as on the payee |
| `-throttle-bps` | `8333` | as on the payee |
| `-closed-grace` | `1h` | as on the payee |

- `-payee-key` is pinned and must pass the strict key gate.
- One feed lists every `-channel`.
- `-meter none` must be given explicitly. It verifies nothing owed. A
  channel whose contract the adapter cannot meter is held throttled
  (`no_meter`). One whose meter gives no usable answer is throttled
  (`meter_silent`) after the same wait as on the payee, and goes on when the
  meter answers. A restart of the agent starts that wait again. Meanwhile a
  payer that has not paid what the payee reported lapses all the same.
- Channels are followed one after another. So N slow channels can delay a
  tick by up to N times `-follow-timeout`. The feed then ages: the listener
  holds, then throttles.
- After `-stale-after`, the hold lasts the contract's `stale_windows` credit
  windows (one for contract v3). Then a funded payer is throttled, never
  dropped.

With `-header-source` (and `-regtest` for a private test chain), the agent
reads the chain tip for the refund window from that header source instead
of `-chain`. It takes no broadcaster, chain view or wallet. It sends nothing
and holds no coin.

The agent builds its meter once the tee has shown it the contract. It keeps
no state file. It rebuilds from the tee, which keeps every record of the
channel, so a restart reads each channel again from its first record. Until
it has caught up it holds a payer's state for one period and
`stale_windows` credit windows, then throttles. It drops only a payer that
the payee's signed reports show has not paid ([protocol.md](protocol.md#enforcement)). The
feed answers 503 until every channel has done one of these:

- read the tee to its end;
- been found unknown to the tee (404). It is asked again every tick.
- been found missing records (`ErrTeeGap`). This is a fault on the payee's
  host, and the channel's gate holds.

### The payee's tee over https

In channel mode the payee often runs off the edge host. The agent then
reads its tee over `https`. The payer or the payee signs every tee record,
and the agent checks each one, so the transport adds no integrity. `https`
adds access control and confidentiality.

| `-tee` | Transport |
| --- | --- |
| `127.0.0.1:9601` or `http://127.0.0.1:9601` | plain `http`, loopback IP literal only (the default) |
| `https://tee.example.com:8443` | TLS 1.3 to any host; an optional path prefix is kept (`https://host/edge` reads `/edge/v1/tee`) |

| Variable | Use |
| --- | --- |
| `BFLOW_PAYEE_TEE_CA` | CA file that verifies the tee's server certificate; required for `https` |
| `BFLOW_PAYEE_TEE_CERT`, `BFLOW_PAYEE_TEE_KEY` | the agent's client certificate and its key (mutual TLS); set both or neither |
| `BFLOW_PAYEE_TEE_TOKEN` | sent as a bearer token on every read |

- An `https` tee needs the client certificate, the token, or both.
- The agent refuses at start: plain `http` to a host off loopback, `https`
  with no CA, a certificate without its key, TLS variables with a plain
  `http` tee, and a URL with credentials or a query.
- A server below TLS 1.3, or one the CA does not verify, fails every read.
  The gate then holds as for any tee it cannot read.
- Keys and tokens come only from the environment, never from flags.
- Reads keep the loopback limits: 10 s per read, a bounded response, no
  redirects.

The payee's `-http` listener stays on loopback. Put a TLS reverse proxy in
front of it on the payee's host, and expose only `GET /v1/tee`. An NGINX
example with mutual TLS and an optional token:

```nginx
server {
    listen 8443 ssl;
    server_name tee.example.com;
    ssl_protocols TLSv1.3;
    ssl_certificate        /etc/nginx/tee/server.pem;
    ssl_certificate_key    /etc/nginx/tee/server.key;
    ssl_client_certificate /etc/nginx/tee/agents-ca.pem;
    ssl_verify_client      on;

    location = /v1/tee {
        limit_except GET { deny all; }
        # Optional: also require the agent's BFLOW_PAYEE_TEE_TOKEN.
        if ($http_authorization != "Bearer example-token") { return 401; }
        proxy_pass http://127.0.0.1:9601;
    }
    location / { return 404; }
}
```

The agent on the edge host:

```sh
export BFLOW_PAYEE_TEE_CA=/etc/bflow/tee-ca.pem
export BFLOW_PAYEE_TEE_CERT=/etc/bflow/agent.pem
export BFLOW_PAYEE_TEE_KEY=/etc/bflow/agent.key
export BFLOW_PAYEE_TEE_TOKEN=example-token
bflow-agent -payee-key "$PAYEE_KEY" -channel "$CHANNEL" \
    -tee https://tee.example.com:8443 -meter usagerecord:records.jsonl
```

## bflow-claim

Settles a channel's open leg for the payee. Use it when a payer is gone and
its channel should settle now. The claim:

1. completes the smallest commitment the payee holds on the open leg that
   covers the settled floor (the latest reconciled period, rated);
2. writes it to the state file;
3. broadcasts it with a credit refund, which returns what it pays above the
   floor to the payer's `"<channel_id> credit-refund <leg>"` key;
4. waits until the chain proves it to the contract's `confirmation_depth`.

Commitments are the settled floor plus prepaid credit. Settlement pays the
floor, and unused credit returns to the payer
([protocol.md](protocol.md#close)).

Stop `bflow-payee` first. One process at a time owns a state file, so the
claim is refused (exit `2`) while the payee daemon holds its state
directory. Running the claim again is safe.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-state` | none, **required** | the payee's state file of the channel, `<state-dir>/<channel id>.json` |
| `-key-file`, `-lab-key` | none | the payee's identity key, as `bflow-payee` takes it |
| `-schedule` | the example schedule | rate-schedule file; repeatable |
| `-chain` | `127.0.0.1:18332` | the local test chain |
| `-header-source`, `-regtest`, `-settle`, `-chain-view` | none | a real chain, as on the payee ([A real chain](#a-real-chain)) |
| `-wait` | `0` | how long to wait for the claim to be proven to depth |
| `-poll` | `5s` | how often to ask the chain while waiting |
| `-lab-mine` | `false` | mine `confirmation_depth` blocks after the broadcast (local test chain) |
| `-write-off-owed <leg>` | none | claim nothing; write off the credit still owed back on that leg |
| `-write-off-settlement <leg>` | none | claim nothing; record that this leg's settlement can never be mined |
| `-refund-txid <txid>` | none | with `-write-off-settlement`: the payer's mined refund of the leg, checked on the chain |
| `-force` | off | with `-write-off-settlement`: write it off without proof of the refund. The chain view must still answer that the settlement is not mined. If the settlement is mined after all, the payer pays the same use twice |
| `-why` | none | with either write-off, **required**: the reason, kept in the state file |

`-write-off-owed` records the owed credit as not returned
(`unreturned_sat`, an audit finding), with the `-why` reason. The leg's
tokens are released to the sweep. The payee returns owed credit on its own.
A write-off is the operator's choice to stop, for example with no wallet,
every return refused, or a return never mined. It is refused:

- while a return of the leg is on its way and not lapsed (144 blocks after
  it went to the chain);
- when nothing is owed on the leg.

If a lapsed return is mined after all, what it returns is taken back from
the amount written off.

`-write-off-settlement` is for a settlement the payee cannot prove lost by
itself ([Lost settlements](#lost-settlements)). The credit refunds, the next
leg and the close behind it then go on without it, and what it would have
paid is paid by the next leg, if there is one. It is refused:

- before the leg's refund lock time;
- while the chain view has the settlement mined;
- when no settlement of the leg waits for the chain;
- without proof that the payer's refund took the leg, mined to
  `confirmation_depth`. The chain view shows it as the spender, or you name
  it with `-refund-txid`. A leg shown as unspent, or a view that does not
  answer, is a refusal: the settlement can still be mined.

`-force` skips only the last check. The chain view must still answer that
the settlement is not mined: a view that does not answer, or whose headers are
behind, is a refusal even with `-force`. Ask again when it answers, or use
another `-chain-view`. If the settlement is mined after all, the payer has
paid it and may pay the same amount again on the next leg.

Exit status:

- `0`: claimed and proven to depth, nothing was owed, or the credit or
  settlement was written off;
- `3`: claimed but not proven within `-wait` (run it again);
- `1` or `2`: an error.

## bflow-audit

Checks a channel's settlements against the chain and the summaries both
parties signed. It holds no key, never writes the state file and never
submits a transaction ([protocol.md](protocol.md#audit)).

| Flag | Default | Meaning |
| --- | --- | --- |
| `-state` | none | a payer's or payee's state file of the channel; read, never written |
| `-schedule` | the example schedule | rate-schedule file; repeatable |
| `-chain` | `127.0.0.1:18332` | the local test chain |
| `-header-source`, `-regtest`, `-chain-view` | none | a real chain; no broadcaster, since the audit only reads |
| `-json` | off | print the report as JSON |
| `-prove` | none | with `-state`: write the proof of one leaf, `<period>:<egress\|ingress>`, and stop; no chain is asked |
| `-out` | standard output | with `-prove`: the file to write |
| `-contract`, `-txid`, `-proof` | none | verify a leaf proof against the usage root of the mined settlement `-txid`, with the contract and no state file |

A settlement can carry prepaid credit above the settled floor, for example
a claim of the newest commitment. The payee returns that credit to the
payer in a credit refund. The audit line of that settlement names the
credit returned. The pass line shows the settlements' total, the credit
returned and the net. The net is what was metered, so it can be below the
claim's cumulative.

A `note:` line says what this side's state file cannot tell, for example
that a return of credit spends a coin it does not know. It is no fault and
does not change the exit status.

Exit status:

- `0`: no finding;
- `1`: findings, or a leaf that does not verify;
- `2`: the audit could not run, for example a bad file, a schedule not
  held, a summary signature that does not verify, or a chain that does not
  answer;
- `3`: the state file records no settlement and there is no finding, so
  nothing was checked on chain. It does not mean that the channel is paid.
  A net-settle channel has no settlement to check. Its payments are made
  outside the channel, and the audit does not compare them with the meter.

## bflow-station

A station with many channels (`station.Host`), on the local test chain or a
real chain. It runs:

- one payee lane for every channel a neighbor pays it on;
- its own payer half for each neighbor it pays;
- the net settlement step of every net-settle link, each period;
- both halves of every link that is [prepaid both ways](#prepaid-both-ways).

`-config` names a JSON host file. Unknown members are refused.

```json
{"lab_key":"station x","chain":"127.0.0.1:18332","listen":"127.0.0.1:9700",
 "state_dir":"/var/lib/bflow-station","step":"1s","lab_mine":true,
 "neighbors":[
  {"name":"p1","key":"<33-byte hex>","relation":"peer",
   "pays":{"contract":"x-p1.contract.json","state":"x-p1.json","addr":"127.0.0.1:9701"}},
  {"name":"c","key":"<33-byte hex>","relation":"customer","standing":false}]}
```

- `step` is how often the daemon steps its channels (default `1s`, at most
  `30s` on a real chain).
- `relation` is `customer`, `provider` or `peer`. A customer without
  `standing` prepays. Every other neighbor net-settles and names `pays`,
  the payer half, unless `discipline` says otherwise.
- `discipline` is `prepay` or `net-settle`. Without it the relation decides,
  as above. `prepay` makes the link [prepaid both ways](#prepaid-both-ways).
- `pays.contract` is proposed when `pays.state` does not exist yet.
  Otherwise the state file is restored. `pays.addr` is the neighbor's
  payment lane.
- `schedule_ref` pins the rate a neighbor's contracts must carry.
- `key_file`, `session` and `schedules` work as for the other daemons. A
  key file must be mode 0600 or tighter.
- `terms_dir` is the directory of agreement documents the station holds,
  as `-terms-dir` on the other daemons.
- The two halves of a link carry the same contract version, and under
  version 5 the same party limits. A proposal whose version or limits differ
  from the attached payer half is rejected (`terms_not_mirror_of_payer_half`).

**On a real chain.** Leave out `chain` and `lab_mine`, and name the parts of
[a real chain](#a-real-chain) instead. Each member has the meaning, the
forms and the rules of the flag of the same name.

```json
{"key_file":"station.key","listen":"127.0.0.1:9700",
 "header_source":"http://127.0.0.1:8090",
 "settle":"arcade:http://192.0.2.10:8080","chain_view":"asset:http://192.0.2.11:8090",
 "wallet":"json+http://127.0.0.1:3321","wallet_budget":500000,
 "state_dir":"/var/lib/bflow-station","step":"10s","neighbors":[]}
```

| Member | Flag | Needed |
| --- | --- | --- |
| `header_source` | `-header-source` | always |
| `settle` | `-settle` | always |
| `chain_view` | `-chain-view` | always |
| `wallet`, `wallet_budget` | `-wallet`, `-wallet-budget` | when any neighbor has `pays`; otherwise optional, for owed credit returns to a prepay customer |
| `regtest` | `-regtest` | on a test chain with no work floor |

- `wallet_budget` is per channel, not for the whole station. Each channel
  keeps its own count in its state file. A net payment asks for the net
  amount and three settle fees, once per try. When the budget is spent, net
  payments wait and the neighbor's gate lapses by the contract. Give a
  larger budget and start again. A `wallet_budget` without a `wallet` is
  refused.
- The count starts at zero in a new `pays.state`. Each new channel to a
  neighbor may take the whole `wallet_budget` again.
- What neighbors pay the station, and the change of its own payments, stays
  at keys derived from the station's key. [`bflow-sweep`](#bflow-sweep)
  collects what neighbors paid. No program here moves the change.
- Without `chain`, `header_source` is required. A config that names both is
  refused.
- Use a longer `step` than on the local test chain, such as `10s`. Every
  period not yet mined costs a few HTTP requests per step. A `step` above
  `30s` is refused at start: the header tip, the payments and the gates are
  looked at once a step.
- A service that does not answer never holds up the station. Steps, gates,
  meters and redials go on for every neighbor. A step waits at most 250 ms
  for each of the broadcaster, the chain view and the header source, and as
  long for each channel's wallet that it asks for a payment. The call goes
  on by itself (30 s at most, 2 minutes for the wallet), and a later step
  takes its answer. Until then, the last answer to the same question may be
  used while it is less than 1 minute old, or for 3 steps when steps are
  further apart. A payment that waits for a service waits alone.
- A header source that cannot be read changes no gate at once. What is
  counted in blocks (overdue payments, stale periods) stands still. The gate
  of a net-settle neighbor stays as it is for `stale_windows` credit
  windows, then throttles until a tip is read again. The gate of a prepay
  customer follows the customer's payments and does not wait for a tip.
  Under version 5 every gate also throttles when the tip has not moved for
  the contract's `header_stale_sec`. Versions 3 and 4 have no such limit.
- The time a station was down does not count as time without a tip. After a
  start the `stale_windows` credit windows count from the start, once:
  another start before a tip was read does not begin them again.
- One payment at a time is asked of each channel's wallet, so a user who
  takes his time holds up only that channel's later payments. A payment the
  wallet makes after the need for it is gone is kept in the state file
  (`coins`) and used for the next payment it covers.
- A daemon that stops asks the wallet for nothing new. If the wallet still
  has a payment to answer, its hold stays on file: look in the wallet, then
  clear it ([Holds](#what-changes-on-a-real-chain)).
- `bflow-station -config <file> -wallet-clear-hold "<key id>"` drops one
  wallet hold, for one start, as the flag does on the payer and the payee.
  The station drops it in the one channel whose state file holds it. It
  exits `2` when no channel holds it.

**Catching up.** A channel whose contract window opened long before the
station started catches up over several steps. Each step closes at most 64
periods, or the periods one step spans plus one if that is more. So the
backlog always shrinks, and requests are answered between steps. A station
sends its summaries at most 64 periods past the last period it has
reconciled. The rest follow as it catches up, without a reconnect. The
same rule brings a link back after an outage of any length
([protocol.md](protocol.md#after-an-outage)).

**State files and locks.** The payee channels live in `<state_dir>/payee`,
locked while the daemon runs. Each `pays.state` is locked too, as
`bflow-payer` and `bflow-claim` lock theirs.

- A second daemon or a payer on the same file is refused (exit 2).
- A `pays.state` inside `<state_dir>/payee` is refused (exit 2).
- A `pays.state` that exists but cannot be read exits 1. Only a missing one
  is proposed anew.

### Prepaid both ways

Two stations can each pay the other ahead instead of settling the net. Each
holds a deposit toward the other, so neither extends credit. Choose it when a
neighbor is not trusted with the
[worst debt](protocol.md#the-worst-debt-of-a-net-settle-link) of a
net-settle link. It costs two deposits, and a few transactions for each leg,
where net settlement costs one transaction a period.

Both stations set `"discipline":"prepay"` for the link:

```json
{"key_file":"station.key","listen":"127.0.0.1:9700","http":"127.0.0.1:9720",
 "header_source":"http://127.0.0.1:8090",
 "settle":"arcade:http://192.0.2.20:8080","chain_view":"asset:http://192.0.2.21:8090",
 "wallet":"json+http://127.0.0.1:3321","wallet_budget":500000,
 "state_dir":"/var/lib/bflow-station","step":"10s",
 "neighbors":[
  {"name":"p1","key":"<33-byte hex>","relation":"peer","discipline":"prepay",
   "meter":"flow5-tap:http://127.0.0.1:9180",
   "pays":{"contract":"x-p1.contract.json","state":"/var/lib/bflow-station/x-p1.json",
           "addr":"127.0.0.1:9701",
           "deposit":200000,"refund_blocks":432,"wallet_budget":2500000}}]}
```

The neighbor's file is the same with the two stations swapped. The payment
lane listens and dials on loopback only. Between two hosts, carry it in a
tunnel: here `127.0.0.1:9701` is the local end of one to the neighbor's
`listen` address.
`pays.contract` is a sovereign contract whose `discipline` is `prepay`.

| Member of `pays` | Default | Meaning |
| --- | --- | --- |
| `deposit` | `100000` | satoshis per leg, as `bflow-payer -deposit` |
| `refund_blocks` | `144` | refund lock time above the tip, as `bflow-payer -refund-blocks`; at least 15 with the default minimum window (twice that window, plus 3) |
| `wallet_budget` | the global `wallet_budget` | the most this channel may take from the wallet over its life; only on a real chain |

All three are refused without `"discipline":"prepay"`. `pays` may be left
out on one side: then only the other station pays.

- **Both stations must agree.** A station refuses a contract of the other
  discipline (`discipline_not_for_relation`). Both logs then say that the
  two stations must set the same discipline. No money moves. Correct the
  setting, and propose again with a new `pays.state`.
- **The budget must cover a leg.** Each leg takes the deposit, a funding fee
  of 100 and 1,000 satoshis. A budget below that stops the start (exit 2).
  The start-up line says how many legs the budget covers or, once some of it
  is taken, how many more.
- **Size the budget for the channel's whole life.** Every new leg takes a
  whole new deposit from the wallet, and the budget counts each one. What a
  leg did not spend comes back to keys derived from the station's key, not to
  the wallet. A quiet half replaces its leg too, once in about
  `refund_blocks` less 10 blocks (at a `confirmation_depth` of 1). When the budget is spent, no leg opens, and
  the neighbor's gate stops this station once the last leg is used.
- **Legs open ahead of need.** The next leg opens when what is left of the
  active one would be spent before a new leg is funded (at most half the
  deposit early) or is below twice `prepay_cap_sat`, or some blocks before
  its refund lock time. So traffic waits for a block only before the first
  leg. Make a deposit worth several blocks of traffic.
- **The smallest deposit** is three times `prepay_cap_sat` plus the
  settlement fee of 300: 30,300 with a cap of 10,000
  ([why](#the-smallest-deposit)). A new channel with less stops the start
  (exit 2), and so do values no leg can open with: a deposit above
  2,100,000,000,000,000, or `refund_blocks` too low or above 490,000,000.
  With a state file of an open channel the same is a warning
  (`policy_warning`) and the station runs on, so that the channel can be
  closed and its deposits come back.
- **Removing `pays`** leaves its state file with nothing to run it. The start
  warns when such a file beside the config, in `state_dir` or beside another
  `pays.state` has a deposit out or an open channel. Close the link first.
- **`max_unsettled_periods` also replaces legs.** The payee asks for a
  settlement after that many periods, and each one takes a new leg. Set it
  high in a contract for a prepaid link: with 60 s periods, `1440` is once a
  day at most. The example contract's 3 would take a new deposit every few
  minutes. The same term sets how long a lapse lasts before the gate goes
  delinquent, so a high value keeps a neighbor that stops paying at
  `lapse_action` that much longer: use `drop` there.
- **A neighbor that is gone.** This station settles the neighbor's best
  commitment before the leg's refund lock time, and takes its own deposit
  back at its own. Other neighbors are not held up.

The discipline of a link changes only with a new channel: close the link,
then change `discipline`, `pays.state` and `pays.contract`. A station refuses
to start (exit 2) while the neighbor's open channel has the other discipline.

An existing file keeps its meaning: `"standing":false` on a provider or a
peer still does not make the link prepay. An older `bflow-station` refuses a
file that names `discipline` instead of net-settling the link.

### Closing a link

With `http` set, close a neighbor's link with:

```sh
bflow-station close -http <http> -config <host config> -neighbor <name> [-reason <text>]
```

The reason defaults to `operator`. The command posts
`{"neighbor":..,"reason":..}` to the running daemon's `POST /v1/close`
(loopback only).

Only the operator can close. The daemon makes a control token at
`<host config>.token`, mode 0600. A token readable by group or others
stops the start (exit 2). The endpoint requires the token as
`Authorization: Bearer`, `Content-Type: application/json`, a loopback
`Host` and no `Origin` header, so a web page cannot trigger it.

How the close of a link prepaid both ways runs:

- The request records the close on both halves and tells the neighbor, which
  records it too. It survives a restart of either station.
- Each half closes on its own, once its last period (the current one when it
  was asked) is reconciled or overdue, also when nothing is used and no leg
  is funded. A summary is overdue one credit window (`lookahead_periods`), the
  meters' settle delays, two graces and 30 seconds after the period's end. The
  payer signs the close, the payee settles what was used and returns unused
  credit. With no leg funded there is nothing to sign, and a neighbor's summary
  that never comes ends the half only 36 blocks later, as below.
- A station that was down when its last period ended first reads its meter and
  reconciles: the close pays for that use too. A neighbor that is connected
  has the time above plus the stale hold, from the last period that came in,
  and 8 stale holds at most. Restarts and new connections do not begin this
  wait again. After it the close covers the periods that are reconciled. With
  no leg funded the 36 blocks run at the same time and end the half first if
  they are shorter.
- A half whose neighbor is gone, or is there and sends nothing that ends the
  channel, ends alone. The deposit is settled from the best commitment or
  refunded first, which can take `refund_blocks` blocks. With
  nothing unpaid the half then closes as soon as that is mined to
  `confirmation_depth`. With service unpaid, in either direction, it waits 36
  blocks more (about six hours on a ten-minute chain): a neighbor that comes
  back in that time is still paid, or can still pay, with a next leg.
- **A close can need one more leg**, to pay what is owed above the last one.
  While this station's wallet refuses it, `waiting` in the answer and the log
  say `the close needs a leg of N sat and the wallet refuses`, and why. The
  close goes on once the wallet pays (fund it, or raise `wallet_budget` and
  restart). `the close needs a leg and none is opened` is the same for a leg
  this station holds back, and says why. A neighbor that stops sending
  summaries, or the end of the contract, limits the wait: both halves then end
  36 blocks later, and `close_unpaid` names what was not paid.
- A close pays through the last period both stations reconciled. A half that
  closes with service unpaid logs `close_unpaid`: the satoshis reconciled and
  never paid, and those this station alone metered after that period.
- `closed` in the answer is true once every half has closed and nothing of
  this station waits for the chain: each of its deposits is settled, or
  refunded, to `confirmation_depth`; each settlement it sent for what the
  neighbor owes is mined to that depth; and the unused credit it owes the
  neighbor is sent back.
- **Keep the station running until `closed` is true.** A closed half still
  sends its settlement and its refund. A station stopped before its
  settlement is mined loses it to the neighbor's refund at the lock time.
  While the halves are closed and something is left, `waiting` in the answer,
  and the log, say what. A repeated request then answers `200`.
- Two waits end only when the chain, or the operator, ends them:

  | `waiting` says | It ends |
  | --- | --- |
  | `this station's settlement of leg N ... is not sent to the chain`, or `is not mined to depth` | when the broadcaster takes it. Otherwise at the leg's refund lock time, once the neighbor's refund is mined to depth: what the settlement would have paid is then lost. Repair the broadcaster before that |
  | `N sat of credit of leg L is not returned to the neighbor` | when the return is mined. There is no time limit, because the money is the neighbor's. The log says what the return lacks, often a wallet coin. Else stop the station and write the credit off with `bflow-claim -write-off-owed L -why ...`: an audit then reports it as not returned |

- A settlement that is lost all the same is logged (`settlement_lost`), and
  `close_unpaid` is logged again with what it would have paid.
- The contract's expiry closes both halves the same
  way, with no request.

How the close of a net-settle link runs:

- The request only records the close and tells the neighbor
  (`Host.CloseNeighbor`, `Sovereign.AskClose`). It pays nothing and asks no
  wallet. The daemon's own steps do the rest. It runs under the neighbor's
  step lock, never inside a step.
- This station names the final period: the current one, never one already
  recorded. Both stations settle on the earlier of the two final periods.
- The link pays the net of the two halves' reconciled summaries through
  that period. A final change below `pricing.minimum_settlement_sat` is
  written off under version 5, and carried and never paid under versions 3
  and 4.
- A link that is not paired yet (the neighbor accepted this station's half
  and has not proposed its own) can close too. The neighbor is told at
  once. The link closes once both halves exist and have reconciled through
  the final period.
- A payment in flight (sent and not mined, or awaiting the neighbor's
  proof) stays on the ledger and settles in later steps. Both halves close
  once the final period is recorded and paid.
- The neighbor's station closes too, by its own close or by adopting the
  close notice.
- One request waits at most 30 s for a step to end.

The answer is JSON with `neighbor`, `channel` and `closed`. On a net-settle
link `closed` is false until the final period is recorded. For a closed link, `unpaid` says
which side still owes what and which periods were never recorded. It is absent when every period is recorded and paid. A link can
close with a period unpaid, or without the neighbor at the contract's end ([protocol.md](protocol.md#closing-a-net-settle-link)).

| Status | Meaning |
| --- | --- |
| `200` | accepted; `closed` says whether the link has ended |
| `404` | unknown neighbor |
| `409` | a customer that prepays and is not paid (its payer closes the channel), a net-settle link whose paying half the neighbor has not accepted yet, or a link already closed. A half of a link prepaid both ways that is not accepted yet takes the close (`200`) and ends with nothing signed |
| `500` | any other error, including the 30 s running out |

A `500` may come after the close was recorded. The close then carries on
in later steps. Check the link's state (`closed`, the station's log) before
asking again. A second request for a closed link answers `409`.

The command exits 0 on `200`, 1 on any other answer, and 2 on bad flags.
Without a close, a link closes at its contract's `expires_at`.

### Changing a neighbor's channel

1. Close the link (above).
2. Keep the daemon running on the old `pays.state` until every period on its
   ledger is final. A period sent and not yet mined, or awaiting the
   neighbor's proof, still settles on the old link. So does a period still
   to be recorded with a neighbor that was away when the link closed.
3. Stop the daemon.
4. Point `pays.state` at a new path and `pays.contract` at the new
   contract.
5. Start the daemon.

Safeguards:

- The daemon refuses to start (exit 2) while a payer state file to the same
  neighbor beside `pays.state` has a period not final. Only the directory
  of `pays.state` is scanned. Paths are compared with symbolic links
  resolved. Periods metered and not recorded count as not final. To give
  them up because the neighbor never returns, move the old file to another
  directory, and keep it.
- An old payer state file to the neighbor that is not closed also refuses
  the start (exit 2), even with nothing pending.
- The library refuses the same replacement (`Host.Attach`). Admission
  refuses the neighbor's new net channel (`previous_channel_not_settled`)
  while the attached payer half, open or closed, has a period not final.
- The payer state file keeps the id of its paired paid channel
  (`net_paid`), and the paid half's file keeps the payer channel
  (`net_pays`). A restart pairs each only with the other.
- At start, if an old payer state file beside `pays.state` is closed and
  final but a crash left its paid half open, the paid half is closed.
- On a link with a `discipline`, an old payer state file of a prepay channel
  refuses the start (exit 2) while it is open or may have a deposit out. A
  leg that was opened ahead and never used comes back at its refund lock
  time, only while a station runs with that file as `pays.state`.

### Logs and signals

Each step's error is logged by neighbor, and the other neighbors keep
stepping. The daemon logs a neighbor's last step error each time it
changes. SIGINT or SIGTERM stops it (exit 0). A bad config exits 2.

### Meters, feed and escalation

| Member | Default | Meaning |
| --- | --- | --- |
| `http` | none | a loopback IP literal and port: `GET /v1/funded`, `GET /v1/tee`, `GET /metrics` ([Metrics](#metrics)) and `POST /v1/close` |
| `throttle` | zero | the feed's bucket for a throttled payer: `bytes_per_second` and `packets_per_second`; zero passes nothing while throttled |
| `escalations` | none | a file the delinquency evidence is appended to, as with `bflow-payee -escalations` |
| `neighbors[].meter` | none | the meter of every channel with that neighbor |
| `neighbors[].max_bytes_per_second` | none | the most of a net-settle neighbor's traffic this station carries in each billed direction; gives its worst debt in satoshis, limits nothing |

- The feed covers every channel the neighbors pay this station on. Its
  `channels` member names each channel's payer, schema and state. No feed
  is served until every channel is restored.
- With `escalations`, a channel lapsed past `max_unsettled_periods` goes
  delinquent and takes the contract's `delinquency_action` (for example a
  stop). Without it, the channel still goes delinquent but nothing records
  it, and it keeps its `lapse_action` (for example throttled).
- Either way, a prepay channel stays delinquent until the payer commits
  more than it had at the escalation, by a new payment update or a new
  channel. A net-settle channel recovers when its overdue amount settles.
- `neighbors[].meter` takes `-meter`'s forms: `flow5-tap:<url>` for a
  bgateway transit station's or site's link meter, `bgw-tap:<url>` for a
  router's. There is one adapter per channel. A tap's reader keeps only the
  contract's subjects, so one tap may serve every neighbor.
- A tap that does not answer holds up nothing else. A step waits at most
  250 ms for each meter, asks it nothing more until it answers, and takes
  the readings at a later step. A meter slower than that is still read at
  every step, one reading behind. The payer and the payee read `-meter` the
  same way.

### What a net-settle neighbor can owe

The daemon logs each net-settle neighbor's
[worst debt](protocol.md#the-worst-debt-of-a-net-settle-link) at start, or as
soon as the neighbor has proposed its half. With `http` set,
[the metrics](#metrics) show it beside what the neighbor owes now.

The worst debt needs `max_bytes_per_second` and a rate schedule that prices
bytes only. Without them, or when nothing ever stops the neighbor
(`lapse_action` `throttle`, a `throttle` that passes something, and no
`escalations` with a `suspend` or `close` action), the line says why and
`bflow_station_net_worst_debt_sat` is absent. Alert when the debt now passes a
share of it.

## bflow-sweep

Collects the settlement commitment tokens that a station's state files
record as paid to it, into its wallet. One
transaction spends every unspent token to one P2PKH output: the total less
the fee.

Each `-state` is one of:

- **a payee's channel file.** Its tokens are:
  - commitments, re-anchors and the close: output 0 at
    `"<channel_id> <seq>"` or `"<channel_id> close"`;
  - the payee's change of each credit refund: output 1 at
    `"<channel_id> credit <leg>"`;
  - the payee's change of each owed return: output 1 at
    `"<channel_id> credit-owed-change <leg> <n>"`;
  - a mined bump of an owed return: output 0 at
    `"<channel_id> credit-owed-bump <leg> <n>"`.
- **a net-settle payer half.** Its tokens are the periods the neighbor
  paid: output 0 at `"<paid half's channel_id> net <period>"`, or for a
  re-pay's try c (2 to 4) `"<paid half's channel_id> net <period> <c>"`,
  and the neighbor's late tries credited to it. The file
  keeps these after they leave its recent final periods (`net_tokens`, the
  latest 4096), so a sweep missed for a while loses none.

State files are read, never written, so the daemons may keep running.

Some tokens are held while a channel is open, and reported as skips:

- a settlement token above the settled floor. A roll settles at the best
  commitment, and the close returns that credit from the token.
- all of a channel's tokens while a credit refund or owed return is not yet
  announced or not yet built. A lapsed owed return holds only what it
  spends.
- while any credit is recorded as still owed back: tokens above the floor,
  the close token and the payee's credit change. The payee returns owed
  credit on its own (`CREDIT_RETURNED`,
  [protocol.md](protocol.md#prepaid-credit)). These are released once
  nothing is owed.

| Flag | Default | Meaning |
|---|---|---|
| `-lab-key`, `-key-file` | none | the station's identity key |
| `-chain` | `127.0.0.1:18332` | the local test chain; not with `-header-source` |
| `-header-source`, `-settle`, `-chain-view`, `-regtest` | none | sweep on [a real chain](#a-real-chain) instead |
| `-state` | none | a state file; repeatable |
| `-to` | the default key | the output's key, 33-byte hex |
| `-fee-per-kb` | `100` | fee in sat per 1000 bytes of the signed transaction; 1 to 100000 |
| `-min-conf` | `1` | confirmations a token needs; at least 1 |
| `-log` | `bflow-sweep.log` beside the first `-state` | the sweep log |
| `-periods a-b` | none | recovery, with one payer-half `-state`: net periods its file no longer lists |
| `-txid` | none | with `-periods`: a transaction whose output 0 may hold a net token of those periods; repeatable |
| `-dry-run` | off | build and sign, print; do not submit or log |
| `-every` | `0` (once) | sweep again at this interval until stopped |
| `-lab-mine` | off | mine a block after the sweep (local test chain) |

- The default `-to` key is the station's own key under key id
  `"bflow sweep <txid>:<vout>"` of the sweep's first input, counterparty
  anyone. It can be found again from the sweep transaction.
- A fee that would overflow is refused. A token not above its own input fee
  (about 115 bytes) is held. A sweep short of fee plus dust reports
  `max_fee_per_kb`.
- The log must be mode 0600; looser is refused. It gets one JSON line per
  sweep (`txid`, `key_id`, amounts, `raw`, `swept`), appended and synced
  before the sweep is submitted. A log that cannot be written stops the
  sweep unsent.
- With `-periods` and `-txid`, each period's key id is tried on output 0 of
  each transaction. Without `-txid`, each period's token key is printed
  (`<period> <key id> <key>`), so you can find the transactions. At most
  4096 periods.

On a real chain, start with `-dry-run`: it reads the chain, prints the sweep
and sends nothing. The start is refused on the same terms as the daemons'
(wrong network, no header source, a broadcaster that gives no answer). A
token's confirmations count only when its Merkle proof and the headers on
top of it check against `-header-source`.

A token is spent only when it has `-min-conf` confirmations, is unspent,
and is locked to the station's key under the key id named. Any other is
left out with its reason (`skips`). At most 64 tokens go in one sweep; the
rest wait for the next. A total below the fee plus 20 sat is left for a
later sweep. Running it again is safe: a token already spent is skipped.

It prints one JSON line per sweep (`txid`, `key_id`, `inputs`, `in_sat`,
`fee_sat`, `out_sat`, `sent`, `skips`, `swept`).

Exit status:

- `0`: swept, or nothing to sweep. A token the chain view or the header
  source gave no answer on is a skip too, so read `skips`;
- `1`: a state file not read, the log not written, or the chain refused the
  sweep;
- `2`: bad flags.

## A real chain

`-header-source` moves a daemon from the local test chain to a real chain.
Values use the same forms as the other applications built on bcommon.
`bflow-station` takes them as members of its config file, with underscores
([On a real chain](#bflow-station)); only `-wallet-clear-hold` is a flag
there too.

| Flag | On | Meaning |
| --- | --- | --- |
| `-header-source` | payee, payer, station, agent, claim, audit, sweep | the SPV header source |
| `-regtest` | payee, payer, station, agent, claim, audit, sweep | the chain is a test chain with no work floor |
| `-settle` | payee, payer, station, claim, sweep | the broadcaster: `arcade:<url>` or `arc:<url>`; **required** |
| `-chain-view` | payee, payer, station, claim, audit, sweep | where transactions and proofs are read by txid; **required** |
| `-wallet` | payer; station; payee, optional | the BRC-100 wallet on this host; **required** on the payer, and on a station that pays a neighbor |
| `-wallet-budget` | payer; station and payee with `-wallet` | the most satoshis a channel may take from the wallet; **required** |
| `-wallet-clear-hold <key id>` | payer; station and payee with `-wallet` | drop a wallet hold, for one start |

**`-header-source`** takes one of two kinds:

- **This host's own header daemon**, by its bare URL
  (`http://127.0.0.1:8090`). It serves no header fields, so nothing it says
  can be checked, and it is trusted. For that reason it must be a loopback
  IP literal. A bare URL to another host, or to a name, is refused at
  start.
- **A source that serves header fields**, on any host: `chaintracks:<url>`,
  `bhs:<url>` (a block-headers-service), `arcade:<url>`, `wallet:<url>`,
  `woc:main`, `woc:test`. Every header it serves is hashed and its proof of
  work checked.

The daemon reads the tip once at start. From a source that serves header
fields, it also checks the tip header's work. It exits `2` if the source is
down, reports height 0, or fails the check.

**`-regtest`** holds each header only to its own target. Without it, only a
source held to mainnet's difficulty floor is accepted, so a test chain's
headers are refused, and so is `woc:test`. `-regtest` is also what allows
`-lab-key` on a real chain.

**`-settle`** refuses a broadcaster that gives no answer (`tcp:`, `rpc:`).
The daemon must know the network took a transaction.

**`-chain-view`** is `asset:<url>` for a node's asset API, `woc:main` or
`woc:test`, or several of these separated by commas. Every proof it returns
is checked against the header source.

**`-wallet`** funds each leg (payer), each net payment (station), or an
owed credit return the channel's tokens do not cover (payee). Use `json+http://127.0.0.1:3321` for
a desktop wallet's JSON interface, or `http://127.0.0.1:<port>` for the
wallet wire. The host must be a loopback IP literal. A wallet on another
machine (`auth+https://...`) is refused at start. The wallet may ask its
user to approve each payment. At start it is asked which network it is on
(`getNetwork`) and must say `mainnet`, or `testnet` with `-regtest`. A
wallet that does not answer within 15 seconds does not stop the program: the
log says so, and the wallet is asked again before its first payment. No
payment is asked of a wallet that has not named the right network.

**`-wallet-budget`** has no default.

- On the payer, it is the most satoshis this channel may take from the
  wallet. Each leg takes the deposit, the funding fee and 1,000 satoshis,
  and every settlement needs a new leg. A budget below one leg's need is
  refused at start. The amount asked so far is kept in the state file, so
  the count carries on across restarts. Give a larger budget to let more
  legs roll.
- On the payee, it is the most satoshis each channel may take for owed
  credit returns, kept in that channel's state file. It is required with
  `-wallet`. A channel asks for at most 4 coins per credit.
- On a station, it is the most satoshis each channel may take for net
  payments and credit returns, kept in that channel's state file.

**`-wallet-clear-hold`** drops the hold left by a payment the wallet may
have made and the station does not hold. Its value is the hold's key id, as
the log line `wallet_held` names it (with the amount and the time). Look
into that payment in the wallet first. Give the flag for one start only; do
not leave it in a service's command line. The amount stays counted against
the budget.

- The payer refuses it at start (exit `2`) when the key id does not match
  the hold on file, when no hold is on file, or when there is no state
  file.
- The payee clears it in the one channel whose state file holds it. It is
  refused at start when no channel's state file holds it, or without
  `-state-dir`.

Refused at start, exit `2`:

- any of these flags without `-header-source`;
- `-header-source` with `-chain` or `-lab-mine=true`;
- a missing required flag;
- `-wallet-budget` without `-wallet`;
- `-lab-key` without `-regtest`;
- a bare-URL header source that is not a loopback IP literal;
- a header source of a network with no work floor (`woc:test`) without
  `-regtest`;
- `-regtest` with a header source whose tip header carries mainnet's work;
- a wallet that is not on this host, or that says it is on another network;
- a `step` above `30s` (station);
- `-wallet-clear-hold` with a config on the local test chain (station);
- a `-wallet-budget` below one leg's need.

### What is trusted

A header source named by a bare loopback URL is the host's own header
daemon. bflow believes what it says about merkle roots and the tip, so run
one you operate on the same host.

Every other header source must show its work. Its tip is still only its
word. So before a transaction counts as `confirmation_depth` deep, the
daemon reads the header of the transaction's block and of each block on
top of it. It checks the work of each, and checks that each names the one
below as its parent. A net payment is shown the same way before it is
final, 6 blocks deep, on the paying and on the paid side.

With `-regtest`, a header need only meet its own target, which on a test
chain is close to nothing. There, `confirmation_depth` protects against
accidents, not against someone who mines.

So `-regtest` must never be set on a chain with real money. A source that
serves header fields shows it, and the start is refused. A header daemon
named by a bare URL serves none, so the daemon cannot tell. It logs a line
that starts with `WARNING: regtest is set`. Check the chain yourself.

### What changes on a real chain

- **No mining on demand.** A leg is funded, and a settlement verified, when
  a block holds the transaction and `confirmation_depth` is reached.
- **Resends.** A transaction the broadcaster or the network does not take
  is logged and sent again every `-tick`. The broadcaster is asked first
  what became of it, so it is not sent twice.
- **Services that do not answer.** No daemon waits for one longer than
  250 ms in a step; the payer and the payee are as the
  [station](#bflow-station) in this. The call goes on by itself, and a later
  step takes its answer.
- **When the wallet is asked.** Only once the chain tip is known and the
  leg's numbers pass their checks. From then on, the amount counts against
  `-wallet-budget`.
- **Denied payments.** A denial is an error text containing `user denied`
  or `denied by the user`, or the exact code `WERR_INSUFFICIENT_FUNDS`.
  Nothing was spent, so the amount goes back to the budget. The payer waits
  30 seconds before asking again, doubling after each further denial in a
  row, up to 10 minutes. A payment resets the wait.
- **A wallet that is down.** When no connection to it can be made, or it
  does not say which network it is on, it was asked for nothing: the amount
  goes back to the budget, no hold is set, and it is asked again at a later
  step.
- **Other wallet failures** may mean the wallet paid: a broken connection,
  any other error (other texts with "denied" included), a payment it could
  not finish sending, the 2-minute wait ending, or an answer that is not
  the payment asked for. The payer logs the txid, if any, and the coin's
  key id. It keeps the amount counted and holds: it asks the wallet for
  nothing more.
- **Holds.** A hold is written to the state file before the wallet is
  asked. It is lifted only when the payment is in hand or plainly denied,
  so it survives a stop or restart. The answer is put on file when it comes,
  not at the next step. A daemon that stops (SIGINT or SIGTERM) waits up to
  2 seconds for it. A restart logs it (`wallet_held`). Look
  in the wallet for a payment of that amount to that key id. Then start
  once with `-wallet-clear-hold "<that key id>"`. A payee's wallet holds
  the same way for an owed credit return, and that channel's owed returns
  wait meanwhile.
- **Budget spent.** If the budget left at start does not cover another leg,
  the payer logs `wallet_budget`. The channel runs on the legs it has until
  a larger `-wallet-budget` is given.
- **Funding resends.** A leg's funding that the broadcaster did not take,
  or gave no verdict on, is submitted again every `-tick` until the leg's
  refund lock time. A funding submitted even once may be on chain. So that
  leg keeps its contract alive past the 30 minutes below, and its refund is
  sent at the lock time.
- **The first leg** opens when the payee accepts the contract. If it
  cannot (no chain tip, a denying wallet, no connection), the payer retries
  every `-tick`. It asks the wallet only while connected to the payee and
  within 30 minutes of acceptance, since a payee drops an unfunded contract
  after one hour. After 30 minutes the contract is dead (`contract_dead`)
  and gets no more coin. The payer names any coin the wallet already paid
  for it (`wallet_coin_stranded`: transaction, output, key id, amount). To
  continue, propose a new channel.
- **Wallet coins on file.** A wallet payment is written to the state file
  before a leg is built from it. If the leg cannot be built, or the payer
  restarts, the same coin is used next time, so the wallet is never asked
  twice for one leg. Each start logs a coin on file (`wallet_coin`). A coin
  that can never build a leg (for example, the deposit was raised above it)
  stays on file and is logged as an error. The operator must spend it. A
  channel that closes with a coin on file names it too.
- **Funding evidence.** The payer resends `CHANNEL_FUNDED` for a new leg
  every 30 seconds until the payee has settled the leg before it. A payee
  that refused the evidence while its header source was far behind then
  takes it once it catches up.
- **Evidence ahead of the payee's tip.** Evidence that names a block one or
  two above the payee's own tip waits for the payee's header source to
  catch up. Evidence further ahead is refused. Evidence still waiting at
  the leg's refund lock time is dropped. The payee logs `funding_waits` and
  `funding_expired` once each.
- **Leftover coin.** Coin the channel leaves over is not returned to the
  wallet. It stays at keys derived from the payer's identity key:
  - funding change at key id `bflow wallet <random> change`;
  - settlement change at `<channel_id> change <leg>`;
  - a deposit refund at `<channel_id> refund <leg>`;
  - unused prepaid credit the payee returns at
    `<channel_id> credit-refund <leg>`;
  - credit it returns later (owed) at `<channel_id> credit-owed <leg> <n>`.

  The payer logs each wallet payment with its key id. The payee's income is
  at its settlement and close keys. Keep the key files: they are the only
  way to that coin.

## bflow-sim

### The simulation

`bflow-sim [flags]` runs, in one process on a virtual clock, a bound
channel, a refund channel and a sovereign link. Then it runs a channel that
settles by cooperative re-anchor, is claimed and is audited. It checks 39
invariants.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-periods` | `14` | metered periods on the main channel; values below 14 are raised to 14 |
| `-state-dir` | a temporary directory, removed after | where the stations write their state files |
| `-sig-backend` | native when compiled in, else `go` | as above |
| `-v` | off | print every station event |

### `bflow-sim chain`

Serves the local test chain and its faucet
([architecture.md](architecture.md#the-local-test-chain)). The faucet mints coins,
and `POST /v1/mine` mines blocks. For development and tests only.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-listen` | `127.0.0.1:18332` | loopback address for the API and the faucet |
| `-seed` | `1` | chain seed |

### `bflow-sim contract`

Prints a canonical example contract proposal on stdout. It uses test keys
by label, pins the example schedule, draws a fresh channel id, and sets a
30-day term.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-schema` | `usage-v1` | `usage-v1`, `flow5-v1` or `gateway-v1` |
| `-subject` | `cu_lab000000001` | the metered subject |
| `-interval` | `60` | the period, in seconds |
| `-in` | the next whole minute | effective this long from now, in whole seconds |
| `-payer-lab-key` | `payer` | the payer's test key label |
| `-payee-lab-key` | `payee` | the payee's test key label |
| `-version` | `3` | `3`, `4` or `5`; version 5 carries the recommended party limits |
| `-term` | none | with `-version 5`: an agreement document as `kind=file`, repeatable; named by the SHA-256 of the file |

- `usage-v1` is bound mode with egress and ingress metered. `flow5-v1` and
  `gateway-v1` are sovereign mode in the example, with egress metered.
  Egress is billed.
- The subject is a consumer id, a link id, or for `gateway-v1` a publisher
  identity key (33-byte hex).

## Meter specs

`-meter` selects the adapter a daemon reads its own meter from. The adapter
must match the contract's `leaf_schema`.

| Spec | Schema | Source |
| --- | --- | --- |
| `none` | any | no meter (a payer that only pays) |
| `usagerecord:<file>[:<edge_id>]` | `usage-v1` | 1BSV listener records, one JSON object per line: a recorded file, or a live named pipe |
| `usage-tee:<url>[:<edge_id>]` | `usage-v1` | a 1BSV usage tee: plain `http` on loopback, or `https` |
| `bgw-tap:<url>` | `gateway-v1` | the bgateway router's tap, for example `bgw-tap:http://127.0.0.1:18790` |
| `flow5-tap:<url>` | `flow5-v1` | a bgateway site gateway's link meter, for example `flow5-tap:http://127.0.0.1:9751` |
| `flow5:<link>:<seed>[:<scale_bp>]` | `flow5-v1` | synthetic readings, for tests |

- **`usagerecord`**: `<edge_id>` stands in for records that carry none.
  Records whose `consumer_id` is not a contract subject are skipped. The
  file must exist, empty if need be, before a station with a new contract
  starts: without it the contract is not accepted, or the gate stays closed.
  A file is read once, to its end. A named pipe is read at every step for
  the records that are in it. Its writer must keep it open between records,
  and each record goes to one reader only: use a pipe for one channel, and a
  tee for more.
- **`usage-tee`**: the site aggregator's `GET /v1/usage/tee`, or a
  consumer's `bflow-rxmeter`. Only records stamped with the contract's
  `channel_id` are billed, from their channel-local cumulatives
  (`channel_*_total`, `channel_series`). A stamped record without them is
  refused, so the edge needs shard-listener-1bsv v0.51.1 or later. An
  unstamped or other-channel record marks its subject off the channel for
  the period.
- **`bgw-tap`**: any path in the URL is replaced by the tap's
  `/v1/bflow/usage`.
- **`flow5-tap`**: the same tap document as `bgw-tap`, one leaf per
  directed link. The record gives the period.
- **`flow5`**: one period per contract period, 8 flows, about 150,000 bytes
  per flow per period. Two meters with the same seed see the same true
  traffic. `<scale_bp>` reads it in basis points of the truth: `9990` reads
  0.1% low, and omitted or `0` reads exactly.

A `usage-tee` meter reads its credentials from the environment:

| Variable | Use |
| --- | --- |
| `BFLOW_TEE_TOKEN` | sent as a bearer token on every read |
| `BFLOW_TEE_CERT`, `BFLOW_TEE_KEY`, `BFLOW_TEE_CA` | client certificate, its key and the CA file for an `https` tee (TLS 1.3, mutual); set all three or none |

Setting only one or two of the certificate variables stops the command.

**Upgrade order for a usage tee.** First, the edge runs shard-listener-1bsv
v0.51.1 or later, which puts channel-local totals and `channel_series` on
its wire. Then upgrade payers before payees: a payee's `METER_SUMMARY` may
carry `off_channel`, which an older payer refuses.

## Contract file

The contract is canonical JSON, version 3, 4 or 5. Version 4 adds
`enforcement.stale_windows`, the optional `enforcement.settle_blocks` and
the `net-settle` discipline. Version 5 adds `terms` and the seven party
limits ([Version 5](#version-5-agreement-documents-and-party-limits)).
Canonical means:

- keys sorted by byte order at every level;
- no insignificant whitespace;
- integers only, lowercase hex;
- timestamps in RFC 3339 UTC with `Z` and whole seconds.

The parser refuses unknown keys and any input that is not already
canonical. Whitespace around the document is ignored. The file is at most
32 KiB. The protocol's `operator_output` is not a version 3 key: the close
pays the payee's derived `"<channel_id> close"` key. A party that carries
it is refused as an unknown key, and the message names it.

`bflow-sim contract` writes a contract. Here is one, indented for reading.
The golden `testdata/contract/contract-v3.json` is the same document in
canonical form, with test keys.

```json
{
  "arrangement": {
    "billed_directions": ["egress"],
    "discipline": "prepay",
    "leaf_schema": "usage-v1",
    "metered_directions": ["egress", "ingress"],
    "mode": "bound",
    "subjects": ["cu_lab000000001", "cu_lab000000002"]
  },
  "channel_id": "01b07055ecfc4c54193e04b34469893d67831aaa76b9762aaac7c9e0800c9a88",
  "effective_from": "2026-09-28T00:00:00Z",
  "enforcement": {"delinquency_action": "suspend", "dispute_window_sec": 3600, "lapse_action": "throttle"},
  "expires_at": "2026-10-28T00:00:00Z",
  "parties": {
    "payee": {
      "identity_key": "0289957849c4fe6daaa635c2dcec8ab082f9cd32faf2bce9b3cf5de6926dbe0e73",
      "role": "operator"
    },
    "payer": {"identity_key": "02540319a515c4f9133cc39774f82cdf5f63d03e54a4bf4d679fbcd1008112dec8", "role": "consumer"}
  },
  "pricing": {
    "minimum_settlement_sat": 546,
    "rate_schedule_ref": "45564307fffd54afba99ccd5bb10cda3b79a4f44163a7e9b5afd633d2e1fe380",
    "rate_schedule_summary": {"example": "lab example rates, not commercial terms"},
    "rounding": "ceil"
  },
  "segments": [],
  "settlement": {
    "amount_threshold_sat": 0,
    "confirmation_depth": 1,
    "interval_jitter_pct": 20,
    "interval_sec": 60,
    "lookahead_periods": 1,
    "max_unsettled_periods": 3,
    "prepay_cap_sat": 10000,
    "reconciliation_tolerance_bp": 100,
    "units_threshold": 0
  },
  "version": 3
}
```

| Field | Rule |
| --- | --- |
| `version` | `3`, `4` or `5`; a document with a key of a later version is refused |
| `channel_id` | 64 lowercase hex; new for each (payer, payee). 64 zeros in a `-contract` file draws a fresh one |
| `arrangement.mode` | `bound` or `sovereign` |
| `arrangement.discipline` | `prepay`, or `net-settle` (see below) |
| `arrangement.metered_directions` | non-empty, strictly ascending subset of `egress`, `ingress` |
| `arrangement.billed_directions` | non-empty, strictly ascending subset of the metered directions |
| `arrangement.leaf_schema` | `usage-v1`, `flow5-v1` or `gateway-v1` |
| `arrangement.subjects` | 1 to 64, strictly ascending, each 1 to 128 bytes of printable ASCII without spaces; for `gateway-v1`, publisher identity keys that pass the strict key gate |
| `parties.payer.identity_key`, `parties.payee.identity_key` | 33-byte compressed keys, strict gate, and different |
| `parties.*.role` | a token: 1 to 32 bytes of `[a-z0-9_-]`, starting with a letter |
| `pricing.rate_schedule_ref` | SHA-256 of the pinned schedule's canonical bytes, 64 lowercase hex |
| `pricing.rate_schedule_summary` | optional; for information only (the ref is what counts); at most 8 KiB |
| `pricing.rounding` | `ceil` only |
| `pricing.minimum_settlement_sat` | at most the money supply (2.1e15) |
| `settlement.interval_sec` | the period, 1 to 31,622,400 (366 days) |
| `settlement.interval_jitter_pct` | 0 to 99 |
| `settlement.lookahead_periods` | 0 to 10,000 |
| `settlement.max_unsettled_periods` | 1 to 10,000 |
| `settlement.confirmation_depth` | 1 to 1,000 |
| `settlement.reconciliation_tolerance_bp` | 0 to 10,000. Also a free allowance: a prepay gate forgives up to this share of each period's use when the payer's meter reads lower ([protocol.md](protocol.md#enforcement)); 10,000 lets all use go unpaid |
| `settlement.prepay_cap_sat` | 1 to the money supply |
| `settlement.amount_threshold_sat`, `settlement.units_threshold` | trigger thresholds; `0` disables |
| `settlement.safety_blocks` | version 5 only, required: 1 to 144 |
| `settlement.min_refund_blocks` | version 5 only, required: `confirmation_depth` + `safety_blocks` + 2 to 52,560 |
| `settlement.reanchor_cap_bp` | version 5 only, required: 0 to 10,000 of the leg's deposit; `0` forbids re-anchors |
| `enforcement.lapse_action` | `throttle` or `drop` |
| `enforcement.delinquency_action` | `notify`, `suspend` or `close` |
| `enforcement.dispute_window_sec` | 0 to 31,622,400 ([protocol.md](protocol.md#disputes)) |
| `enforcement.stale_windows` | versions 4 and 5, required: 1 to 4 credit windows a gate holds a stale control input before it throttles a funded payer (version 3 holds one) |
| `enforcement.settle_blocks` | versions 4 and 5: 1 to 144, default 6 when absent |
| `enforcement.refusal_budget` | version 5 only, required: 1 to 1,000 |
| `enforcement.freshness_sec` | version 5 only, required: 1 to 3,600 |
| `enforcement.dispute_after_flags` | version 5 only, required: 1 to 1,000 |
| `enforcement.header_stale_sec` | version 5 only, required: 7,200 to 604,800 |
| `terms` | version 5 only, required: 0 to 16 `{kind, ref}`, sorted by `kind` then `ref`, no entry twice; `kind` a token of 1 to 32 bytes, `ref` the SHA-256 of the document |
| `segments` | an array, at most 64: `{effective_from, rate_schedule_ref}`, each starting after the previous one and before `expires_at`, on a period boundary |
| `effective_from`, `expires_at` | canonical timestamps; `expires_at` after `effective_from` |

### Version 5: agreement documents and party limits

**Agreement documents.** `terms` names the documents of the parties'
agreement (a master agreement, service levels, an order) by the SHA-256 of
their bytes. Every settlement carries the contract hash, so it commits to
each document too. No step of the channel reads a document. Where a
document and a key of the contract differ, the key decides.

- Put each document in the `-terms-dir` directory (`terms_dir` for
  `bflow-station`). File names do not matter: each file is named by the
  SHA-256 of its bytes. Subdirectories are not read. A file is at most
  64 MiB.
- A payer that does not hold every document the contract names refuses to
  start. A payee that does not hold them rejects the proposal
  (`terms_not_held`).
- A document not meant to be public should carry at least 16 random bytes
  of its own, so its `ref` does not say what it is.
- `kind` says what a document is for. `agreement`, `service-levels`,
  `order` and `other` are recommended; any token is taken.
- An empty `terms` names no document.

**Party limits.** Under version 5 these seven are contract terms, the same
for both parties. Under versions 3 and 4 each is the station's own setting.

| Contract key | What it bounds in bflow | Versions 3 and 4 |
| --- | --- | --- |
| `settlement.safety_blocks` | the refund-safety trigger, and the blocks before a leg's refund lock time at which the payee stops counting commitments (`leg_refund_window`) | `station.Policy.SafetyBlocks`, default 1 |
| `settlement.min_refund_blocks` | how far above its tip a refund lock time must be for the payee to counter-sign it | `station.Policy.MinRefundBlocks`, default the larger of 6 and `confirmation_depth` + 3 |
| `settlement.reanchor_cap_bp` | the most a re-anchor carries into the next leg, of the leg's deposit | `bflow-payer -reanchor-cap`, default 10% |
| `enforcement.refusal_budget` | refusals counted against a channel per period before its commitments are refused (`ban_budget_exhausted`) | `station.Policy.BanBudget`, default 3 |
| `enforcement.freshness_sec` | how far an envelope's `ts` may lie from the receiver's clock, from `CHANNEL_OPEN` on | the lane's window, 5 minutes |
| `enforcement.dispute_after_flags` | flagged periods in a row that raise a dispute | 3 |
| `enforcement.header_stale_sec` | how far the newest header's time may lie behind the station's clock before every control input of the channel is stale; where the header source gives no header times, how long the header tip may stand still ([protocol.md](protocol.md#enforcement)) | none |

- A payee refuses a version 5 contract whose party limits are looser than
  its own settings (`party_limits_not_acceptable`), and so does a host's
  payee for a net-settle link. Looser means a lower `safety_blocks` or
  `min_refund_blocks`, or a higher `refusal_budget`, `freshness_sec`,
  `header_stale_sec`, `dispute_after_flags` or `reanchor_cap_bp`. A limit
  the station does not set is held to the recommended value (below), so
  `bflow-payee` and `bflow-station`, which have no setting for any of
  them, take the recommended values or stricter ones.
- A stricter limit in the contract is accepted and governs: a local setting
  that differs from the contract's is ignored and logged once
  (`party_limits`).
- A payer takes no counter-proposal that loosens a limit past both its own
  setting and what it proposed, whatever `-accept-counter-schedule` says.
- A payer's `-refund-blocks` below `min_refund_blocks` stops it at start:
  the payee would refuse every leg.
- These checks are made when a contract is proposed, accepted or taken as a
  counter, never on a restart. A station that restarts without a document
  in `-terms-dir`, or with `-refund-blocks` lowered under
  `min_refund_blocks`, logs a warning (`terms_not_held`, `party_limits`)
  and resumes the channel on the contract on file.
- `CONTRACT_PROPOSE`, `CONTRACT_ACCEPT` and `CONTRACT_REJECT` travel before
  any contract is agreed, so they are checked under the receiver's own
  freshness window.
- Both halves of a sovereign link carry the same version, and under version
  5 the same limits.

`bflow-sim contract -version 5` writes a version 5 contract with the
recommended values: 1, the larger of 6 and `confirmation_depth` + 3, 1,000
bp, 3, 300 s, 3 and 10,800 s.

### Net-settle

`net-settle` needs version 4 or 5 and sovereign mode. Each period settles in one
net transaction, with no deposit. `bflow-payer` and `bflow-payee` refuse a
`net-settle` contract at start, because they do not run the sovereign net
step. [`bflow-station`](#bflow-station) runs it, as do `bflow-sim` and the
tests.

- **Minimum settlement.** A period's net change below
  `pricing.minimum_settlement_sat` is carried forward. It is paid once the
  carried change reaches the minimum. Under a version 5 contract a change
  still below the minimum in the final period (the contract's last whole
  period ending at or before `expires_at`, or a close's final period) is
  written off by both sides; under versions 3 and 4 it stays carried.
- **Re-pay (version 5).** A net transaction the network holds and never
  mines is paid again from a fresh coin `settle_blocks` blocks after the
  chain first held it, at most 4 tries a period; earlier tries stay with
  the chain. A try that mines late is credit of the payer once the period
  is final: its next net payment pays that much less (at least 1 sat).
  Credit still open after the final period is returned on chain to the
  payer's `"<channel_id> net-return <n>"` key from the owing station's
  wallet (`Info`: `net_credit_open`, `net_credit_owed`).
- **`settle_blocks`** is how many blocks the payee's own headers move past
  a period's end before an unproven period throttles the gate. Both halves
  of a sovereign link must carry the same value. The funded-state feed
  carries it.
- **Late periods.** A period not proven `settle_blocks` blocks after its
  end throttles the payee's gate. A period not proven
  `settle_blocks` × (1 + `stale_windows`) blocks after its end lapses it
  with `lapse_action`.
- **Fail closed.** A period not recorded, for any reason, is late in the
  same way once the meter is closed through it.
- **Shortfall.** `reconciliation_tolerance_bp` is also how far the billed
  use of the peer may fall short of the payee's own meter. A shortfall
  beyond it throttles the payee's gate `settle_blocks` blocks after it is
  first seen. It lapses the gate with `lapse_action`
  `settle_blocks` × (1 + `stale_windows`) blocks after that.
- **A lagging header source** shortens the deadline. The payee reads the
  period's end at its own lagging tip and counts from there.
- **Flows per period.** Under a version 5 contract a period's
  `METER_SUMMARY` goes in pages of 1,024 leaves when it has more, at most
  65,536 leaves (64 pages), and a meter tracks at most 65,536 keys per
  channel; under versions 3 and 4, 1,024. Use on further keys is not
  metered (`meter_full`). Paged summaries are kept beside the state file,
  in `<state>.pages/`, one file per summary named by its SHA-256, with the
  station's checkpoint: back it up and move it with the state file. See
  [Evidence retention](#evidence-retention) for how long it keeps them.
- **Period length.** The period must be long compared with the block time.
  Otherwise periods pile up unpaid to the 256-period cap and the link
  throttles. The cap counts periods not final, and periods this station
  paid whose proof the neighbor has not acknowledged. No later period is
  recorded, so none is paid, until one leaves the count.
- **Giving up.** The payer gives up a net transaction that its chain has
  not mined and does not hold, and records the period as unsettled. It
  does so only once its own tip has risen by
  `settle_blocks` × (1 + `stale_windows`) + 6 blocks since the final
  period's end (or since the period was recorded or left mined, if later).
  It counts at most one block per step. A tip that does not move gives
  nothing up. A block counts only when the wallet answered without giving
  a coin (denied, on hold, over its budget) or the network definitely
  refused the transaction. The count starts again when the payment had no
  turn, when the wallet is down or has not answered, and when the
  broadcaster gives no verdict (down, a timeout, an error such as 401, 429
  or 503). So nothing is given up to a dead broadcaster: the payments stay on
  file and are sent once it is back
  ([protocol.md](protocol.md#net-settle-sovereign-links)).
- **Close notices** are sent until the end of the final period, plus the
  stale hold and one credit window. If the close names a period earlier
  than the contract's last, the count starts from the later of that end and
  two credit windows after the neighbor was first told. After that, one
  notice goes out on each new connection. A neighbor that has named no final
  period yet is also told twice a credit window while it is connected.

## Rate-schedule file

`bflow-rates-v1` stands in for a rating catalog's resolved plan. It is
canonical JSON, at most 32 KiB. Whitespace around the document is ignored.
Every daemon holds this example schedule when no `-schedule` is given:

```json
{"prices":{"egress.bytes":{"per":1000,"sat":1}},"rounding":"ceil","schema":"bflow-rates-v1"}
```

| Field | Rule |
| --- | --- |
| `schema` | `bflow-rates-v1` |
| `rounding` | `ceil` |
| `prices` | an object of at most 256 dimensions, each `{"per": n, "sat": m}`: `m` satoshis per `n` units, `n` at least 1 |
| dimension name | `<direction>.<field>` or `<direction>.<field>.<class>` |

- The direction is `egress` or `ingress`. The field is `bytes`, `packets`,
  `txs` or `batches`.
- Class `all` is the aggregate and is written without a class. A field may
  not be priced both in aggregate and per class.
- Against a contract, every priced direction must be metered. A direction
  that is metered but not billed must be priced at zero.
- The rating is the segment's base plus
  `ceil((units - segment base units) * sat / per)`, summed over the priced
  dimensions.

The schedule's ref is the SHA-256 of its canonical bytes. A file written
without a trailing newline hashes to the ref directly:

```sh
printf '%s' '{"prices":{"egress.bytes":{"per":1000,"sat":1}},"rounding":"ceil","schema":"bflow-rates-v1"}' > rates.json
sha256sum rates.json
# 3887a916450773bc36de4460ae822a69bc5076b0bd9d15d875df7da5c7e77b6b  rates.json
```

## Metrics

`GET /metrics` on the daemon's loopback HTTP address is Prometheus text. All
are gauges.

| Metric | Daemon | Meaning |
| --- | --- | --- |
| `bflow_station_closed_unpaid_sat{neighbor,payer}` | `bflow-station` | satoshis a closed link recorded that are not paid. `payer` is who owes them: `neighbor`, or `station` for this one |
| `bflow_station_closed_unpaid_periods{neighbor,payer}` | `bflow-station` | the periods they are in |
| `bflow_station_closed_unrecorded_periods{neighbor}` | `bflow-station` | periods of a closed link not recorded with the neighbor. What they are worth is not agreed, so they are in neither metric above |
| `bflow_station_no_meter{neighbor,channel}` | `bflow-station` | 1 when the configured meter cannot serve an open channel ([Admission](#admission)), 0 when it can or there is none |
| `bflow_station_net_debt_sat{neighbor}` | `bflow-station` | what a net-settle neighbor owes this station now: its use less this station's use, by this station's own meters, that it has not proven paid; 0 when this station owes |
| `bflow_station_net_worst_debt_sat{neighbor}` | `bflow-station` | the most it can owe before the gate stops it ([how it is computed](#what-a-net-settle-neighbor-can-owe)) |
| `bflow_payee_no_meter{channel}` | `bflow-payee` | the same for each of its open channels |
| `bflow_station_meter_silent{neighbor,channel,cause}` | `bflow-station` | 1 when the meter of an open channel has given no usable answer for longer than the stale hold, until it does. `cause` is `no_answer` or `records_refused` |
| `bflow_payee_meter_silent{channel,cause}` | `bflow-payee` | the same for each of its open channels |
| `bflow_station_open_held{neighbor,channel}` | `bflow-station` | 1 when this station opens no further leg to the neighbor, as it could pay nothing on it (`open_held` in the log), 0 otherwise. `bflow-payer` serves no metrics: watch its log |

Alert on `payer="neighbor"` above 0 for longer than the contract's
`settle_blocks`, on `closed_unrecorded_periods` above 0 for as long, and on
any `no_meter`, `meter_silent` or `open_held` of 1.

## Other files

| File | Written by | Form |
| --- | --- | --- |
| payer `-state`, payee `-state-dir/<channel id>.json` | the stations | JSON state, rewritten atomically after every step and message; at most 256 MiB |
| `-feed-file` | payee, agent | the funded-state feed, canonical JSON `v: 1`, rewritten atomically every tick ([seams.md](seams.md#the-funded-state-feed-for-bgateway-routers-and-a-1bsv-listener)) |
| `-escalations` | payee, agent | one canonical JSON line per escalation: channel, payer, subjects, predicate inputs, last summary hashes, lapse and delinquency actions |
| `-subject-owners` | the operator (a broker or portal) | JSON `v: 1`, payer key to its subjects ([Subject owners](#subject-owners)); read by the payee |

A state file is the journal and snapshot a station replays on restart.
Never delete a payee's state file: it holds the best commitment, which
`bflow-claim` claims and `bflow-audit` reads.

One process writes a state file at a time. `bflow-payee` holds a lock on
`<state-dir>/.bflow.lock`. `bflow-payer` and `bflow-claim` hold
`<state>.lock` beside their file. A second process is refused at start.

## Evidence retention

| Setting | `bflow-payer`, `bflow-payee` | `bflow-station` config | Default |
| --- | --- | --- | --- |
| Retention past the floor | `-evidence-retain` | `evidence_retain` | `0` |
| Collector interval | `-evidence-collect-every` | `evidence_collect_every` | `1h` (negative: never) |
| Reorg margin | `-reorg-margin` | `reorg_margin` | `6` (at least 6) |

A period's evidence (both signed summaries, every page, the readings
behind them) is collected once it is past the specification's floor: its
dispute window has passed, its settling transaction is buried at
`confirmation_depth` plus the reorg margin in blocks of the station's own
headers, and nothing open cites it
([protocol.md](protocol.md#evidence-retention-and-collection)). Under
`net-settle` a period's dispute window opens when a net transaction of it
or a later period reaches `confirmation_depth`, so a long contract
collects as it goes, not only after `expires_at`. The reorg margin is the
station's own: one settling large amounts should set more than 6 blocks,
well inside `dispute_window_sec`.
`-evidence-retain` keeps it longer: `144b` asks that many more blocks of
burial, `720h` or `30d` that long after the dispute window closed, and
`forever` collects nothing. The audit still verifies what is kept and
names the periods collected.

Sizing. Disk is about the periods not yet collected, times both parties'
summaries of a period, plus the checkpoint and, on a payee, the tee:

| Term | Size |
| --- | --- |
| Periods held | the last 4 reconciled, plus those whose dispute window, burial or retention has not passed: about (`dispute_window_sec` + retention) / `interval_sec`, plus the blocks of `confirmation_depth` + reorg margin in periods, plus the periods between settlements |
| A period's summaries | both parties', about 1 KB a flow each (about 67 MB a period at 65,536 flows); a large reading adds about the same once more until the next collection |
| The checkpoint | the reconciler and the meter: about 1.5 KB a flow, plus the meter's late off-mark record of up to 64 periods |
| A payee's tee | the commitments and descriptors of the channel, and the summaries not yet collected |

Measured on the test chain with retention 0, a 60 s dispute window and a
collection every second, both stations of one version 5 channel
together, 65,536 flows a period: 178 MB after period 1, 816 MB at period
5 when collection begins, 859 MB at period 10, 886 MB at period 20. The
small rise after period 5 (about 2.5 MB a period) is the meter's late
off-mark record in the checkpoint, which stops at 64 periods. Without
collection the same channel grows by about 180 MB a period (periods 1 to 4).

## Container image

A manual workflow publishes `ghcr.io/lightwebinc/bflow:<version>` for a
released version (linux/amd64), so not every release has an image.
`make docker-build` builds the same image locally as `bflow:<version>` and
`bflow:dev`.

| Property | Value |
| --- | --- |
| Commands | every command, in `/usr/local/bin` |
| Default command | `bflow-sim` (the simulation; prints `RESULT: PASS`) |
| User | `nonroot`, working directory `/tmp` |
| Stop signal | `SIGINT`, which the daemons handle |
| Signature backend | pure Go only (`CGO_ENABLED=0`); `-sig-backend native` is refused |
| Ports | none exposed: every listener is loopback only, so daemons share one network namespace (`--network container:<name>`) |
| Licenses | `/usr/share/doc/bflow/`: `LICENSE`, `NOTICE`, `LICENSE-THIRD-PARTY` |

Name any command to run it, for example
`docker run --rm ghcr.io/lightwebinc/bflow:<version> bflow-payee -h`.
[examples.md](examples.md#6-the-container) runs the daemons in separate
containers.
