# Configuration

How to configure every bflow command. bflow is a proof of concept of
Pay-Per-Flow: bilateral BSV payment channels that settle what two
independent meters agreed.

Settings are flags. The only files are the contract, rate-schedule, key and
host config files below. The only environment variables are the usage
tee's credentials ([Meter specs](#meter-specs)). The tables follow the code
and each command's `-h`.

## Install

```sh
go install github.com/lightwebinc/bflow/cmd/...@latest
```

Release tarballs `bflow_<version>_<os>_<arch>.tar.gz` (linux and darwin,
amd64 and arm64) on GitHub Releases hold every command plus `LICENSE`,
`NOTICE`, `LICENSE-THIRD-PARTY` and `README.md`; check them against the
release's `SHA256SUMS`. Release binaries are pure Go (no cgo), so they use
the `go` signature backend. The image is described
[below](#container-image).

| Command | What it is |
| --- | --- |
| [`bflow-payee`](#bflow-payee) | the payee daemon: payment lane, one station per channel, feed and tee |
| [`bflow-payer`](#bflow-payer) | the payer daemon |
| [`bflow-agent`](#bflow-agent) | the verify-only edge agent; holds no private key |
| [`bflow-station`](#bflow-station) | a station with many channels, one per neighbor (lab chain only) |
| [`bflow-claim`](#bflow-claim) | settles a channel's open leg for the payee |
| [`bflow-audit`](#bflow-audit) | keyless audit of a channel's settlements |
| [`bflow-sweep`](#bflow-sweep) | collects a station's commitment tokens into its wallet (lab chain only) |
| [`bflow-sim`](#bflow-sim) | the end-to-end simulation, the lab chain, an example contract |
| `bflow-rxmeter` | a consumer's own receive counter; its flags are in [rxmeter/README.md](../rxmeter/README.md) |
| [`bflow-lab`](#stubs) | a stub |

## Networks

The default network is bflow's synthetic lab chain, served by
`bflow-sim chain` on loopback (or in process by `bflow-sim`). Every coin on
the lab chain is minted by its faucet (faucet and coinbase: only on the
synthetic lab chain, for development and tests).

The daemons run on a real chain instead when `-header-source` is given
([A real chain](#a-real-chain)). That path has been run on a private test
chain with real proof of work, not on mainnet or the public testnet.

Three rules hold for every command:

- **Loopback only.** Every listen address, the payment lane, the tee, the
  lab chain and the wallet are a `host:port` whose host is a loopback IP
  literal (`127.0.0.1`, `[::1]`). Names, `localhost` included, and any other
  address are refused at start
  (`labchain: address is not a loopback IP literal`). A `bgw-tap` or
  `flow5-tap` URL must be plain `http` to a loopback IP. Two exceptions may
  be on other hosts: a `usage-tee` URL over `https` (plain `http` stays
  loopback only; [Meter specs](#meter-specs)), and a real chain's services
  (its broadcaster, its chain view and a header source whose headers are
  checked; [A real chain](#a-real-chain)).
- **Labeled examples.** A value marked LABELED EXAMPLE or LAB ONLY is a
  lab value, never a commercial term (see [seams.md](seams.md)).
- **Exit codes.** `2` for a flag or input the command refuses before it runs,
  `1` for a failure while running (for `bflow-sim`, any failed invariant),
  `0` on a normal finish. The daemons and `bflow-sim chain` also exit `0`
  on SIGINT, the image's stop signal.

## Shared flags of the daemons

`bflow-payee`, `bflow-payer` and `bflow-agent` share these.

| Flag | Default | Notes |
| --- | --- | --- |
| `-key-file` | none | identity private key: one line of 64 lowercase hex characters (32 bytes), file at most 256 bytes, mode 0600 or tighter (a file group or others may read or write is refused). Not on `bflow-agent`, which holds no private key |
| `-lab-key` | none | LAB ONLY: a deterministic lab identity from a label (`payer`, `payee`, ...). Give `-key-file` or `-lab-key`, never both, never neither. Not on `bflow-agent` |
| `-chain` | `127.0.0.1:18332`; none on the agent | the lab chain API (`bflow-sim chain`). The payer also takes every deposit from its faucet (coinbase: only on the synthetic lab chain, for development and tests). Optional on the agent, where it is the header source for the refund window. Not with `-header-source` |
| `-header-source`, `-regtest` | none | run on a real chain: see [A real chain](#a-real-chain) |
| `-schedule` | the labeled example | a `bflow-rates-v1` rate-schedule file; repeatable. When given, only the listed schedules are held, so list every schedule the contract pins |
| `-meter` | `none` | the meter adapter; see [Meter specs](#meter-specs) |
| `-tick` | `1s` | the step (payee, payer) or follow (agent) interval; must be positive (zero or less panics at start) |
| `-session` | `brc103` | the payment lane's session, `brc103` or `plain`; payee and payer must match. `brc103` is BRC-103 mutual authentication: the payer accepts only the contract's payee key, the payee binds each connection to the key the payer's handshake claims, treats that key as proven only once the payer's first signed message verifies, and refuses envelopes signed by any other key, and certificates are carried but never required. `plain` is the bare loopback lane with an envelope nonce window ([protocol.md](protocol.md#identity-and-session)). Not on `bflow-agent` |
| `-sig-backend` | native when compiled in, else `go` | `native` or `go`. Asking for `native` in a binary built without `-tags bdk` is an error, never a silent fallback |

## bflow-payee

The payee: payment lane listener, one station per channel, the funded-state
feed and the tee. It holds the payee key (the claim and treasury stand-in).

| Flag | Default | Notes |
| --- | --- | --- |
| `-listen` | `127.0.0.1:9600` | the payment lane |
| `-http` | `127.0.0.1:9601` | `GET /v1/funded` (the feed) and `GET /v1/tee` (for agents); empty disables both |
| `-feed-file` | none | also write the feed atomically to this file every tick |
| `-state-dir` | none (memory only) | one state file per channel, `<channel id>.json`, resumed on restart. A channel whose file does not restore is logged, kept on disk and retried, never deleted |
| `-escalations` | none | append escalation records (the durable-path seam) to this file, one canonical JSON line each |
| `-throttle-bps` | `8333` | LABELED EXAMPLE: the feed's throttle, bytes per second (the packet rate is fixed at 10 per second) |
| `-closed-grace` | `1h` | LABELED EXAMPLE: how long a closed channel stays listed in the feed before it is left out (`0`: the default). A consumer reads a channel the feed does not list as not funded |
| `-lab-mine` | `true` | LAB ONLY: mine `confirmation_depth` blocks after each broadcast (coinbase: only on the synthetic lab chain, for development and tests). Off on a real chain, where setting it is refused |
| `-settle-delay` | `30s` | how long after its end, plus `-meter-lag` periods, a period waits for the meter's record (an accepted reading covering the period's end: it starts before that end and ends at or after it; a reading wholly in the next period does not count) before it closes without it. With the record in, the period closes at its end plus the 2 s grace. Keep it above the meter path's delay (an aggregator tee scraped every 15 s): a period closed before its record is in moves that use into the next period (the station logs `late_record` once for each late period, and the reconciliation flags the period the gap opens). Only the close and the summary wait; the feed is decided on the live meter. It must be at least 0 and under the contract's period (`settlement.interval_sec`): a negative value stops the command, and a channel whose period is not longer is refused. Only an in-channel reading, at most one period past now, counts as the record |
| `-meter-lag` | `-1` (auto) | whole periods after its end the meter's source ships a period's record; a period waits this many periods plus `-settle-delay` for it. `-1`: `1` for `usage-tee`, else `0`. The 1BSV listener in channel mode (aligned and stamped) ships each period's record at the period's end plus its `-meter-grace` (10 s); listener releases before that ship it at the next period's end, and against those a lag of `0` lands every edge record after its period closed and books it into the next: the payee's cumulative then trails the payer's by a period's use, the payee logs `late_record` each period, and the reconciliation flags the period the gap opens (10,000 bp: the payee has nothing for it) and any where the use changes beyond the tolerance. `1` is safe for both, since the wait ends as soon as the record is in. `0` suits the newer listener only while `-settle-delay` stays above its grace plus the tee path's delay. At most `3` |
| `-no-reanchor` | off | sign no cooperative re-anchor: every leg is settled once the payer has funded the next one with new coin |
| `-settle`, `-chain-view` | none | with `-header-source`: see [A real chain](#a-real-chain) |
| `-wallet`, `-wallet-budget`, `-wallet-clear-hold` | none | with `-header-source`, optional: the wallet that funds an owed credit return the channel's tokens and the payee's credit change do not cover, its budget per channel, and the release of a wallet hold ([A real chain](#a-real-chain)). On the lab chain the lab faucet does this |

Prepaid credit the payee could not return when it settled is owed back
and returned later on its own ([protocol.md](protocol.md#prepaid-credit)):
from the channel's tokens and the payee's credit change first, from the
wallet for what they do not cover. Without `-wallet` on a real chain such a
return waits, logged, and the audit reports the credit still owed; only
`bflow-claim -write-off-owed` stops it. A return not mined in 6 blocks is
bumped once by a child from its change; the payer's next leg waits for it
at most 144 blocks (`credit_return_lapsed`), and never so long that the
open's refund lock time could no longer be taken (`open_undeferred`). A
return mined after that leg opened is late (`credit_returned_late`): the
payee keeps the leg's net and deducts the return from the next credit due
(the close and every own settlement pay at least the floor plus the late
returns; the payer's commitments target floor + late total + headroom).

The payee accepts any valid contract that names it and pins a schedule it
holds, within subject ownership and its admission bounds. It has no
counter-proposal policy, so a proposal pinning a schedule it does not hold
is rejected with `rate_schedule_not_held` and no counter.
Its admission bounds (`station.Limits`) are fixed in code: 4,096 stations,
64 unfunded contracts, 2 per payer, 4 accepted per connection, and a
contract never funded expires after an hour.

## bflow-payer

The payer: proposes, funds legs from the lab faucet (coinbase: only on the
synthetic lab chain, for development and tests) or, on a real chain, from a
BRC-100 wallet, meters, reconciles, commits, SPV-verifies every settlement,
refunds, closes.

| Flag | Default | Notes |
| --- | --- | --- |
| `-payee` | `127.0.0.1:9600` | the payee's payment lane; redialed every tick while down |
| `-contract` | none | the proposal, a canonical contract file, version 3 or 4 ([below](#contract-file)). A `channel_id` of 64 zeros draws a fresh one. Ignored when the state file exists |
| `-state` | none, **required** | the payer's state file, written atomically after every step and message. With an existing file the payer resumes |
| `-deposit` | `100000` | LABELED EXAMPLE: satoshis per leg; `0` means the default (value shaping is a commercial seam) |
| `-refund-blocks` | `144` | LABELED EXAMPLE: refund lock time above the tip, in blocks; `0` means the default. The payee refuses fewer than the larger of 6 and `confirmation_depth` + 3 |
| `-reanchor` | off | settle by cooperative re-anchor: when the payee asks to settle, the rest of the leg's deposit becomes the next leg inside the settlement itself, with no new coin and no wait for a block. A re-anchor the payee does not take within 30 seconds, one that would leave less than a settlement fee plus the roll margin, or one that would carry more than `-reanchor-cap`, falls back to a newly funded leg. Off by default because what a re-anchor carries on can be held up by a payee that signs the settlement twice ([protocol.md](protocol.md#what-a-re-anchor-puts-at-risk)) |
| `-reanchor-cap` | `10` | with `-reanchor`: the most a re-anchor may carry into the next leg, as a percentage of `-deposit`, 1 to 100. Above it the leg is settled and a new leg is funded. With the default the payer re-anchors only when at most 10% of `-deposit` would be carried on. The remainder must also cover a settlement fee plus the roll margin (twice `prepay_cap_sat`), so with a deposit below about 20 times `prepay_cap_sat` nothing passes both tests at the default and every settlement funds a new leg |
| `-close-after` | `0` (never) | close the channel this long after start. The close pays the final settled floor (or, with nothing owed above the leg's base, the 21 sat close token); prepaid credit above it is not paid, and credit an earlier roll carried is returned by the payee. A close the payee refuses as not final (`close_not_final`: it has reconciled a later period, or holds late owed returns the payer has not verified yet) is signed again over that period, or once the payer has verified them. A close that is not yet possible (a leg that has just rolled owes nothing yet) is retried every tick. The payer exits `0` once the channel is closed on-chain. A 1BSV channel-mode consumer is opted out first: close only after the boundary the broker returns for the opt-out has passed. A channel closed while its consumer is still in channel mode is served as `dropped`/`closed` by the edge agent, so delivery to the consumer is refused until the opt-out takes effect (up to two periods) |
| `-accept-counter-schedule` | none | take a counter-proposal that only switches to this rate-schedule ref; repeatable. Without it the payer refuses any counter that changes pricing, segments or enforcement, and never takes one that changes the channel, the parties or the arrangement |
| `-lab-mine` | `true` | LAB ONLY: as on the payee |
| `-payee-lag` | `-1` (auto) | whole periods after its end the payee's summary for a period is expected (its `-meter-lag`); until then an own summary waiting for it holds no commitment and is not sent again. `-1`: `1` with a `usage-tee` meter, else `0`. With a `usage-tee` meter it must be at least `1` (`0` stops the command), and the payer holds each period's close until the payee's summary for it is in or overdue (this lag, `-payee-settle-delay`, the grace and 5 s, on a link up 5 s, summed over its connections on a link that keeps dropping), then caps its own volume of each subject the payee marks off the channel (`off_channel`) at the payee's (the rise of its signed cumulatives); a mark that comes later is taken back at the next close. Its own counter stamps every period: only the edge's records tell the periods off the channel ([architecture.md](architecture.md)) |
| `-payee-settle-delay` | `30s` | the payee's `-settle-delay`: its summary of a period whose record is late comes that much later, so the payer waits that much longer for it before taking the summary as overdue. Under the contract's period |
| `-settle`, `-chain-view`, `-wallet`, `-wallet-budget`, `-wallet-clear-hold` | none | with `-header-source`: see [A real chain](#a-real-chain) |

Fixed in code (labeled examples, `station.Policy`): settle fee 300,
refund fee 200 and funding fee 100 satoshis, headroom of
`lookahead_periods` + 2 periods of recent spend within `prepay_cap_sat`
(the opening commitment, before any period is reconciled, is the whole
`prepay_cap_sat`: prepaid credit, never payment; the gate wants owed plus
`lookahead_periods` of spend, so no opening avoids a throttle at a rate above
`prepay_cap_sat` / (1 + `lookahead_periods`) per period: size the cap above
that), a credit refund fee rate
of 100 sat/kB (`CreditFeePerKB`, paid from the payee's share; a refund
below 20 sat after it is recorded and logged as `credit_unsent`, not sent),
and a period grace of 2 s. Under `net-settle` the net payer pays the settle
fee on each net transaction and asks its wallet for three fees more than the
net (room for two replacements on the same coin, each with a higher fee).
The net payee sets no fee floor: a net transaction counts once it is mined
and proven.

## bflow-agent

The verify-only edge agent. It has no flag that loads a private key.

| Flag | Default | Notes |
| --- | --- | --- |
| `-payee-key` | none, **required** | the operator's payee identity key, 33-byte compressed hex, pinned and passed through the strict key gate |
| `-channel` | none, **required** | a channel id, 64 hex; repeat it once per channel (at most 256): one feed lists them all |
| `-meter` | none, **required** | the agent's own meter ([Meter specs](#meter-specs)); `none` must be given explicitly and verifies nothing owed. A channel whose contract the adapter cannot meter is held throttled (`no_meter`) |
| `-follow-timeout` | `5s` | bound on one channel's tee read and meter poll per tick; channels are followed one after another, so N slow channels delay a tick by up to N times this (the feed ages: the listener holds, then throttles) |
| `-tee` | `127.0.0.1:9601` | the payee's `-http` address |
| `-http` | `127.0.0.1:9602` | the agent's own feed, `GET /v1/funded` |
| `-feed-file` | none | also write the feed atomically every tick |
| `-stale-after` | one contract period | tee silence before the gate holds; the hold lasts the contract's `stale_windows` credit windows (one for contract v3), then a funded payer is throttled, never dropped |
| `-escalations` | none | as on the payee |
| `-throttle-bps` | `8333` | LABELED EXAMPLE: as on the payee |
| `-closed-grace` | `1h` | LABELED EXAMPLE: as on the payee |

With `-header-source` (and `-regtest` for a private test chain) the agent
reads the chain tip for the refund window from a real chain's header source
in place of `-chain`. It takes no broadcaster, chain view or wallet: it
sends nothing and holds no coin.

The agent builds its meter once the tee has shown it the contract. It keeps
no state file: it rebuilds from the tee, which keeps every record of the
channel, so a restart reads each channel again from its first
record. The feed answers 503 until every channel has read the tee to its
end, been found unknown to the tee (404: listed nowhere, asked again every
tick), or been found missing records (`ErrTeeGap`, a fault on the payee's
host: the channel's gate holds).

## bflow-claim

Claims a channel for the payee: completes the smallest commitment the payee
holds on the open leg that covers the settled floor (the latest reconciled
period, rated), writes it to the state file, broadcasts it with a credit
refund that returns what it pays above the floor to the payer's
`"<channel_id> credit-refund <leg>"` key, and waits until the chain proves it to
the contract's `confirmation_depth`. Commitments are the settled floor plus
prepaid credit: settlement pays the floor, unused credit returns to the
payer ([protocol.md](protocol.md#close)). Use it when
a payer is gone and its channel should be settled now. Stop `bflow-payee`
first: one process at a time owns a state file, and the claim is refused
(exit `2`) while the payee daemon holds its state directory. Running it
again is safe.

| Flag | Default | Notes |
| --- | --- | --- |
| `-state` | none, **required** | the payee's state file of the channel, `<state-dir>/<channel id>.json` |
| `-key-file`, `-lab-key` | none | the payee's identity key, as `bflow-payee` takes it |
| `-schedule` | the labeled example | rate schedule file; repeatable |
| `-chain` | `127.0.0.1:18332` | the lab chain |
| `-header-source`, `-regtest`, `-settle`, `-chain-view` | none | a real chain, as on the payee ([A real chain](#a-real-chain)) |
| `-wait` | `0` | how long to wait for the claim to be proven to depth |
| `-poll` | `5s` | how often to ask the chain while waiting |
| `-lab-mine` | `false` | LAB ONLY: mine `confirmation_depth` blocks after the broadcast (coinbase: only on the synthetic lab chain, for development and tests) |
| `-write-off-owed <leg>` | none | claim nothing: write off the prepaid credit the payee still owes back on that leg. It is recorded as not returned (`unreturned_sat`, an audit finding) with `-why`, and its tokens are released to the sweep. The payee returns owed credit on its own; this is the operator's choice to stop (no wallet, every return refused, a return never mined). Refused while a return of the leg is on its way and not lapsed (144 blocks after it went to the chain), and when nothing is owed on it. A lapsed return mined after all takes back what it returns from the amount written off |
| `-why` | none | with `-write-off-owed`, **required**: the reason, kept in the state file |

Exit status: `0` claimed and proven to depth, or nothing was owed, or the
credit written off; `3` claimed but not proven within `-wait` (run it
again); `1` or `2` on an error.

## bflow-audit

Checks a channel's settlements against the chain and the summaries both
parties signed. It holds no key, never writes the state file and never
submits a transaction ([protocol.md](protocol.md#audit)).

| Flag | Default | Notes |
| --- | --- | --- |
| `-state` | none | a payer's or a payee's state file of the channel. Read, never written |
| `-schedule` | the labeled example | rate schedule file; repeatable |
| `-chain` | `127.0.0.1:18332` | the lab chain |
| `-header-source`, `-regtest`, `-chain-view` | none | a real chain. No broadcaster is taken: the audit only reads |
| `-json` | off | print the report as JSON |
| `-prove` | none | with `-state`: write the proof of one leaf, `<period>:<egress\|ingress>`, and stop. No chain is asked |
| `-out` | standard output | with `-prove`: the file to write |
| `-contract`, `-txid`, `-proof` | none | verify a leaf proof against the usage root of the mined settlement `-txid`, with the contract and no state file |

Exit status: `0` no finding; `1` findings, or a leaf that does not verify;
`2` the audit could not run (a bad file, a schedule not held, a signature on
a summary that does not verify, a chain that does not answer); `3` the
state file records no settlement, so nothing was checked on chain.

## bflow-station

A station with many channels (`station.Host`): one payee lane for every
channel a neighbor pays it on, its own payer half for each net-settle
neighbor, and the net settlement step of every link each period. Lab chain
only. `-config` names a JSON host file (unknown members are refused):

```json
{"lab_key":"station x","chain":"127.0.0.1:18332","listen":"127.0.0.1:9700",
 "state_dir":"/var/lib/bflow-station","step":"1s","lab_mine":true,
 "neighbors":[
  {"name":"p1","key":"<33-byte hex>","relation":"peer",
   "pays":{"contract":"x-p1.contract.json","state":"x-p1.json","addr":"127.0.0.1:9701"}},
  {"name":"c","key":"<33-byte hex>","relation":"customer","standing":false}]}
```

`step` is how often the daemon steps its channels (default `1s`). A
channel whose contract window opened long before the station started
catches up over several steps: each step closes at most 64 periods, or the
periods one step spans plus one when that is more, so the backlog always
shrinks and requests are answered between steps. Summaries are sent no
further ahead than the neighbor keeps (64 periods past what it has
reconciled or closed); the rest follow as it catches up, without a
reconnect.

`relation` is `customer`, `provider` or `peer`; a customer without
`standing` prepays, every other neighbor net-settles and names `pays`, the
payer half (its contract is proposed when its state file does not exist
yet; otherwise the state file is restored). `schedule_ref` pins the rate a
neighbor's contracts must carry; `key_file`, `session` and `schedules` are
as for the other daemons (a key file must be mode 0600 or tighter). The
payee channels live in `<state_dir>/payee`, locked while the daemon runs;
each `pays.state` is locked exclusively too, as `bflow-payer` and
`bflow-claim` lock theirs, so a second daemon or a payer on the same file
is refused (exit 2), and it may not lie inside `<state_dir>/payee` (exit
2). A `pays.state` that cannot be read for any reason but not existing
exits 1; only a missing one is proposed anew.

Closing a net-settle neighbor's link: with `http` set, run
`bflow-station close -http <http> -config <host config> -neighbor <name>
[-reason <text>]` (the reason defaults to `operator`) against the running daemon (it posts
`{"neighbor":..,"reason":..}` to `POST /v1/close`, loopback only). Only
the operator can close: the daemon makes a control token at
`<host config>.token` (mode 0600; one readable by group or others refuses
the start, exit 2) and the endpoint requires it as `Authorization: Bearer`,
`Content-Type: application/json`, a loopback Host and no `Origin` header,
so a web page cannot fire it. One close request runs for at most 30 s, its wait for the step locks included. The host runs the close under the
neighbor's step lock (`Host.CloseNeighbor`, `Sovereign.Close`), never
inside a step: this station names the final period (the current one,
never one already recorded), both stations converge on the earlier final
period, and the link pays the net of the two halves' reconciled summaries
through it, the final period's change paid even below
`pricing.minimum_settlement_sat`. A payment in flight (sent and not
mined, or awaiting the neighbor's proof) stays on the ledger and settles
in later steps; both halves close once the final period is recorded and
paid. The neighbor's station closes too (its own close, or the close
notice it adopts). The answer is JSON (`neighbor`, `channel`, `closed`):
`closed` is false until the final period is recorded; `404` names an
unknown neighbor; `409` a prepay customer (its payer closes the channel),
a link not paired yet, or one already closed; `500` any other error,
which may come after the close was recorded (a step of the close failed,
or the 30 s ran out): the close then carries on in the daemon's later
steps, so read the link's state (`closed`, the station's log) before
asking again, and a second request for a link already closed answers
`409`. A request waiting on a step in progress for the step locks gives
up at the 30 s too. The command exits 0 on
`200`, 1 on any other answer, 2 on bad flags. Without a close, a link
closes at its contract's `expires_at`.

Changing a neighbor's channel: close the link (above), keep the daemon running on
the old `pays.state` until every period on its ledger is final (a period
sent and not yet mined, or awaiting the neighbor's proof, still settles
on the old link), then stop it, point `pays.state` at a new path and
`pays.contract` at the new contract, and start it. While a payer state
file to the same neighbor beside `pays.state` still has a period not
final, the daemon refuses to start (exit 2) with a message to wait until
that channel settles; only the directory of `pays.state` is scanned, and
paths are compared with symbolic links resolved, so a link to
`pays.state` is `pays.state`. The host refuses the same replacement in
the library (`Host.Attach`), and its admission refuses the neighbor's new
net channel (`previous_channel_not_settled`) while the attached payer
half, open or closed, has a period not final. The payer state file keeps
the id of the paid channel it is paired with (`net_paid`) and the paid
half's file the payer channel (`net_pays`), so a restart pairs each with
the other only. An old payer state file to the neighbor that is not closed
refuses the start (exit 2) even with nothing pending. At start, an old
payer state file beside `pays.state` that is closed and final has its paid half closed if a crash left it open. The
daemon logs a neighbor's last step error each time it changes. Each step's error is logged by neighbor; the
other neighbors keep stepping. SIGINT or SIGTERM stops it (exit 0); a bad
config exits 2.

Meters, the feed and escalation (a transit station's channels):

| Member | Default | Meaning |
| --- | --- | --- |
| `http` | none | a loopback IP literal and port: `GET /v1/funded`, the funded-state feed of every channel the neighbors pay this station on (its `channels` member names each channel's payer, schema and state), and `GET /v1/tee`. No feed is served until every channel is restored |
| `throttle` | zero | the feed's bucket for a throttled payer, `bytes_per_second` and `packets_per_second` (LABELED EXAMPLE values; zero passes nothing while throttled) |
| `escalations` | none | a file the delinquency evidence is appended to (as `bflow-payee -escalations`); with it a channel lapsed past `max_unsettled_periods` goes delinquent and takes the contract's `delinquency_action` (for example a stop). Without it the channel still goes delinquent then, recorded nowhere, and keeps its `lapse_action` (for example throttled). Either way a prepay channel stays delinquent until the payer commits more than it had at the escalation (a new payment update or a new channel); a net-settle channel recovers when its overdue amount settles |
| `neighbors[].meter` | none | the meter of every channel with that neighbor, in `-meter`'s forms: `flow5-tap:<url>` for a bgateway transit station's or site's link meter, `bgw-tap:<url>` for a router's. One adapter per channel; a tap's reader keeps only the contract's subjects, so one tap may serve every neighbor |

## bflow-sweep

Collects the settlement commitment tokens a station's state files record
as paid to it into its wallet (lab chain only): one transaction spends
every token still unspent to one P2PKH output, the total less the fee.
Each `-state` is a payee's channel file (its commitments, re-anchors and
close, each output 0 at `"<channel_id> <seq>"` or `"<channel_id> close"`,
and the payee's change of each credit refund, output 1 at
`"<channel_id> credit <leg>"`, or of each owed return, output 1 at
`"<channel_id> credit-owed-change <leg> <n>"`, or output 0 of its bump at
`"<channel_id> credit-owed-bump <leg> <n>"` once mined)
or a net-settle payer half (the periods the neighbor paid, output 0 at
`"<paid half's channel_id> net <period>"`). State files are read, never
written, so the daemons may keep running. While a channel is open, a
settlement token above the settled floor (a roll settles at the best, and
the close returns that credit from the token) is held and reported as a
skip, as are all of a channel's tokens while a credit refund or owed
return is not yet announced (or not yet built; a lapsed owed return holds
only what it spends), and its tokens above the
floor, its close token and the payee's credit change while any credit is
recorded as still owed back; the payee returns owed credit on its own
(`CREDIT_RETURNED`, [protocol.md](protocol.md#prepaid-credit)), and they
are released once nothing is owed. A payer half keeps the periods
the neighbor paid after they leave its recent final periods
(`net_tokens`, the latest 4096), so a sweep missed for a while loses none.

| Flag | Default | Meaning |
|---|---|---|
| `-lab-key`, `-key-file` | none | the station's identity key |
| `-chain` | `127.0.0.1:18332` | the lab chain |
| `-state` | none | a state file; repeatable |
| `-to` | the default key | the output's key, 33-byte hex. Default: the station's own key under key id `"bflow sweep <txid>:<vout>"` of the sweep's first input, counterparty anyone: found again from the sweep transaction |
| `-fee-per-kb` | `100` | fee in sat per 1000 bytes of the signed transaction; 1 to 100000 (a fee that would overflow is refused); a token not above its own input fee (about 115 bytes) is held, and a sweep short of fee plus dust reports `max_fee_per_kb` |
| `-min-conf` | `1` | confirmations a token needs; at least 1 |
| `-log` | `bflow-sweep.log` beside the first `-state` | the sweep log: mode 0600 (looser is refused), one JSON line per sweep (`txid`, `key_id`, amounts, `raw`, `swept`), appended and synced before the sweep is submitted |
| `-periods a-b` | none | recovery, with one payer-half `-state`: net periods its file no longer lists. With `-txid` (repeatable) each period's key id is tried on output 0 of each transaction; without, each period's token key is printed (`<period> <key id> <key>`) to find the transactions by. At most 4096 periods |
| `-txid` | none | with `-periods`: a transaction whose output 0 may hold a net token of those periods; repeatable |
| `-dry-run` | off | build and sign, print, do not submit or log |
| `-every` | `0` (once) | sweep again at this interval until stopped |
| `-lab-mine` | off | mine a block after the sweep (synthetic lab chain only) |

A token is spent only when it has `-min-conf` confirmations, is unspent
and is locked to the station's key under the key id named; any other is
left out with its reason (`skips`). At most 64 tokens go in one sweep; the
rest wait for the next. A total below the fee plus 20 sat is left for a
later sweep. Running it again is safe: a token already spent is skipped.
A log that cannot be written stops the sweep unsent. It prints one JSON
line per sweep (`txid`, `key_id`, `inputs`, `in_sat`, `fee_sat`,
`out_sat`, `sent`, `skips`, `swept`). Exit status: `0` swept or nothing to
sweep, `1` a state file not read, the log not written or the chain refused
the sweep, `2` bad flags.

## A real chain

`-header-source` moves a daemon from the lab chain to a real chain. The
values are in the forms bcommon reads, the same as in the other
applications built on it.

| Flag | On | Notes |
| --- | --- | --- |
| `-header-source` | payee, payer, agent, claim, audit | the SPV header source, one of two kinds. **This host's own header daemon**, by its bare URL (`http://127.0.0.1:8090`): it serves no header fields, so nothing it says can be checked, and it is trusted. For that reason it must be a loopback IP literal; a bare URL to any other host, or to a name, is refused at start. **A source that serves header fields**, on any host: `chaintracks:<url>`, `bhs:<url>` (a block-headers-service), `arcade:<url>`, `wallet:<url>`, `woc:main`, `woc:test`. Every header it serves is hashed and its proof of work checked. The daemon reads the tip once at start (and, from a source that serves header fields, checks the tip header's work) and exits `2` if the source is down, reports height 0 or fails the check |
| `-regtest` | payee, payer, agent, claim, audit | the chain is a test chain with no work floor: a header is held to its own target. Without it only a source held to mainnet's difficulty floor is taken, so a test chain's headers are refused and so is `woc:test`. Also what allows `-lab-key` on a real chain |
| `-settle` | payee, payer, claim | the broadcaster: `arcade:<url>` or `arc:<url>`. A leg that gives no answer (`tcp:`, `rpc:`) is refused: the daemon must know the network took a transaction. **Required** |
| `-chain-view` | payee, payer, claim, audit | where transactions and proofs are read by txid: `asset:<url>` for a node's asset API, `woc:main` or `woc:test`, or several separated by commas. Every proof it answers is checked against the header source. **Required** |
| `-wallet` | payer; payee, optional | the BRC-100 wallet that funds each leg (payer), or an owed credit return the channel's tokens do not cover (payee): `json+http://127.0.0.1:3321` for a desktop wallet's JSON interface, `http://127.0.0.1:<port>` for the wallet wire. This host only: the host must be a loopback IP literal, and a wallet on another machine (`auth+https://...`) is refused at start. The wallet may ask its user to approve each payment. **Required** on the payer |
| `-wallet-budget` | payer; payee with `-wallet` | the payee's: the most satoshis each channel may take from the wallet for owed credit returns, kept in that channel's state file (required with `-wallet`; a channel asks for at most 4 coins per credit). The payer's: the most satoshis this channel may take from the wallet. Each leg takes the deposit, the funding fee and 1,000 satoshis; every settlement needs a new leg. **Required**, no default; a budget below one leg's need is refused at start. What was asked so far is kept in the state file, so the count carries on across restarts; give a larger budget to let more legs roll |
| `-wallet-clear-hold <key id>` | payer; payee with `-wallet` | when resuming state: drop the hold left by a payment the wallet may have made and the station does not hold. Its value is the key id of that hold, as the log line `wallet_held` names it (with the amount and the time). Give it for one start, after looking into that payment in the wallet. The payer's: refused at start, exit `2`, when the key id is not the one of the hold on file, when no hold is on file, and when there is no state file. The payee's: cleared in the one channel whose state file holds it (a wallet key id is that channel's own); refused at start when no channel's state file holds it, and without `-state-dir`. Either way it cannot stay in a service's command line. The amount stays counted against the budget |

Refused at start, exit `2`: any of these flags without `-header-source`;
`-header-source` together with `-chain` or `-lab-mine=true`; a missing
required flag; `-lab-key` without `-regtest`; a bare-URL header source
that is not a loopback IP literal; a header source of a network with no
work floor (`woc:test`) without `-regtest`; a wallet that is not on this
host; a `-wallet-budget` below one leg's need.

**What is trusted.** A header source named by a bare loopback URL is the
host's own header daemon, and bflow believes what it says about merkle
roots and the tip: run one you operate, on the same host. Every other
header source has to show its work. Its tip is still only its word, so
before a transaction counts as `confirmation_depth` deep, the daemon reads
the header of the transaction's block and of each block counted on top of
it, checks the work of each, and checks that each names the one below as
its parent. With `-regtest` the work asked of a header is only its own
target, which on a test chain is close to none: `confirmation_depth` on
such a chain protects against accidents, not against someone who mines.

What differs from the lab chain while running:

- Nothing is mined on demand. A leg is funded, and a settlement verified,
  when the chain's next block holds the transaction and `confirmation_depth`
  is reached.
- A transaction the broadcaster or the network does not take is logged and
  sent again every `-tick`; the broadcaster is asked first what became of
  it, so it is not sent twice.
- The wallet is asked only once the chain tip is known and the leg's
  numbers have passed their checks. The amount counts against
  `-wallet-budget` from the moment the wallet is asked.
- If the wallet's answer says its user denied the payment or the wallet
  lacks the funds (an error text containing `user denied` or
  `denied by the user`, or the code `WERR_INSUFFICIENT_FUNDS` spelled
  exactly so), nothing was spent: the amount is given back to the budget and
  the payer waits before asking again, 30 seconds after the first denial and
  twice as long after each further one in a row, up to 10 minutes. A payment
  starts the wait over. After any other failure the wallet may have paid: a
  broken connection, an error of another kind (any other text with "denied"
  in it included), a payment it could not finish sending, the wait of 2
  minutes ending, or an answer that is not the payment asked for. The payer
  then logs the txid if it has one and the key id the coin is at, keeps the
  amount counted, and holds: it asks the wallet for nothing more.
- A hold is written to the state file before the wallet is asked and lifted
  only when the payment is in hand or plainly denied, so a payer that stops
  while the wallet is answering comes back held. A restart keeps a hold and
  logs it (`wallet_held`). Look in the wallet for a payment of that amount
  to that key id, then start the payer once with
  `-wallet-clear-hold "<that key id>"`. A payee's wallet holds the same
  way for an owed credit return (that channel's owed returns wait for the
  wallet meanwhile); start the payee once with the same flag.
- A start at which the budget left does not cover another leg logs
  `wallet_budget`: the channel runs on the legs it has until a larger
  `-wallet-budget` is given.
- A leg's funding the broadcaster did not take, or gave no verdict on, is
  submitted again every `-tick` until the leg's refund lock time. A funding
  submitted even once may be on chain, so that leg keeps its contract alive
  past the 30 minutes below, and its refund is sent at the lock time.
- The first leg is opened when the payee accepts the contract. If it cannot
  be opened then (no chain tip, a denying wallet, no connection), the payer
  tries again every `-tick`, but it asks the wallet only while it is
  connected to the payee and only within 30 minutes of the acceptance. A
  payee drops an accepted contract with no funded leg after one hour, so
  past the 30 minutes the payer marks the contract dead (`contract_dead`),
  pays nothing more into it, and names any coin the wallet already paid for
  it (`wallet_coin_stranded`: transaction, output, key id and amount). A
  dead contract is not revived: propose a new channel.
- A payment the wallet made is written to the state file before a leg is
  built from it. If the leg cannot be built then, or the payer restarts, the
  same coin is used at the next attempt; the wallet is not asked twice for
  one leg. Each start logs a coin on file (`wallet_coin`). A coin that can
  never build a leg, for example because the deposit was raised above it
  between two runs, stays on file, is logged as an error with its details,
  and needs the operator: nothing here spends it. A channel that closes
  with a coin on file names it too.
- The payer sends `CHANNEL_FUNDED` for a new leg again every 30 seconds
  until the payee has settled the leg before it, so a payee that refused the
  evidence while its header source was far behind takes it once it has
  caught up.
- Funding evidence that names a block one or two above the payee's own tip
  waits for the payee's header source to catch up. Evidence further above
  the tip is refused. Evidence still waiting at the leg's refund lock time is
  dropped, and the payee logs `funding_waits` and `funding_expired` once
  each.
- Coin the channel leaves over is not returned to the wallet. It stays at
  keys derived from the payer's identity key: funding change at key id
  `bflow wallet <random> change`, settlement change at
  `<channel_id> change <leg>`, a deposit refund at `<channel_id> refund <leg>`,
  unused prepaid credit the payee returns at `<channel_id> credit-refund <leg>`,
  and credit it returns later (owed) at `<channel_id> credit-owed <leg> <n>`. The
  payer logs each wallet payment with its key id. The payee's income is at
  its settlement and close keys. Keep the key files: they are the only way
  to that coin.

## bflow-sim

### The simulation

`bflow-sim [flags]` runs a bound channel, a refund channel and a sovereign
link in one process on a virtual clock, then a channel that settles by
cooperative re-anchor, is claimed and is audited, and checks 39 invariants.

| Flag | Default | Notes |
| --- | --- | --- |
| `-periods` | `14` | metered periods on the main channel; values below 14 are raised to 14 |
| `-state-dir` | a temporary directory, removed after | where the stations write their state files |
| `-sig-backend` | native when compiled in, else `go` | as above |
| `-v` | off | print every station event |

### `bflow-sim chain`

Serves the lab chain and its faucet ([architecture.md](architecture.md#the-lab-chain)).
The faucet mints lab faucet transactions and `POST /v1/mine` mines lab
coinbases (faucet and coinbase: only on the synthetic lab chain, for
development and tests).

| Flag | Default | Notes |
| --- | --- | --- |
| `-listen` | `127.0.0.1:18332` | loopback address for the API and the faucet |
| `-seed` | `1` | lab chain seed |

### `bflow-sim contract`

Prints a canonical, LABELED EXAMPLE contract proposal on stdout: lab keys
by label, the example schedule pinned, a fresh channel id, a 30-day term.

| Flag | Default | Notes |
| --- | --- | --- |
| `-schema` | `usage-v1` | `usage-v1` (bound mode, egress and ingress metered), `flow5-v1` or `gateway-v1` (sovereign mode in the example, egress metered). Egress is billed |
| `-subject` | `cu_lab000000001` | the metered subject: a consumer id, a link id, or for `gateway-v1` a publisher identity key (33-byte hex) |
| `-interval` | `60` | the period, in seconds |
| `-in` | the next whole minute | effective this long from now, truncated to whole seconds |
| `-payer-lab-key` | `payer` | the payer's lab key label |
| `-payee-lab-key` | `payee` | the payee's lab key label |

### Stubs

`bflow-lab` takes no flags; it prints what replaces it and exits 2.

## Meter specs

`-meter` selects the adapter a daemon reads its own meter from. The adapter
must match the contract's `leaf_schema`.

| Spec | Schema | Source |
| --- | --- | --- |
| `none` | any | no meter (a payer that only pays) |
| `usagerecord:<file>[:<edge_id>]` | `usage-v1` | recorded 1BSV listener records, one JSON object per line; `<edge_id>` stands in for records that carry none. Records whose `consumer_id` is not a contract subject are skipped |
| `usage-tee:<url>[:<edge_id>]` | `usage-v1` | a 1BSV usage tee (the site aggregator's `GET /v1/usage/tee`, or a consumer's `bflow-rxmeter`): plain http on loopback or https. Only records stamped with the contract's `channel_id` are billed, from their channel-local cumulatives (`channel_*_total`, `channel_series`); a stamped record without them is refused, so the edge needs shard-listener-1bsv v0.51.1 or later. An unstamped or other-channel record marks its subject off the channel for the period |
| `bgw-tap:<url>` | `gateway-v1` | the bgateway router's tap, for example `bgw-tap:http://127.0.0.1:18790`; any path in the URL is replaced by the tap's `/v1/bflow/usage` |
| `flow5-tap:<url>` | `flow5-v1` | a bgateway site gateway's link meter, for example `flow5-tap:http://127.0.0.1:9751`; the same tap document as `bgw-tap`, one leaf per directed link, the record giving the period |
| `flow5:<link>:<seed>[:<scale_bp>]` | `flow5-v1` | synthetic readings, one period per contract period: 8 flows, about 150,000 bytes per flow per period. Two meters with the same seed see the same true traffic; `<scale_bp>` reads it in basis points of the truth (`9990` reads 0.1% low; omitted or `0` reads exactly) |

A `usage-tee` meter reads its credentials from the environment:

| Variable | Use |
| --- | --- |
| `BFLOW_TEE_TOKEN` | sent as a bearer token on every read |
| `BFLOW_TEE_CERT`, `BFLOW_TEE_KEY`, `BFLOW_TEE_CA` | a client certificate, its key and the CA file for an `https` tee (TLS 1.3, mutual). All three or none: one or two set stops the command |

**Upgrade order for a usage tee.** The edge runs shard-listener-1bsv
v0.51.1 or later (channel-local totals and `channel_series` on its wire)
before any bflow reads its tee. Then upgrade payers before payees: a payee's
`METER_SUMMARY` may carry `off_channel`, which an older payer refuses.

## Contract file

The contract is canonical JSON, version 3 or 4 (version 4 is version 3
plus `enforcement.stale_windows`, the optional `enforcement.settle_blocks`
and the `net-settle` discipline): keys sorted by byte order at
every level, no insignificant whitespace, integers only, lowercase hex,
timestamps RFC 3339 UTC with `Z` and whole seconds. The parser refuses
unknown keys and any input that is not already canonical; surrounding
whitespace in the file is ignored, and the file is at most 32 KiB. The protocol's
`operator_output` is not a version 3 key (design decision F9: close pays the
payee's derived `"<channel_id> close"` key); a party carrying it is refused
as an unknown key, and the message names it.
`bflow-sim contract` writes one. Shown indented for reading (the golden
`testdata/contract/contract-v3.json` is the same document in canonical form;
its keys are lab keys):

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
| `version` | `3` or `4`; a version 3 document that carries a version 4 key is refused |
| `channel_id` | 64 lowercase hex; new per (payer, payee). 64 zeros in a `-contract` file draws a fresh one |
| `arrangement.mode` | `bound` or `sovereign` |
| `arrangement.discipline` | `prepay`, or `net-settle` (version 4, sovereign only: one net transaction per period, no deposit). `bflow-payer` and `bflow-payee` refuse a `net-settle` contract at start: they do not run the sovereign net step. [`bflow-station`](#bflow-station) runs it, as do `bflow-sim` and the tests |
| `arrangement.metered_directions` | non-empty, strictly ascending subset of `egress`, `ingress` |
| `arrangement.billed_directions` | non-empty, strictly ascending subset of the metered directions |
| `arrangement.leaf_schema` | `usage-v1`, `flow5-v1` or `gateway-v1` |
| `arrangement.subjects` | 1 to 64, strictly ascending, each 1 to 128 bytes of printable ASCII without spaces; for `gateway-v1`, publisher identity keys that pass the strict key gate |
| `parties.payer.identity_key`, `parties.payee.identity_key` | 33-byte compressed keys, strict gate, and different |
| `parties.*.role` | a token: 1 to 32 bytes of `[a-z0-9_-]`, starting with a letter |
| `pricing.rate_schedule_ref` | SHA-256 of the pinned schedule's canonical bytes, 64 lowercase hex |
| `pricing.rate_schedule_summary` | optional; an informative object (the ref is normative), at most 8 KiB |
| `pricing.rounding` | `ceil` only |
| `pricing.minimum_settlement_sat` | at most the money supply (2.1e15). Under `net-settle`, a period's net change below it is carried forward and paid once the change carried reaches it, and always in the contract's last period (the last whole period ending at or before `expires_at`) and in the final period of a close |
| `settlement.interval_sec` | the period, 1 to 31,622,400 (366 days) |
| `settlement.interval_jitter_pct` | 0 to 99 |
| `settlement.lookahead_periods` | 0 to 10,000 |
| `settlement.max_unsettled_periods` | 1 to 10,000 |
| `settlement.confirmation_depth` | 1 to 1,000 |
| `settlement.reconciliation_tolerance_bp` | 0 to 10,000. Under `net-settle` it is also how far what the reconciled summaries bill for the peer's use may fall short of the payee's own meter; a shortfall beyond it throttles the payee's gate `settle_blocks` blocks after it is first seen and lapses it with `lapse_action` `settle_blocks` times (1 + `stale_windows`) blocks after |
| `settlement.prepay_cap_sat` | 1 to the money supply |
| `settlement.amount_threshold_sat`, `settlement.units_threshold` | trigger thresholds; `0` disables |
| `enforcement.lapse_action` | `throttle` or `drop` |
| `enforcement.delinquency_action` | `notify`, `suspend` or `close` |
| `enforcement.dispute_window_sec` | 0 to 31,622,400 |
| `enforcement.stale_windows` | version 4 only, required: 1 to 4, the credit windows a gate holds a stale control input before it throttles a funded payer (version 3 holds one). Under `net-settle` it also counts in blocks: a period not proven `settle_blocks` blocks after its end throttles the payee's gate, and one not proven `settle_blocks` times (1 + `stale_windows`) blocks after its end lapses it with `lapse_action`. A period not recorded, for any reason, is late in the same way once the meter is closed through it (fail closed), and so is a shortfall of the billed use against the payee's own meter, from the tip it was first seen at. The payer gives up a net transaction its chain has not mined and does not hold, recording the period unsettled, only once it has seen its own tip rise `settle_blocks` times (1 + `stale_windows`) plus 6 times since the final period's end (or since the period was recorded or left mined, if later), counting at most one block a step; a tip that does not move gives nothing up. Close notices are sent until the end of the final period (or two credit windows after a close that names an earlier period than the contract's last, if later) plus the stale hold and one credit window |
| `enforcement.settle_blocks` | version 4 only: 1 to 144, default 6 when absent. Under `net-settle`, the blocks the payee's own headers move past a period's end before an unproven period throttles the gate (see `stale_windows`). Both halves of a sovereign link must carry the same value; the funded-state feed carries it. A header source that is behind compresses the deadline: the payee reads the period's end at its own lagging tip and counts from there. Under `net-settle` the period must be long against the block time, or periods pile up unpaid to the 256-period cap and the link throttles |
| `segments` | an array, at most 64: `{effective_from, rate_schedule_ref}`, each starting after the previous one and before `expires_at`, on a period boundary |
| `effective_from`, `expires_at` | canonical timestamps; `expires_at` after `effective_from` |

## Rate-schedule file

`bflow-rates-v1` is the lab stand-in for the rating catalog's resolved plan.
It is canonical JSON, at most 32 KiB; surrounding whitespace in the file is
ignored. This is the labeled example schedule every daemon holds when no
`-schedule` is given:

```json
{"prices":{"egress.bytes":{"per":1000,"sat":1}},"rounding":"ceil","schema":"bflow-rates-v1"}
```

| Field | Rule |
| --- | --- |
| `schema` | `bflow-rates-v1` |
| `rounding` | `ceil` |
| `prices` | an object of at most 256 dimensions, each `{"per": n, "sat": m}`: `m` satoshis per `n` units, `n` at least 1 |
| dimension name | `<direction>.<field>` or `<direction>.<field>.<class>`: direction `egress` or `ingress`, field `bytes`, `packets`, `txs` or `batches`. Class `all` is the aggregate and is written without a class. A field may not be priced both in aggregate and per class |

Against a contract, every priced direction must be metered, and a direction
that is metered but not billed must be priced at zero. The rating is the segment's base plus
`ceil((units - segment base units) * sat / per)` summed over the priced
dimensions.

The schedule's ref is SHA-256 of its canonical bytes, so a file written
without a trailing newline hashes to the ref directly:

```sh
printf '%s' '{"prices":{"egress.bytes":{"per":1000,"sat":1}},"rounding":"ceil","schema":"bflow-rates-v1"}' > rates.json
sha256sum rates.json
# 3887a916450773bc36de4460ae822a69bc5076b0bd9d15d875df7da5c7e77b6b  rates.json
```

## Other files

| File | Written by | Form |
| --- | --- | --- |
| payer `-state`, payee `-state-dir/<channel id>.json` | the stations | JSON, rewritten atomically after every step and message; the journal and snapshot a station replays on restart, bounded at 256 MiB. Never delete a payee's file: it holds the best commitment, and it is what `bflow-claim` claims from and `bflow-audit` reads. One process writes a state file at a time: `bflow-payee` holds a lock on `<state-dir>/.bflow.lock`, `bflow-payer` and `bflow-claim` on `<state>.lock` beside their file, and a second process is refused at start |
| `-feed-file` | payee, agent | the funded-state feed document, canonical JSON `v: 1`, rewritten atomically every tick ([seams.md](seams.md#the-funded-state-feed-for-bgateway-routers-and-a-1bsv-listener)) |
| `-escalations` | payee, agent | appended, one canonical JSON line per escalation: channel, payer, subjects, predicate inputs, last summary hashes, lapse and delinquency actions |

## Container image

`ghcr.io/lightwebinc/bflow:<version>` is published by a manual workflow
for a released version (linux/amd64), so not every release has an image;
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
