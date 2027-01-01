# Extension points

bflow runs Pay-Per-Flow end to end, on a local test chain or a real chain.
Some parts of a deployment are the operator's business, and bflow leaves
them open behind interfaces. Other projects plug into bflow through
interfaces it builds and documents. This page lists both.

Rates, deposits, fees, caps, throttle rates and windows in bflow are example
defaults. An operator sets its own.

![Meters feed bflow; bflow serves the funded-state feed and the tee and settles on chain; an operator adds custody, pricing, admission, enforcement and operations](figures/integration.svg)

## What an operator adds

| Area | bflow default | Interface | Operator adds |
| --- | --- | --- | --- |
| Treasury custody | the payee daemon holds its key from a file; `bflow-claim` claims one channel | `keys.Deriver`, `lane.Signer`, `Station.Claim` | a key hierarchy and claim service |
| Consumer wallet | a key file and a BRC-100 wallet that pays each leg ([A real chain](#a-real-chain)) | `keys.Deriver`, `station.Wallet` | an app that keeps keys in the consumer's own wallet |
| Value shaping | a fixed deposit per leg; jitter on triggers only | `station.Policy`, `station.Wallet`, `settle.Trigger` | deposit sizes, change splits and timing drawn from a shaping sampler |
| Rating and invoicing | a local `bflow-rates-v1` schedule pinned by hash | `summary.Schedule`, `rate_schedule_ref`, `station.Settlement` | catalog plans, invoicing, revenue accounting |
| Pricing and terms | example rates; a payee accepts any valid contract with a known schedule | contract fields, `station.Policy`, `enforce.Throttle` | tiers, minimums, accept and counter rules |
| Subject ownership | first come, first held; or an owners file or service (`bflow-payee -subject-owners`) | `station.Policy.SubjectAllowed`, `station.Owners` | a broker that writes the owners document |
| Admission | per-server limits and expiry (`station.Limits`) | `station.Limits`, `Policy.AcceptContract` | certificates, proof of funds, rate limits, reputation |
| Incentives | none | `Policy.HeadroomPeriods`, `DepositSat`, contract segments | discounts, loyalty, promotions (free egress is an empty billed set) |
| Durable enforcement | `enforce.RecordEscalator` writes evidence records | `enforce.Escalator` | notify, suspend, close and revoke |
| Disputes | each station keeps `reconcile.Dispute` records | `Station.Disputes()` | review, credits, escalation to close |
| Operations | one process per role and a JSON state file | `station.Config.StatePath`, the journal and snapshot | HA, compaction, metrics, alerts, DR |
| Scale | one agent per channel; many channels per payee server or `station.Host` | the feed, the tee, descriptors, key windows | operator-wide evaluation, claim batching, sharding |
| BRC-103/104 sessions | mutual authentication on the loopback lane | `lane.Session`, `lane.Auth`, `station.Config.Session`, `station.SessionWalleter` | certificate policy, allow lists, links off the host |
| Broadcast and receipts | an ARC-interface broadcaster, a chain view and a header source ([A real chain](#a-real-chain)) | `station.Chain`, `settle.Broadcaster` | mined-status callbacks, a native ingress lane, the BRC-135 header lane |
| Net-settle | built for sovereign links, on the local test chain or a real chain | `station.Sovereign`, `settle.BuildNetTx`, `settle.CheckNetTx`, `station.Host` | deposits as security, escalation of an unpaid net |

Details by area:

- **Treasury custody.** Keys come from a key file or a `-lab-key` label
  (`keys.LocalDeriver`). A claim service's sign API fits `lane.Signer`. An
  operator adds hot caps, a claim service that signs for edges without keys,
  claims batched across channels, sweeps, governance through its own BRC-100
  wallets, and authentication of edges to the signer.
- **Consumer wallet.** On the test chain the payer uses a `-lab-key` label
  and the faucet. A BRC-100 wallet's `createSignature` over a digest fits
  `Deriver.SignDigest`, so no identity key need sit in a file. Today change,
  settlement change and refunds stay at the payer's derived keys, not in the
  wallet.
- **Rating and invoicing.** `station.Settlement` records leg, seq, txid,
  cumulative, output 0, period and summary hash, ready to post against
  invoice periods.
- **Pricing and terms.** A payer takes a counter-proposal only when its
  pricing, segments and enforcement equal its own proposal, unless its
  operator lists the schedules it agrees to (`AcceptScheduleCounter`,
  `-accept-counter-schedule`). Open choices include pricing of
  `unattributed` volume, `min_deposit`, `max_channels` and fee policy.
- **Subject ownership.** A payee refuses a subject that another payer's open
  channel holds. A `gateway-v1` subject must be the payer's own key. The feed
  merges a subject across payers at its most restrictive. With
  `-subject-owners` the payee reads the operator's record instead: a file
  or an `https` service that lists each payer's subjects. A subject not
  listed for its payer is refused (`subject_not_owned`). The operator's
  broker or portal writes it, and the payee reloads it on SIGHUP or when
  it changes ([configuration.md](configuration.md#subject-owners)). That
  record can also let a network pay on a publisher's behalf.
- **Admission.** An unfunded contract never reaches the feed or the durable
  enforcement path.
- **Operations.** A channel that does not restore is held at its snapshot
  and retried (`Server.Failed`, `Server.Sweep`). The state file is
  rewritten whole each step, so a busy channel costs O(n^2) writes up to its
  256 MiB limit. The payee's tee keeps every record of a channel and needs
  a size policy. Useful alerts: gate states, time in lapse, refusals by
  reason, under-capped channels, failed restores, failing saves.
- **Sessions.** Certificates are carried when asked or presented, never
  required. An operator can add a session wallet from a BRC-100 wallet or
  treasury signer instead of an in-process key.
- **Broadcast.** Any broadcaster with the ARC interface works, such as BSV
  Broadcaster (formerly Arcade). The header source can be the header daemon
  `bheaderd`. The test chain's API, with on-demand mining and its own BUMPs,
  stays the default. An operator can add a payee that notices and replaces a
  settlement the network later drops.
- **Net-settle.** `bflow-station` runs a `station.Host` from a JSON host
  file ([architecture.md](architecture.md#a-station-with-many-channels)).
  It runs on a real chain with the payer's and payee's settings
  ([configuration.md](configuration.md#a-real-chain)).
  A link between parties that extend no credit is prepaid both ways instead
  ([configuration.md](configuration.md#prepaid-both-ways)).
  Not built: replacing a neighbor's channel
  in place, a deposit as security for an unpaid net, and a durable
  escalation path for one.


## What bflow offers integrators

### The funded-state feed (for bgateway routers and a 1BSV listener)

A payee (`bflow-payee`) and a verify-only agent (`bflow-agent`) both serve
the gate as a read-only feed on loopback and write it to a file.

| Endpoint | Returns |
| --- | --- |
| `GET /v1/funded` | the whole feed |
| `GET /v1/funded?payer=<33-byte hex>` | one payer: action, gate state, channels; 400 for a key the strict gate refuses, 404 when unknown |
| `GET /v1/funded?subject=<id>` | one subject's entry |
| `-feed-file <path>` | the same document, written atomically every tick |

The document is canonical JSON, `v: 1`. Values below are examples:

```json
{"channels":{"<channel id>":{"gate":"funded","interval_sec":60,"payer":"<key>","schema":"gateway-v1","since":"...","stale_windows":1,"state":"funded","subjects":["<id>"]}},
 "credit_window_ms":60000,"generated_at":"2026-09-28T00:00:00Z",
 "payers":{"<key>":{"channels":["<channel id>"],"gate":"funded","since":"...","state":"funded"}},
 "publishers":{"<publisher key>":{"since":"...","state":"throttled"}},
 "subjects":{"<consumer or link id>":{"since":"...","state":"funded"}},
 "throttle":{"bytes_per_second":8333,"packets_per_second":10},"v":1}
```

- `gateway-v1` subjects appear under `publishers`. Other schemas appear
  under `subjects`.
- `channels` carries each channel's state, payer, schema, subjects,
  `interval_sec` (the contract period) and `stale_windows`. A net-settle
  half also carries `settle_blocks`. These three members are additive. A
  reader that ignores `stale_windows` holds one window. A v3 contract has
  one.
- A consumer that admits a payer on one channel reads that channel's entry,
  never the payer's aggregate in `payers`. A second open channel would lift
  the aggregate. It also checks the schema is the one it meters (a router:
  `gateway-v1`).
- A closed channel stays listed for a grace (`-closed-grace`,
  `Board.SetClosedGrace`, default one hour; 0 means the default). Then it
  leaves `channels`, its payer's list and `?payer=`. A consumer reads an
  unlisted channel as not funded.
- After a restart nothing is served or written until the process knows its
  channels. `bflow-payee` first restores every state file. `bflow-agent`
  first reads the tee to its end (`Agent.CaughtUp`). Until then
  `GET /v1/funded` answers 503 and the file is not rewritten (`Board.Hold`,
  `Board.Ready`). A consumer keeps its last feed meanwhile.
- The golden file is `internal/enforce/testdata/feed-v1.json`. Decode with
  the same limits and key gate as `enforce.DecodeFeed`.

**bgateway router.** bgateway builds against this golden file, with no Go
import across the repositories (its `docs/bflow-seam.md`).
`bgw-router -funded-feed <url or file>` polls the feed into the `funded`
policy rule, which reads `publishers`.

| Feed state | Router action |
| --- | --- |
| `funded` | passes |
| `throttled` | applies the feed's token bucket per publisher; packets over it are refused with `unfunded_throttle` |
| `dropped` | refuses the batch with `unfunded` |
| not listed | the rule's `unknown` state (`dropped` by default) |

A stale or unreachable feed keeps the last state for one credit window (the
rule's, else `credit_window_ms`), then throttles every publisher. A
document older than the window is not applied, so a dead writer's file goes
stale too. bgateway reads one window today. `stale_windows` is there for a
router to hold more for a registered channel.

**1BSV consumer edge.** `subjects` is keyed by consumer id, the shape a
per-consumer admission input would read. That input belongs to the network
side.

### Usage taps (into bflow)

| Source | Built in | Daemon flag |
| --- | --- | --- |
| bgateway router usage tap | bgateway (`bgw-router -usage-listen <loopback> -usage-period <interval>`) | `-meter bgw-tap:http://<loopback>:<port>` |
| bgateway link meter | bgateway (`bgw-site`, `"meter": {"listen": "<loopback>"}`) | `-meter flow5-tap:http://<loopback>:<port>` |
| 1BSV listener records | bflow (`meter.UsageRecordConfig`) | `-meter usagerecord:<file>` |
| 1BSV usage tee | bflow (`meter.UsageTee`) | `-meter usage-tee:<url>[:<edge>]` |
| synthetic link flows | bflow (`meter.Flow5Synth`) | `-meter flow5:<link>:<seed>` |

- **Router tap.** It serves each closed period's forwarded traffic as
  canonical `gateway-v1` leaves per (publisher, topic, destination class),
  with the policy id. The same data is served as `GET /v1/bflow/usage`
  (read by `meter.BgwTap`) and `GET /v1/usage` (JSON lines).
- **Link meter.** A site gateway counts what each sealed link carried, one
  `flow5-v1` leaf per directed link. The leaf's `link` is the contract
  subject. The record gives the period, and periods are unix aligned. So the
  contract's `effective_from` should fall on a period boundary. The epoch is
  unix nanoseconds, compared only for equality. bflow does not read the
  tap's `/v1/usage` lines, which carry no period bounds.
- **Listener records.** The mapping covers egress per class, the aggregate
  as class `all`, and ingress at rate zero.
- **Usage tee.** `GET /v1/usage/tee` is the site aggregator's read-only tee
  for the payee or agent, or the consumer's own counter,
  [`rxmeter`](../rxmeter/README.md), for the payer. Only records stamped
  with the contract's `channel_id` are billed
  ([configuration.md](configuration.md#meter-specs)).
- **Other meters.** An eBPF/XDP meter would implement the same
  `meter.Adapter`.

**The bgateway test.** `internal/seam` runs bgateway's `bgw-router` and
`bgw-pub` binaries against a payee server, a payer and a verify-only agent
on a `gateway-v1` channel. `BGW_SEAM_BIN` names the binaries and
`BGW_SEAM_HOME` a `bgw-pub` home with a proven sheet. The test skips
without them.

- The router's tap feeds the payee and the agent. The agent's feed gates the
  router, by `publishers` or, for a channel registered in
  `funded.channels`, by that channel's entry.
- A publisher that withholds commitments is throttled (lapse), then dropped
  (delinquent, `suspend`). It is forwarded again once it commits.
- In the test the payer meters by the same tap. In production it counts at
  the publisher's own gateway.
- While a delinquent publisher is dropped, its expected spend decays, and
  the predicate can hold again on leftover credit. The gate does not lift
  on that. It returns to funded only on a commitment above the one it held
  at escalation ([architecture.md](architecture.md#enforcement)).

### The payment lane

TCP on loopback with signed canonical envelopes, a replay window and
bounded frames (`internal/lane`). A payer in another project can use
`station.NewPayer` and `Station.Connect`. Or it can implement the messages
in [protocol.md](protocol.md) with the fixed signature triple of
`core/keys`.

### The tee (for verify-only agents)

`GET /v1/tee?channel=<id>&since=<n>` on the payee's loopback HTTP address
returns, in order:

- both parties' signed envelopes the channel needs: the contract exchange,
  both `METER_SUMMARY` streams, accepted commitments and `LEG_SETTLED`,
- payee-signed leg descriptors and settlement key windows, each with the
  payee's close key.

`station.NewAgent` follows it with public keys only. Any agent can verify
every record from the two identity keys. The tee keeps every record from
the first, with the payee's chain tip at each. `first` and `last` let a
reader detect missing records (`station.Agent` reports `ErrTeeGap`).

The payee serves the tee on loopback only. An agent on another host reads
it through a TLS reverse proxy over HTTPS with mutual TLS or a bearer token
(`station.PayeeTeeClient`,
[configuration.md](configuration.md#the-payees-tee-over-https)).

### A real chain

`internal/realchain` connects the chain interface to a real chain. A daemon
selects it with `-header-source`. The test chain stays the default
([configuration.md](configuration.md#a-real-chain)).

| Part | Flag | What it is |
| --- | --- | --- |
| Header source | `-header-source` | the host's own header daemon by bare loopback URL, or a remote service that serves header fields (chaintracks, a block-headers-service, an Arcade installation) |
| Broadcaster | `-settle` | `arcade:URL` or `arc:URL` |
| Chain view | `-chain-view` | `asset:URL` for a node's asset API, or `woc:main` for a public one |
| Wallet | `-wallet`, `-wallet-budget` | a BRC-100 wallet on the same host, by loopback IP literal |

Rules of this path:

- **Header source.** Every proof's root is checked against it by SPV
  (`settle.VerifyTx`). The host's own header daemon serves nothing that can
  be checked. It is trusted, which is why it must be on loopback. Any other
  source has each header hashed and its work checked, at mainnet's floor
  unless `-regtest` marks a test chain.
- **Headers prove depth.** Any other source must show the header of the
  transaction's block and each block counted on top
  (`realchain.Headers.ProveDepth`). Each must carry its work and name the
  one below. A missing header delays the check. One that does not link, or
  fails its work, refuses the evidence. On `-regtest` the work is each
  header's own target, so depth there is no defense against a miner.
- **Evidence waits for headers.** A proof is checked only once the header
  source reaches its block. A verifier up to two blocks behind
  (`settle.MaxProofAhead`) asks again later. A proof further ahead is
  refused. Funding evidence still waiting at the refund lock time is
  dropped.
- **Broadcaster.** A transaction counts as sent only once the network took
  it. Otherwise the station asks what became of it and resends at each
  step: a settlement until taken, a funding until taken or its refund lock
  time, a refund from its lock time on. One the broadcaster holds as taken
  is still refused if the chain view shows an input spent elsewhere. A
  funding sent even once may be on chain, so its leg keeps the contract
  alive and its refund goes out at the lock time.
- **Chain view.** It supplies parents for Extended Format, the
  counterparty's settlement by txid, and proofs the broadcaster lacks. Every
  transaction must hash to the txid asked for.
- **Nothing is mined on demand.** `-lab-mine` is refused. Stations wait for
  the chain's own blocks.
- **The wallet pays exactly.** It pays each leg's coin (deposit, funding
  fee and 1,000 satoshis) to a fresh key of the payer. The payment must be
  the transaction, output, script and amount asked for.
- **The wallet has a budget.** The payer takes at most `-wallet-budget`
  satoshis over the channel's life. The amount counts when asked. It comes
  back only when the wallet says its user denied the payment or it lacks
  funds. After a denial the payer asks again after 30 seconds, then doubles
  the wait up to 10 minutes.
- **A wallet that is down was asked nothing.** When no connection can be
  made, or the wallet does not name its network, the amount comes back and no
  hold is set. The payer asks again.
- **Uncertain payments hold.** After any other failure the wallet may have
  paid: a broken connection, another error, an unfinished send, a wrong
  answer, or a timeout. The payer then holds, asks for nothing more, and
  logs the key id the coin is at.
- **The hold and count are on file** (`station.WalletRecord`). The hold is
  written before the wallet is asked, so it survives a crash or restart.
  Only an operator lifts it, with `-wallet-clear-hold <key id>` for one
  start. The key id must match the hold on file.
- **The first leg has a window.** It is tried at each step. The wallet is
  asked only over a live connection to the payee, and only within
  `Policy.FirstLegWindow` of acceptance (30 minutes, half of
  `station.DefaultUnfundedTTL`). After that the contract is dead, and a coin
  already paid is named in the log. A later leg's `CHANNEL_FUNDED` is resent
  every 30 seconds (`station.FundedResend`) until the payee settles the leg
  before it.
- **One payment per leg.** The wallet is asked only after the tip is read
  and the leg's numbers pass. The coin is on file before a leg is built from
  it, and is reused after a failure or restart. The leg is on file before
  `CHANNEL_OPEN`. The payee's refund signature is on file before the funding
  goes out. A coin on file that can never build a leg (the policy changed)
  is logged with its transaction, output, key id and amount. It needs the
  operator.
- **Test keys stay off real chains.** `-lab-key` is refused on a real chain
  unless `-regtest` is given.

Coin is not swept back to the wallet. It stays at keys derived from the
party's identity key:

| Coin | Key id |
| --- | --- |
| funding change | `bflow wallet <random> change` (counterparty anyone) |
| settlement change | `<channel_id> change <leg>` |
| refund | `<channel_id> refund <leg>` |
| returned prepaid credit | `<channel_id> credit-refund <leg>` |
| payee income | its settlement and close keys |

Not built on this path:

- **Waiting outside the lock, on the payer and the payee daemons.** There a
  station holds its lock while it calls the wallet, broadcaster, chain view
  or header source. While a user takes up to two minutes to approve a
  payment, that channel answers nothing else. `bflow-station` does not wait
  (`realchain.Paced`, `realchain.Wallet.Life`).
- **Broadcaster auth.** `-settle` carries no bearer token.
- **Sweeping stranded coin.** A coin marked `wallet_coin_stranded`, a coin
  that cannot build a leg, and the coin behind a hold stay at derived keys.
- **Self-clearing holds.** The payer does not ask the wallet whether a held
  payment exists. An operator checks and clears the hold.

Known limits:

- After a restart the payer no longer holds copies of what it sent. Until
  it resends, an unmined transaction whose input was spent elsewhere shows
  as not mined rather than refused.
- If the payee dropped the contract while the payer was down, a resent
  funding comes back by its refund at the lock time.
- The first-leg window assumes the payee's default one-hour TTL. A payee
  with a shorter TTL needs a shorter `Policy.FirstLegWindow`, which has no
  flag.
- A wallet denial is recognized by its error text, because wallet transports
  carry no error code. A denial worded differently counts as a possible
  payment and holds.
- The denial backoff restarts after a restart.
- The wait for a settlement's depth has no expiry of its own.
- Refund lock times and the payee's counter-signing tip are the header
  source's word.

This path has been tested on a private test chain with real proof of work.
It has not run on mainnet or the public testnet.

### Cooperative re-anchor, claim and audit

Built in `internal/channel` and `internal/station`, on both the test chain
and a real chain ([protocol.md](protocol.md#cooperative-re-anchor)).

| Part | Where | What it does |
| --- | --- | --- |
| Cooperative re-anchor | `bflow-payer -reanchor`; `bflow-payee -no-reanchor` refuses it | continues a channel across settlements with no new funding; rolling legs stay the default and fallback |
| Claim | `bflow-claim`, `Station.Claim` | settles the open leg now with the smallest commitment covering the floor, and returns the credit above it |
| Audit | `bflow-audit`, `station.Audit`, `station.AuditLeaf` | keyless: checks settlements by SPV, follows legs, checks amounts against the signed summaries, proves single leaves |

Known limits of re-anchor:

- **A payee that signs twice.** It can broadcast a second copy with another
  txid. If that copy mines, the rest of the deposit moves only with the
  payee's signature. The payee cannot take it, and the payer cannot recover
  it alone. Limits: the payer broadcasts first, carries at most its cap
  (10% of the deposit, `-reanchor-cap`), keeps `REANCHOR_SIGNED` as proof,
  and stops signing on the leg. This is why re-anchor is opt-in
  ([protocol.md](protocol.md#what-a-re-anchor-puts-at-risk)).
- **A payer that broadcasts early** risks its own remainder until the
  refund of output 1 is counter-signed. The payee is paid either way.
- **A chain view that misses the spender** can stall a re-anchor. No coin is
  lost, but the channel stalls and the gate acts as for a payer that stopped
  committing. The same happens if a miner alters the unlocking script,
  because the payee accepts only the exact two-signature form.
- **Two settlements of one leg at once.** If the payee's commitment and the
  payer's re-anchor race and the re-anchor mines, both are still paid. The
  channel ends, the payee's record names a transaction not on chain, and the
  audit reports it. An operator opens a new channel.
- **A rolled leg can delay credit.** If `LEG_SETTLED` arrives after the
  payer's 5-second hold (`Policy.RollHold`, no flag) and the payer signed on
  the old leg meanwhile, it waits for the settlement to mine
  ([protocol.md](protocol.md#legs)). The hold is in memory, so a payer that
  restarts right after funding can sign once more on the old leg. A
  re-anchor that is given up needs new funding, which takes a block.
- **One re-anchor at a time.** The next waits until both sides verify the
  last to `confirmation_depth`. Commitments are not held up.
- **An unmined re-anchor stops the new leg** at the old leg's refund window,
  until it is on chain.
- **Timeouts use local clocks.** Each side gives up 30 seconds after it
  began (`Policy.ReanchorWait`, no flag). The chain decides the outcome: the
  payee gives up only when the chain took its commitment. A fast payee clock
  costs the payer one funded leg and no coin.

Other known limits:

- **One writer per state file.** `bflow-payee` locks its state directory
  (`<dir>/.bflow.lock`). `bflow-payer` and `bflow-claim` lock their state
  file (`<state>.lock`). The locks are advisory and local, so they do not
  protect a directory shared between hosts.
- **The audit** assumes the settlement list is complete at its end. It
  checks each commitment token's amount, not that its key is the payee's,
  because only the two parties can derive those keys. It reads a whole state
  file. There is no smaller evidence bundle yet.
- **The payer's leftover coin is not swept.** The payee's tokens are swept
  by `bflow-sweep`.

**Collecting commitment tokens (test chain only).** `bflow-sweep` spends the
tokens a station's state files record as paid to it into one P2PKH output
of the station's. These are a payee's settlements and close, and the
periods a neighbor paid a net-settle payer half. It checks that each token
is mined, unspent and locked to its key first.

- The spend uses the PushDrop unlock: one signature `<DER || 0x41>`
  (SIGHASH_ALL | FORKID), under `[2, "metered channel"]`, counterparty the
  payer (`settle.AddTokenInput`, `settle.SignTokenInput`).
- Key ids: `"<channel_id> <seq>"` for a commitment or re-anchor,
  `"<channel_id> close"` for the close, `"<channel_id> net <period>"` for a
  net payment (on the net payer's half-channel).
- A payer half keeps at most 4,096 tokens. Each one dropped from the cap is
  logged once (`net_token_dropped`). A state file from before v0.5.0 has no
  `net_tokens`. Sweep such periods, and dropped tokens, by naming them with
  `bflow-sweep -periods`.
- Not built: the sweep on a real chain, handing the output to a BRC-100
  wallet (internalizeAction), and pruning swept tokens from a payer half.

### The local test chain

`bflow-sim chain -listen 127.0.0.1:<port>` serves a local test chain and
its faucet on loopback, for other projects' tests. Flags and logs call it
the lab chain. It has UTXOs, script checks, lock-time finality, blocks,
BUMPs and a header tracker. `POST /v1/faucet` mints coins and
`POST /v1/mine` mines blocks. `station.LabChainHandler` mounts the same in
process ([architecture.md](architecture.md#the-local-test-chain)).

### Escalation records

`enforce.RecordEscalator` appends one canonical JSON line per escalation:
channel, payer, subjects, predicate inputs, last summary hashes, and the
lapse and delinquency actions. A notifier or a suspend path can consume it.

## Other applications

| Application | Fit | Why |
| --- | --- | --- |
| bstore provider egress to a heavy reader | channel | continuous and metered on both sides; would need a leaf schema over read bytes per root |
| bgateway forwarding | channel | the feed and the tap above |
| bstore renewals and challenges, bbox tolls, bchat channel fees | one-shot payments | each is a discrete purchase or must stay atomic per item |

## bcommon

bflow requires bcommon v0.69.0 and uses it instead of duplicating code.
bflow's wire formats are its own.

| bcommon package | bflow uses it for |
| --- | --- |
| `commit` | usage-root trees: RFC 6962 roots and inclusion paths (`internal/leaf`) |
| `pushdrop` | the reader-side derivation under counterparty anyone (`keys.AnyonePublicKey`), and its BRC-43 check in tests |
| `guard` | the strict public-key gate (`keys.ParsePubKey`); on a real chain, a first pass over transactions and BEEF from services and wallets before go-sdk parses them |
| `sigbackend` | native and pure-Go signature backends |
| `headerwork` | the small proof of work the test chain puts in each header (`internal/labchain`) |
| `headers` | a real chain's header source: dialects, proof-of-work checks (`HeaderAt`, used by `realchain.Headers` for depth), and `Reached`, which tells a lagging source from one that denies a block |
| `publish` | the ARC-interface broadcaster: Extended Format submission, verdicts, status |
| `nodeapi` | the chain view: transactions and proofs by txid, and the spend view |
| `producer` | `Proofs`: asks the broadcaster, then the chain view, whether a transaction mined |
| `walletfund`, `jsonwallet` | a BRC-100 wallet payment to a script (`Pay`) and the wallet client, loopback only |

Not used:

| Package | Why |
| --- | --- |
| `verify` | its `Check` is the carrier SPV with no finality rule; funding and settlement are payments, so `settle.VerifyTx` calls go-sdk's `spv.Verify` and adds its own checks (typed-nil tracker, Atomic BEEF subject and size, depth) |
| `cbor` | bflow's wire formats are canonical JSON |
| `goldentest` | bflow's golden files use its own test keys and chain |
| `bwallet`, `walletfund.Import` | bflow hands a wallet payment straight to one leg and keeps no coin pool |
| carrier, minting, funding, lookup and resolution packages | bflow builds 2-of-2 legs and commitments, not committed records |

Evidence on the payment lane is still parsed by go-sdk v1.7.11's bounded
parser under `settle.MaxBEEFBytes`. `keys.ParsePubKey` checks length and
prefix, then calls `guard.ParsePubKey`.

Candidates to move into bcommon later, each in its own change: the
submit-and-prove interface over a broadcaster, chain view and header source
(`realchain.Chain`), a budgeted BRC-100 wallet payment (`realchain.Wallet`),
the test chain, canonical JSON (if a second application needs it), a
compact Merkle proof format, and the atomic file writer. The `MCH` payload,
the schemas and the key-id triples are bflow's protocol and stay here.
