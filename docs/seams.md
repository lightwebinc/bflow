# bflow seams

bflow is a proof of concept: it proves the pay-per-flow mechanism end to
end on its synthetic lab chain over loopback, runs the same channel on a
real chain through the chain seam, and leaves room for
commercial implementation creativity and incentivization. This page lists the two kinds
of seam: the commercial ones bflow names and does not build, and the
integration seams through which other projects use it, which are built.

Every value in the PoC that a commercial implementation would choose (rates,
deposits, fees, caps, throttle rates, windows) is a labeled example.

## Commercial seams (named, not built)

| Seam | PoC stand-in | Interface left | What a commercial implementation adds |
| --- | --- | --- | --- |
| Treasury custody | `keys.LocalDeriver` from a key file or a lab key label; the payee daemon holds the payee key itself; `bflow-claim` claims one channel's open leg with that key from the payee's state file | `keys.Deriver` (derive and sign by key id), `lane.Signer` (sign a lane envelope; a claim service's sign API fits it), `Station.Claim` | a key hierarchy with hot caps, a claim service that signs for edges that hold no key, claims batched across channels, sweeps, governance through the operator's own BRC-100 wallets, authentication of edges to the signer |
| Consumer wallet | `bflow-payer` with a lab key and the lab faucet; on a real chain, a key file and `realchain.Wallet`, which has the consumer's BRC-100 wallet pay each leg's coin to a key of the payer's own derivation, within a budget ([A real chain](#a-real-chain)) | `keys.Deriver`, `station.Wallet` | an SDK, a daemon or a BSV Browser app driving the consumer's own BRC-100 wallet for the keys too (`createSignature` over a digest fits `Deriver.SignDigest`), so that no identity key sits in a file; funding change, settlement change and refunds paid back to the wallet (today they stay at the payer's derived keys) |
| Benford value shaping | fixed example deposit per leg; jitter on trigger thresholds only | `station.Policy` (DepositSat, fees), `station.Wallet`, `settle.Trigger` | deposit sizing, change splits and timing drawn from the treasury's shaping sampler so the operator's on-chain footprint is unremarkable |
| Rating and invoicing | a local `bflow-rates-v1` schedule file pinned by hash | `summary.Schedule`, the contract's `rate_schedule_ref`, `station.Settlement` records (leg, seq, txid, cumulative, output 0, period, summary hash) | the catalog's resolved plan as the pinned snapshot, settlement posting against invoice periods, prepaid deposits as unearned revenue, the return of prepaid headroom at close, drift monitors between rated and committed volume |
| Pricing and terms acceptance | example rates, deposit, fees, `prepay_cap_sat`, throttle rates; a payee accepts any valid contract pinning a schedule it holds unless its policy says otherwise; a payer takes a counter-proposal only when its pricing, segments and enforcement equal its own proposal (never one that changes the channel, the parties or the arrangement) unless its operator lists the schedules it agrees to (`AcceptScheduleCounter`, `bflow-payer -accept-counter-schedule`) | contract fields; `station.Policy` (`AcceptContract`, `AcceptCounter`); `enforce.Throttle` | per-tier rates and credit windows, whether `unattributed` volume is priced, minimums, `min_deposit`, `max_channels`, fee policy, which proposals to accept or counter, and which counters a payer takes |
| Subject ownership | first come, first held: a payee refuses a proposal naming a subject another payer's open channel holds; a gateway-v1 subject must be the payer's own key; across payers the feed merges a subject most restrictive | `station.Policy.SubjectAllowed` | the broker's record of which identity may pay for which consumer id, publisher key or link, including a network paying on a publisher's behalf (bgateway design 1.2, forwarding-service row) |
| Admission control | per-server bounds on stations and unfunded contracts (per server, per payer, per connection) and expiry of contracts never funded (`station.Limits`, labeled values); an unfunded contract never reaches the feed or the durable path | `station.Limits`, `station.Policy.AcceptContract` | identity certificates or a proof of funds before a contract is accepted, rate limits by network origin, reputation |
| Incentivization | none | the headroom and deposit policies (`Policy.HeadroomPeriods`, `DepositSat`), contract segments | discounts for prepayment depth, loyalty or volume segments, promotional free-egress states (an empty billed set), whatever the business designs |
| Durable enforcement | `enforce.RecordEscalator` writes an evidence record and maps `delinquency_action` to an action | `enforce.Escalator` | notify through the operator notifier, suspend through the broker's reversible suspend primitive, close and revoke |
| Dispute workflow | `reconcile.Dispute` records (both signed summaries, both usage roots, Merkle proofs of the most divergent leaves) kept by each station | `Station.Disputes()` | operator review, credit segments, escalation to close |
| Operations | one process per role, a JSON state file rewritten atomically (an accepted commitment is answered only once written; a failing save holds the gate), the journal replayed on restart against the chain answers recorded with it; a channel that does not restore is kept on disk, held on its snapshot and retried (`Server.Failed`, `Server.Sweep`) | `station.Config.StatePath`; the station's journal and snapshot | HA and replicated channel state, journal compaction (the file is rewritten whole per step, so a busy channel costs O(n^2) writes toward its 256 MiB bound), metrics and alerts (gate states, time in lapse, refusals by reason, under-capped channels, failed restores, failing saves), DR drills, and resyncing a verify-only agent from a checkpoint after the tee ring passed it (`ErrTeeWrapped`) |
| Scale | one agent per channel; a payee server or a `station.Host` holds many channels in one process, each with its own lock, state file and gate | the funded-state feed, the tee, leg descriptors and key windows | operator-wide funded evaluation across edges, claim batching, channels sharded by id |
| BRC-103/104 sessions | BRC-103 mutual authentication on the loopback lane by default (go-sdk `auth.Peer` over the lane's frames): the payer dials the contract's payee key and refuses any other, every identity key passes the strict gate, an envelope must come from the session's peer, and BRC-103 message nonces replace the envelope nonce window; the signed envelopes, `lane_seq` and freshness stay. Certificates are carried (answered when asked, kept when presented), never required. The plain lane stays as `-session plain` | `lane.Session`, `lane.Auth` (`Allow`, `Certificates`), `station.Config.Session`, `station.SessionWalleter` | which certificate types inter-domain peers require (DESIGN open question 4), a dialer allow list on the payee, a session wallet from a BRC-100 wallet or treasury signer instead of an in-process key, and links off the host |
| Broadcast and receipts | built for a broadcaster with the ARC interface (BSV Broadcaster, formerly Arcade), a chain view and a header source such as the header daemon `bheaderd` (`realchain.Chain`, [A real chain](#a-real-chain)); the lab chain's loopback API, with mining on demand and BUMPs it mints, stays the default | `station.Chain` (`Submit`, `AtomicBEEF`, header source), `settle.Broadcaster` | mined-status callbacks in place of asking every step, the operator's fabric-native transaction ingress lane, the BRC-135 header lane as the SPV header source, and a payee that notices and replaces a settlement the network later drops |
| Net-settle discipline | built for sovereign links (contract v4 `discipline: net-settle`): one net transaction per period from the net payer's wallet to a fresh key of the net payee, checked against the net payee's own net summary, a change below `minimum_settlement_sat` carried forward, the payer sending each with its Merkle proof once mined until the payee acknowledges it (with backoff, after the final period too; a NET_REFUSED draws one resend per half credit window at most), the payee counting a period paid only on a proof that checks against its own headers and answering `NET_REFUSED` for a wrong one, replacements on the same coin so at most one mines (only when the payer's chain refuses the current version, at most two), deadlines in blocks of the payee's own headers (`settle_blocks`: throttle, then lapse; fail closed, an unrecorded period counts as unpaid whatever the cause), the payee's own meter against what the reconciled summaries bill (prepay's funded predicate, with the reconciliation tolerance, a shortfall held to the unpaid-period distance), a reorg putting a period back to awaiting its proof with NET_REFUSED repeated until it is proven again, the payer giving up an unmined period by its own block count only (never one its chain holds), and a close notice the peer adopts so both stations close through the same final period, paid; the half-channels hold no deposit | `station.Sovereign.Step`, `station.Sovereign.Close`, `settle.BuildNetTx`, `settle.CheckNetTx`, `settle.NetPeriod`; `station.Host` runs the step per neighbor each period (`Host.Run`) | changing a neighbor's channel without waiting for the old one's ledger to be final (rotation in place is not built; the option kept is a paid half bound to its payer channel by a contract field, not paired by the recorded pairing; today a station closes, waits until final, then starts the new channel), `bflow-station` runs a `Host` from a JSON host file on the lab chain, feeds each neighbor's channels from its meter, serves the funded-state feed and, with `escalations` set, records a delinquent channel's escalation; `bflow-station close` closes a neighbor's link through the running daemon (`Host.CloseNeighbor`); it does not run on a real chain yet (`bflow-payer` and `bflow-payee` still refuse a net-settle contract), a deposit both ways under net-settle (DESIGN suggests deposits as security), and a durable escalation path that does more than the gate's lapse for an unpaid net |

## Integration seams (built)

### The funded-state feed (for bgateway routers and a 1BSV listener)

A payee (`bflow-payee`) and a verify-only agent (`bflow-agent`) both serve
the gate as a read-only feed on loopback and write it atomically to a file:

```text
GET /v1/funded                   the whole feed
GET /v1/funded?payer=<33-byte hex>   one payer: action, gate state, channels (400 for a key the strict gate refuses, 404 when unknown)
GET /v1/funded?subject=<id>      one subject's entry
-feed-file <path>                the same document, written atomically every tick
```

The document is canonical JSON, `v: 1`:

```json
{"channels":{"<channel id>":{"gate":"funded","payer":"<key>","schema":"gateway-v1","since":"...","stale_windows":1,"state":"funded","subjects":["<id>"]}},
 "credit_window_ms":60000,"generated_at":"2026-09-28T00:00:00Z",
 "payers":{"<key>":{"channels":["<channel id>"],"gate":"funded","since":"...","state":"funded"}},
 "publishers":{"<publisher key>":{"since":"...","state":"throttled"}},
 "subjects":{"<consumer or link id>":{"since":"...","state":"funded"}},
 "throttle":{"bytes_per_second":8333,"packets_per_second":10},"v":1}
```

(values above are labeled examples). `channels` carries each channel's
own state, payer, leaf schema, subjects and `stale_windows` (the contract's
term, 1 for a version 3 contract; an additive member a reader may ignore,
and then holds one window): a consumer that admits a payer
on one named channel (a door taking the channel id as its proof) reads it,
never the payer's aggregate in `payers`, which an open second channel lifts,
and checks the schema is the one it meters (a router: `gateway-v1`). A closed
channel stays listed for a grace (`-closed-grace` on `bflow-payee` and
`bflow-agent`, `Board.SetClosedGrace`; default one hour, a labeled example;
0 takes the default), then is left out of `channels`, of its payer's list
and of `?payer=`, so a long-lived payer's list stays bounded; a consumer
reads a channel the feed does not list as not funded.

After a restart no feed is served or written until the process knows its
channels: `bflow-payee` restores every state file first (a channel that
does not restore is held on its snapshot), and `bflow-agent` reads the
payee's tee to its end first (`Agent.CaughtUp`). Until then
`GET /v1/funded` answers 503 and `-feed-file` is not rewritten
(`Board.Hold`, `Board.Ready`), so a consumer holds its last feed rather
than reading every channel as unfunded. The golden is
`internal/enforce/testdata/feed-v1.json`; a consumer decodes it with the
same bounds and key gate as `enforce.DecodeFeed`.

- **bgateway router.** Built, in bgateway (its
  [docs/bflow-seam.md](https://github.com/lightwebinc/bgateway/blob/main/docs/bflow-seam.md)), against this golden with no Go import
  across the two repositories. `bgw-router -funded-feed <url or file>`
  polls the feed into the policy's `funded` rule, which reads `publishers`.
  `funded` passes. `throttled` applies the feed's token bucket per
  publisher, and each packet over it is refused with reason
  `unfunded_throttle`. `dropped` refuses the batch with reason `unfunded`.
  A publisher the feed does not list takes the rule's `unknown` state
  (`dropped` by default). A stale or unreachable feed keeps the last
  applied state for the credit window (the rule's, else the feed's
  `credit_window_ms`), then throttles every publisher. bgateway reads one
  window today; a channel entry's `stale_windows` is there for its router
  to hold that many windows for a registered channel. A document generated
  longer ago than the window is not applied, so a file whose writer died
  goes stale too.
- **1BSV consumer edge.** `subjects` is keyed by consumer id, the shape a
  per-consumer fan-out admission input would read. That input belongs to
  the network side; it is an open question, not bflow work.

### Usage taps (into bflow)

- **bgateway usage tap.** Built in bgateway: `bgw-router -usage-listen
  <loopback> -usage-period <contract interval>` serves the forwarded
  traffic of each closed period, as canonical gateway-v1 leaves per
  (publisher, topic, destination class) with the policy id. The same ring
  is served twice: `GET /v1/bflow/usage`, the tap document `meter.BgwTap`
  reads, and `GET /v1/usage`, the same leaves as JSON lines. Daemons
  select it with `-meter bgw-tap:http://<loopback>:<port>`.
- **The bgateway proof.** `internal/seam` runs bgateway's `bgw-router` and
  `bgw-pub` binaries (their directory named by `BGW_SEAM_BIN`, and a
  `bgw-pub` home with a proven sheet by `BGW_SEAM_HOME`; skipped without
  them) against a payee server, a payer station and a verify-only agent on
  a bound gateway-v1 channel whose payer is the publisher key, the home's
  identity key. The router's tap feeds the payee and the agent, and the
  agent's feed gates the router: by its `publishers` member, or, with the
  channel registered in the router's `funded.channels`, by the router's
  door on the channel's own entry in `channels`. A publisher that withholds
  commitments is throttled (slowed) at the router (lapse), then dropped
  (stopped: delinquent, `suspend`), and it is forwarded again once it
  commits. PoC simplification: the payer meters by the same
  tap. In production it counts at the publisher's own gateway (bgateway
  design 1.2).
  While a delinquent publisher is dropped, the payee's expected spend
  decays with no traffic (three periods), and the lookahead decays with
  it, so the predicate `best >= owed + lookahead` can hold again on the
  prepaid credit left. The gate does not lift on that: a commitment-backed
  delinquent gate returns to funded only on a commitment above the one it
  held at the escalation ([architecture.md](architecture.md)).
- **1BSV listener records.** `meter.UsageRecordConfig` maps the listener's
  metering record shape (egress per class, the aggregate as class `all`,
  ingress at rate zero). Daemons read recorded files with
  `-meter usagerecord:<file>`. A live read needs a read-only aggregator tee
  (a network question).
- **bgateway link meter.** Built in bgateway: a site gateway
  (`bgw-site`, `"meter": {"listen": "<loopback>"}`) counts what each
  sealed link carried, one flow5-v1 leaf per directed link, whose `link`
  is the subject a contract names. It serves the same tap document as the
  router, and `meter.BgwTap` reads it for a flow5-v1 contract
  (`-meter flow5-tap:http://<loopback>:<port>`). The record gives the
  period (a flow5-v1 leaf has none); periods are unix aligned, so the
  contract's `effective_from` should fall on a period boundary. The epoch is
  unix nanoseconds, compared only for equality. The tap's `/v1/usage` lines
  carry no period bounds, so bflow does not read them.
- **Sovereign links.** `meter.Flow5Synth` (synthetic flow5-v1) with
  `-meter flow5:<link>:<seed>`; an eBPF/XDP meter would implement the same
  `meter.Adapter`.

### The payment lane

TCP on loopback, signed canonical envelopes, replay window, bounded frames
(`internal/lane`). A payer in another project speaks it by using
`station.NewPayer` and `Station.Connect`, or by implementing the message set
in `docs/protocol.md` with the frozen signature triple of `core/keys`.

### The tee (for verify-only agents)

`GET /v1/tee?channel=<id>&since=<n>` on the payee's loopback HTTP address
returns the payer's and payee's signed envelopes the channel needs (contract
exchange, both `METER_SUMMARY` streams, accepted commitments, `LEG_SETTLED`)
and the payee-signed leg descriptors and settlement key windows (each
carrying the payee's close key too), in order.
`station.NewAgent` follows it with public keys only; any other agent can
verify every record from the two identity keys. The ring holds 4,096 records
per channel; a reader that missed records it dropped also gets a `pinned`
header (the contract exchange and the funded legs' descriptors), enough to
hold the channel's gate but not to reconcile, and `station.Agent` then
reports `ErrTeeWrapped` until it is resynced (an operations seam).

### A real chain

`internal/realchain` fits the chain seam to a real chain. A daemon selects
it with `-header-source`; the lab chain stays the default
([configuration.md](configuration.md#a-real-chain)).

| Part | Flag | What it is | Who checks what |
| --- | --- | --- | --- |
| Header source | `-header-source` | this host's own header daemon by its bare loopback URL, or a service on any host that serves header fields (chaintracks, a block-headers-service, an arcade installation) | every proof's root is held to it by SPV (`settle.VerifyTx`). The host's own header daemon is trusted: it serves nothing that can be checked, which is why it must be on loopback. A source that serves header fields has each header hashed and its work checked, at mainnet's floor unless `-regtest` says the chain is a test chain, and has to show the linked headers of every block counted toward `confirmation_depth` |
| Broadcaster | `-settle` | `arcade:URL` or `arc:URL` | a transaction counts as sent only once the network took it; a refusal, or no verdict yet, is an error and the station gives the transaction to the broadcaster again at each step, asking it first what became of it: a settlement until it is taken, a leg's funding until it is taken or the leg's refund lock time is reached, a refund from its lock time on. A funding that was given to the broadcaster even once may be on chain whatever the answer was, so that leg keeps its contract alive and its refund is sent at the lock time. One the broadcaster holds as taken is still refused when the chain view shows an input of it spent by another transaction |
| Chain view | `-chain-view` | `asset:URL` for a node's asset API, `woc:main` for a public one | supplies the parents a transaction needs to go out in Extended Format, the counterparty's settlement by txid, and proofs the broadcaster does not hold; every transaction it answers must hash to the txid asked for, and every proof is checked against the header source |
| Wallet | `-wallet`, `-wallet-budget` | a BRC-100 wallet on the same host (a loopback IP literal; any other is refused) | pays each leg's coin (deposit, funding fee and 1,000 satoshis) to a fresh key of the payer; the payment must be the transaction, output, script and amount asked for |

Rules of this path:

- **Evidence waits for the headers.** A proof is handed to the SPV check
  only once the header source has reached its block. A verifier whose own
  header source is a block or two behind the block
  (`settle.MaxProofAhead`, 2) treats the evidence as not deep enough yet and
  asks again; it does not refuse the leg or the settlement. Evidence naming a
  block further above the verifier's tip is refused for good, and funding
  evidence still waiting at its leg's refund lock time is dropped.
- **A tip is a word, headers are the proof.** The host's own header daemon
  (a bare loopback URL) is trusted for roots and for the tip. Any other
  header source must show, for a transaction to count as
  `confirmation_depth` deep, the header of its block and of each block
  counted on top, each with its work and each naming the one below as its
  parent (`realchain.Headers.ProveDepth`, asked by `settle.VerifyTx`). A
  header it cannot show yet delays the check; one that does not link, or
  fails its work, refuses the evidence. On a `-regtest` chain the work asked
  is each header's own target, so depth there is no defense against someone
  who mines.
- **Nothing is mined on demand.** `-lab-mine` is refused; the stations wait
  for the chain's own blocks.
- **The wallet is bounded.** The payer takes at most `-wallet-budget`
  satoshis from the wallet over the channel's life, counted when the wallet
  is asked and given back only when the wallet's answer says its user denied
  the payment or it lacks the funds. A denying user is asked again after 30
  seconds, then at twice the wait each time, up to 10 minutes. After any
  other failure the wallet may have paid (a broken connection, another
  error, a payment it could not finish sending, an answer that was not the
  payment asked for, or the wait for it ending): the payer holds, asks the
  wallet for nothing more, and logs the key id the coin is at.
- **The hold and the count are on file.** Both live in the station's state
  file (`station.WalletRecord`). The hold is written before the wallet is
  asked, so a payer that dies while the wallet answers comes back held, and
  a restart keeps hold and count. Only an operator lifts a hold, with
  `-wallet-clear-hold <key id>` for one start, after looking into the
  payment. The key id must be the one of the hold on file.
- **The first leg has a window.** It is tried at each step until it opens,
  with the wallet asked only over a live connection to the payee and only
  within `Policy.FirstLegWindow` of the acceptance (30 minutes: half of
  `station.DefaultUnfundedTTL`, after which a payee drops a contract with
  no funded leg). Past it the contract is dead and a coin already paid for
  it is named in the log. A later leg's `CHANNEL_FUNDED` is sent again every
  `station.FundedResend` (30 seconds) until the payee settles the leg
  before it.
- **One payment per leg.** The wallet is asked only after the chain tip is
  read and the leg's numbers pass their checks. The coin it hands over is
  written to the state file before a leg is built from it and is used again
  after a failed attempt or a restart. The leg itself is on file before
  `CHANNEL_OPEN` is sent, and the payee's counter-signature on the leg's
  refund, with the fact that the funding is about to be sent, is on file
  before the funding is given to the broadcaster. A coin on file that can never build a leg (the
  policy changed under it) is logged at every start, and when building from it
  fails, with its transaction, output, key id and amount, and needs the
  operator: nothing in bflow spends it.
- **Lab keys stay in the lab.** `-lab-key` is refused on a real chain unless
  `-regtest` is given.

What it does not do: it does not sweep coin back to the wallet. Funding
change goes to the key id `bflow wallet <random> change`, settlement change
to `<channel_id> change <leg>`, a refund to `<channel_id> refund <leg>`,
returned prepaid credit to `<channel_id> credit-refund <leg>`, and
the payee's income to its settlement and close keys, all derived from the
party's identity key (counterparty anyone for the wallet keys). The coin is
spendable with that identity key and nothing in bflow spends it yet.

Also not built on this path:

- **Waiting outside the station's lock.** A station holds its lock while it
  asks the wallet, the broadcaster, the chain view or the header source.
  While a wallet's user takes up to two minutes to approve a payment, that
  channel's station answers nothing else.
- **A broadcaster that asks for a key.** `-settle` carries no bearer token,
  so a broadcaster that requires one cannot be used.
- **Sweeping a stranded coin.** A coin named `wallet_coin_stranded` (a
  contract that died or a channel that closed with the coin on file), a coin
  on file that cannot build a leg, and the coin behind a hold stay at the
  payer's derived keys. bflow names them and does not move them.
- **A hold that clears itself.** The payer does not ask the wallet whether a
  held payment exists; an operator does, and clears the hold.

Known limits of this path:

- After a restart the payer no longer holds copies of the transactions it
  sent, so until one is sent again an unmined transaction is not held to the
  chain view's word on its inputs, and one whose input another transaction
  spent shows as not mined, not as refused.
- A payer that restarts with a leg's funding attempted and not known to be
  taken sends it again at each step. If the payee has dropped the contract
  in the meantime, the deposit comes back by the refund at its lock time,
  not sooner.
- The first leg's window covers asking the wallet and a leg whose funding
  was never given to the broadcaster.
- The window is counted from the payer's own record of the acceptance and
  assumes the payee's default of one hour. A payee run with a shorter
  unfunded TTL needs a shorter `Policy.FirstLegWindow`, which has no flag.
- A wallet denial is told by the text of its error, because the wallet's
  transports carry no error code. A wallet that words a denial another way
  is treated as one that may have paid, and holds.
- The wait after denials starts over at a restart.
- The payer's wait for a settlement's depth has no expiry of its own; the
  two-block margin above the tip applies to it.
- The tip a refund lock time is counted from, and the tip a payee
  counter-signs against, are the header source's word.

It has been run on a private test chain with real proof of work, not on
mainnet or the public testnet.

### Cooperative re-anchor, claim and audit

Built in `internal/channel` and `internal/station`, on the lab chain and on
a real chain ([protocol.md](protocol.md#cooperative-re-anchor)).

| Part | Where | What it does |
| --- | --- | --- |
| Cooperative re-anchor | `bflow-payer -reanchor`; `bflow-payee -no-reanchor` refuses it | continues a channel across settlements with no new funding transaction: the settlement's output 1 is the next leg. The rolling leg stays the default and the fallback |
| Claim | `bflow-claim`, `Station.Claim` | settles the open leg now with the best commitment the payee holds, from the payee's state file |
| Audit | `bflow-audit`, `station.Audit`, `station.AuditLeaf` | with no key: every settlement by SPV, each leg followed to what it spends, amounts against the periods rebuilt from the signed summaries; single-leaf proofs against a mined usage root |

Known limits:

- **A re-anchor the payee signs twice: a hostage position, not closed.** A
  payee that holds the payer's signature can sign its half of the
  settlement again and broadcast a copy with another txid. If that copy is
  mined, the payer's refund of the next leg names an output that does not
  exist, and the rest of the deposit moves only with the payee's signature.
  The payee cannot take it; the payer cannot get it back alone. What limits
  it: the payer broadcasts its own copy before it releases its signature,
  so the second copy is a double spend unless a miner or a reorganization
  prefers it; the payer carries at most its cap into a re-anchor (10% of the
  deposit by default, `-reanchor-cap`); the payer keeps the payee's signed
  `REANCHOR_SIGNED` in its journal as proof of the second signature; and it
  stops signing on the leg. A cooperative re-anchor stays opt-in for this
  reason.
- **A payer that broadcasts early risks its own remainder.** The payer can
  broadcast the settlement from the moment it has the payee's signature.
  Before the refund of output 1 is counter-signed it holds no way to take
  that output back alone. The payee is paid the same either way. It takes
  the transaction as the leg's settlement once the leg's two signatures
  verify on it, sends it to the chain itself and follows it to depth.
- **A chain view that shows no spender can stall a re-anchor.** The payee
  learns of a re-anchor the payer broadcast without a word only from its
  chain view. If the view does not show the spender (or names one whose
  signatures do not verify, which the payee ignores) while the chain
  refuses the payee's commitment as a double spend, the payee keeps both
  the re-anchor and the commitment and tries again at each step. Nothing
  moves until the view shows the spender or the payer's release arrives. No
  coin is lost: the re-anchor pays the payee the same, and the payer holds
  its refunds. The channel is stalled, and the gate acts as it does for any
  payer whose commitments stop. The same holds for a re-anchor mined
  with an unlocking script a miner changed (another dummy item, say): the
  payee does not recognize it, since it takes a spender only in the exact
  two-signature form, and the leg stalls with no coin lost.
- **Two settlements of one leg on the network at once.** When the payee's
  wait runs out it offers the chain its commitment, and gives the re-anchor
  up as soon as a broadcaster takes it. If the payer's re-anchor reached
  other miners at the same moment, either can be mined. If the re-anchor
  wins, the payee has recorded a commitment that never confirms and has
  dropped the leg the re-anchor made; the payer waits for a settlement
  notice it can verify and does not get one. Both are paid what they are
  owed: the payee by output 0 of the re-anchor, the payer by its refund of
  output 1 at that leg's lock time. The channel does not continue, the
  payee's record names a transaction that is not on chain, and the audit
  reports it. An operator opens a new channel.
- **A rolled leg can still cost the sender its credit, in two cases.** The
  payer moves to the next leg on the payee's `LEG_SETTLED` only when that
  names the last commitment it signed on the old leg
  ([protocol.md](protocol.md#legs-a-reading)). If the payee's message comes
  later than the payer's hold (5 seconds, `Policy.RollHold`, no flag) and
  the payer has signed on the old leg meanwhile, the payer waits for the
  settlement to be mined, and the sender is without new credit until then.
  And a re-anchor that is given up leaves no funded next leg: the payer
  funds one with new coin, which takes a block.
  The hold is counted from a time kept in memory: a payer that restarts
  just after its next leg was funded holds nothing, and can sign once more
  on the old leg.
- **One re-anchor at a time.** The next re-anchor waits until both sides
  have verified the one before to `confirmation_depth`. A settle request
  that comes sooner is answered then. Commitments are not held up by it.
- **An unmined re-anchor stops the new leg at the old refund window.** The
  payee sends a completed settlement again until it is on chain to depth.
  If it is not there when the old leg's refund window opens, the payee
  counts nothing more on the new leg until it is. The gate then acts as it
  does for any payer whose commitments stop.
- **Timeouts are local clocks.** Each side gives an unfinished re-anchor up
  30 seconds after it began on that side (`Policy.ReanchorWait`, no flag):
  the payer counts from its proposal, the payee from its signature. Later
  steps do not restart the count. A payee whose clock runs fast falls back
  early, which costs the payer one funded leg and no coin. The clock only
  starts the fallback; the chain decides it: the payee gives the re-anchor
  up only when the chain has taken its commitment, and takes the re-anchor
  if the chain has that one.
- **One writer per state file, by lock.** `bflow-payee` locks its state
  directory, `bflow-payer` and `bflow-claim` lock their state file (flock,
  on `<dir>/.bflow.lock` and `<state>.lock`). A claim is refused while the
  payee daemon runs. The locks are advisory and local: a state directory
  shared between hosts is not protected by them.
- **The audit trusts the list of settlements to be complete at its end.** It
  does not ask the chain whether the last leg on file was spent.
- **The audit does not check who owns output 0.** It checks how much each
  settlement's commitment token holds, not that the token's key is the
  payee's: those keys can be derived only by the two parties.
- **The audit reads a whole state file.** There is no smaller evidence
  bundle to hand to a third party.
- **The payer's leftover coin is not swept.** A claimed or closed channel
  leaves the payer's change at its derived keys (the payee's tokens are
  `bflow-sweep`'s).
- **Collecting a commitment token: lab chain only.** `bflow-sweep` spends
  the tokens a station's state files record as paid to it (a payee's
  settlements and close, a net-settle payer half's periods the neighbor
  paid) into one P2PKH output of the station's, checking each is mined,
  unspent and locked to its key first. It spends output 0 of the
  settlement with the PushDrop unlock, one signature `<DER || 0x41>`
  (SIGHASH_ALL | FORKID) and no key, under protocol `[2, "metered channel"]`
  with the payer as counterparty and the key id of the settlement:
  `"<channel_id> <seq>"` for a commitment or a re-anchor,
  `"<channel_id> close"` for the close, `"<channel_id> net <period>"` for a
  net payment (the channel is the net payer's half-channel), through
  `settle.AddTokenInput` and `settle.SignTokenInput` (`internal/sweep`).
  That spend retires the token. Not built: the sweep on a real chain
  (broadcaster and SPV, as `bflow-claim` takes them), handing the output to
  a BRC-100 wallet (internalizeAction) rather than a derived key, and
  pruning a payer half's kept tokens once swept (the station cannot see
  the spend; the sweeper skips spent ones, and the list is capped at 4096).
  Each token dropped from the cap is logged once (`net_token_dropped`,
  naming its period and transaction). A state file written before v0.5.0
  kept no `net_tokens`: a period the neighbor paid that had already left
  `NetDone` (the last 64 final periods) is not in the file, and is swept
  only by naming it with `bflow-sweep -periods`, as is a token dropped from
  the cap.

### The lab chain

`bflow-sim chain -listen 127.0.0.1:<port>` serves a synthetic chain (UTXO
set, script checks, lock-time finality, blocks, BUMPs, a header tracker) and
a faucet (`POST /v1/faucet`) on loopback, for other projects' tests. The
faucet mints lab faucet transactions and `POST /v1/mine` mines lab
coinbases (faucet and coinbase: only on the synthetic lab chain, for
development and tests).
`station.LabChainHandler` mounts the same in process.

### Escalation records

`enforce.RecordEscalator` appends one canonical JSON line per escalation
(channel, payer, subjects, predicate inputs, last summary hashes, lapse and
delinquency actions): the input a notifier or the broker's suspend path would
consume.

## Seams to other applications (named only)

| Application | Shape | Why |
| --- | --- | --- |
| bstore provider egress to a heavy reader | channel-shaped | continuous, metered on both sides; a future leaf schema over read bytes per root |
| bgateway forwarding | channel-shaped | the feed and the tap above |
| bstore renewals and challenges, bbox tolls, bchat channel fees | one-shot payments | each is a discrete purchase or must stay atomic per item; a channel does not fit |

## bcommon

bflow requires bcommon v0.68.0 and uses it where it would otherwise
duplicate it; bflow's wire formats are its own:

| bcommon package | bflow uses it for |
| --- | --- |
| `commit` | the usage-root trees: RFC 6962 roots and inclusion paths (`internal/leaf`) |
| `pushdrop` | the reader-side derivation under counterparty anyone (`keys.AnyonePublicKey`, the lane and descriptor verifying key) and its BRC-43 check in tests |
| `guard` | the strict public-key gate (`keys.ParsePubKey`); on a real chain, the walk of a transaction a service answered and of the BEEF a wallet answered, before go-sdk parses them |
| `sigbackend` | the native and pure-Go signature backends |
| `headers` | a real chain's header source: the dialects, the proof-of-work check of every header a source serves (`HeaderAt`, which `realchain.Headers` reads the linked headers of a depth with), and `Reached`, which tells a source that is behind a block from one that denies it (`realchain`) |
| `publish` | the broadcaster with the ARC interface: Extended Format submission, the network's verdict, the status of a transaction it was sent |
| `nodeapi` | the chain view: transactions and proofs by txid, each proof checked against the headers, and the spend view a broadcaster's verdict is held to |
| `producer` | `Proofs`: who is asked whether a transaction mined, the broadcaster first and then the chain view |
| `walletfund`, `jsonwallet` | the payment a BRC-100 wallet makes to a script (`Pay`) and the wallet client, loopback only |

Not used, because bflow has no such input or its formats differ: `verify`
(its `Check` is the carrier SPV, with no finality rule; funding and
settlement are payments, so `settle.VerifyTx` calls go-sdk's `spv.Verify`
and keeps its own typed-nil tracker refusal, Atomic BEEF subject and size
checks, and the depth check), `cbor` (bflow's wire formats
are canonical JSON), `goldentest` (bflow's goldens use its
own lab keys and chain), `bwallet` and `walletfund.Import` (a pool of coin
an application keeps: bflow hands a wallet's payment straight to one leg and
keeps no pool), and the carrier, minting, funding, lookup and resolution
packages (bflow builds 2-of-2 legs and commitments, not committed records).
Evidence that crosses the payment lane is still parsed by go-sdk v1.7.11's
bounded parser under `settle.MaxBEEFBytes`.

The strict public-key gate is bcommon's: `keys.ParsePubKey` checks length
and prefix, then calls `guard.ParsePubKey`. Still candidates for bcommon,
each in its own change set, never copied: the fit of a broadcaster, a chain
view and a header source to one submit-and-prove interface
(`realchain.Chain`), a BRC-100 wallet payment bounded by a budget
(`realchain.Wallet`), the synthetic lab chain, canonical JSON (if a second
application needs it), a compact Merkle proof serialization, and the atomic
file writer. The `MCH` payload, the schemas and the key-id triples are
bflow's protocol and stay here.
