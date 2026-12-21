# bflow seams

bflow is a proof of concept: it proves the pay-per-flow mechanism end to
end on its synthetic lab chain over loopback, and leaves room for
commercial implementation creativity and incentivization. This page lists the two kinds
of seam: the commercial ones bflow names and does not build, and the
integration seams through which other projects use it, which are built.

Every value in the PoC that a commercial implementation would choose (rates,
deposits, fees, caps, throttle rates, windows) is a labeled example.

## Commercial seams (named, not built)

| Seam | PoC stand-in | Interface left | What a commercial implementation adds |
| --- | --- | --- | --- |
| Treasury custody | `keys.LocalDeriver` from a key file or a lab key label; the payee daemon holds the payee key itself | `keys.Deriver` (derive and sign by key id), `lane.Signer` (sign a lane envelope; a claim service's sign API fits it) | a key hierarchy with hot caps, claims batched across channels, sweeps, governance through the operator's own BRC-100 wallets, authentication of edges to the signer |
| Consumer wallet | `bflow-payer` with a lab key and the lab faucet | `keys.Deriver`, `station.Wallet` | an SDK, a daemon or a BSV Browser app driving the consumer's own BRC-100 wallet (`createSignature` over a digest fits `Deriver.SignDigest`) |
| Benford value shaping | fixed example deposit per leg; jitter on trigger thresholds only | `station.Policy` (DepositSat, fees), `station.Wallet`, `settle.Trigger` | deposit sizing, change splits and timing drawn from the treasury's shaping sampler so the operator's on-chain footprint is unremarkable |
| Rating and invoicing | a local `bflow-rates-v1` schedule file pinned by hash | `summary.Schedule`, the contract's `rate_schedule_ref`, `station.Settlement` records (leg, seq, txid, cumulative, output 0, period, summary hash) | the catalog's resolved plan as the pinned snapshot, settlement posting against invoice periods, prepaid deposits as unearned revenue, the return of prepaid headroom at close, drift monitors between rated and committed volume |
| Pricing and terms acceptance | example rates, deposit, fees, `prepay_cap_sat`, throttle rates; a payee accepts any valid contract pinning a schedule it holds unless its policy says otherwise; a payer takes a counter-proposal only when its pricing, segments and enforcement equal its own proposal (never one that changes the channel, the parties or the arrangement) unless its operator lists the schedules it agrees to (`AcceptScheduleCounter`, `bflow-payer -accept-counter-schedule`) | contract fields; `station.Policy` (`AcceptContract`, `AcceptCounter`); `enforce.Throttle` | per-tier rates and credit windows, whether `unattributed` volume is priced, minimums, `min_deposit`, `max_channels`, fee policy, which proposals to accept or counter, and which counters a payer takes |
| Subject ownership | first come, first held: a payee refuses a proposal naming a subject another payer's open channel holds; a bgw-v1 subject must be the payer's own key; across payers the feed merges a subject most restrictive | `station.Policy.SubjectAllowed` | the broker's record of which identity may pay for which consumer id, publisher key or link, including a network paying on a publisher's behalf (bgateway design 1.2, forwarding-service row) |
| Admission control | per-server bounds on stations and unfunded contracts (per server, per payer, per connection) and expiry of contracts never funded (`station.Limits`, labeled values); an unfunded contract never reaches the feed or the durable path | `station.Limits`, `station.Policy.AcceptContract` | identity certificates or a proof of funds before a contract is accepted, rate limits by network origin, reputation |
| Incentivization | none | the headroom and deposit policies (`Policy.HeadroomPeriods`, `DepositSat`), contract segments | discounts for prepayment depth, loyalty or volume segments, promotional free-egress states (an empty billed set), whatever the business designs |
| Durable enforcement | `enforce.RecordEscalator` writes an evidence record and maps `delinquency_action` to an action | `enforce.Escalator` | notify through the operator notifier, suspend through the broker's reversible suspend primitive, close and revoke |
| Dispute workflow | `reconcile.Dispute` records (both signed summaries, both usage roots, Merkle proofs of the most divergent leaves) kept by each station | `Station.Disputes()` | operator review, credit segments, escalation to close |
| Operations | one process per role, a JSON state file rewritten atomically (an accepted commitment is answered only once written; a failing save holds the gate), the journal replayed on restart against the chain answers recorded with it; a channel that does not restore is kept on disk, held on its snapshot and retried (`Server.Failed`, `Server.Sweep`) | `station.Config.StatePath`; the station's journal and snapshot | HA and replicated channel state, journal compaction (the file is rewritten whole per step, so a busy channel costs O(n^2) writes toward its 256 MiB bound), metrics and alerts (gate states, time in lapse, refusals by reason, under-capped channels, failed restores, failing saves), DR drills, and resyncing a verify-only agent from a checkpoint after the tee ring passed it (`ErrTeeWrapped`) |
| Scale | one agent per channel, one station per channel | the funded-state feed, the tee, leg descriptors and key windows | operator-wide funded evaluation across edges, claim batching, channels sharded by id |
| BRC-103/104 sessions | the loopback lane with signed envelopes, replay window and freshness | `lane.Session` | a BRC-103 transport that gates identity keys strictly, with BRC-103 nonces replacing the lane nonce window; certificates for inter-domain peers |
| Broadcast and receipts | the lab chain's loopback API, mining on demand, BUMPs minted by the lab chain | `station.Chain` (`Submit`, `AtomicBEEF`, header source), `settle.Broadcaster` | a broadcaster with the ARC interface (BSV Broadcaster, formerly Arcade) with mined-status callbacks and BUMP receipts, or the operator's fabric-native transaction ingress lane; the header daemon (`bheaderd`) or the BRC-135 header lane as the SPV header source |
| Net-settle discipline | two prepay half-channels; the net SettlementSummary computed and cross-checked every period | `station.Sovereign.Net`, `settle.BuildNetTx`, `settle.CheckNetTx` | one net transaction per period from the net payer's UTXOs (DESIGN phase 6), with a contract discipline that expresses it |
| Cooperative re-anchor | a settlement ends its leg and the next leg is funded first (design 3.12 R1), a lab-only reading (design decision F4) | the leg roll in `station` and `channel` | continuing a channel across settlements without a new funding transaction per settlement (design lever 8.1): the design's route outside the lab, required at DESIGN's example cadence |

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
{"credit_window_ms":60000,"generated_at":"2026-09-28T00:00:00Z",
 "payers":{"<key>":{"channels":["<channel id>"],"gate":"funded","since":"...","state":"funded"}},
 "publishers":{"<publisher key>":{"since":"...","state":"throttled"}},
 "subjects":{"<consumer or link id>":{"since":"...","state":"funded"}},
 "throttle":{"bytes_per_second":8333,"packets_per_second":10},"v":1}
```

(values above are labeled examples). The golden is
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
  `credit_window_ms`), then throttles every publisher. A document generated
  longer ago than the window is not applied, so a file whose writer died
  goes stale too.
- **1BSV consumer edge.** `subjects` is keyed by consumer id, the shape a
  per-consumer fan-out admission input would read. That input belongs to
  the network side; it is an open question, not bflow work.

### Usage taps (into bflow)

- **bgateway usage tap.** Built in bgateway: `bgw-router -usage-listen
  <loopback> -usage-period <contract interval>` serves the forwarded
  traffic of each closed period, as canonical bgw-v1 leaves per
  (publisher, topic, destination class) with the policy id. The same ring
  is served twice: `GET /v1/bflow/usage`, the tap document `meter.BgwTap`
  reads, and `GET /v1/usage`, the same leaves as JSON lines. Daemons
  select it with `-meter bgw-tap:http://<loopback>:<port>`.
- **The bgateway proof.** `internal/seam` runs bgateway's `bgw-router` and
  `bgw-pub` binaries (their directory named by `BGW_SEAM_BIN`; skipped
  without it) against a payee server, a payer station and a verify-only
  agent on a bound bgw-v1 channel whose payer is the publisher key. The
  router's tap feeds the payee and the agent, and the agent's feed gates
  the router. A publisher that withholds commitments is throttled at the
  router (lapse), then dropped (delinquent, `suspend`), and it is forwarded
  again once it commits. PoC simplification: the payer meters by the same
  tap. In production it counts at the publisher's own gateway (bgateway
  design 1.2).
  The run also shows how the fast path treats residual credit. While a
  delinquent publisher is dropped, the payee's expected spend decays with
  no traffic (three periods), and the lookahead decays with it. The
  predicate `best >= owed + lookahead` can then hold again on the prepaid
  credit left, so the gate returns to funded without a new commitment
  until that credit is spent. The drop is stable once owed passes the best
  commitment. Whether delinquency should instead latch until a new
  commitment is a question for the gate (the enforcement seam).
- **1BSV listener records.** `meter.UsageRecordConfig` maps the listener's
  metering record shape (egress per class, the aggregate as class `all`,
  ingress at rate zero). Daemons read recorded files with
  `-meter usagerecord:<file>`. A live read needs a read-only aggregator tee
  (a network question).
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

bflow requires bcommon v0.51.0 and uses it where it would otherwise
duplicate it; bflow's wire formats are its own:

| bcommon package | bflow uses it for |
| --- | --- |
| `commit` | the usage-root trees: RFC 6962 roots and inclusion paths (`internal/leaf`) |
| `pushdrop` | the reader-side derivation under counterparty anyone (`keys.AnyonePublicKey`, the lane and descriptor verifying key) and its BRC-43 check in tests |

Not used, because bflow has no such input or its formats differ: `verify`
(its `Check` is the carrier SPV, with no finality rule; funding and
settlement are payments, so `settle.VerifyTx` calls go-sdk's `spv.Verify`
and keeps its own typed-nil tracker refusal, Atomic BEEF subject and size
checks, and the depth check), `guard`
(bflow never parses a standalone BUMP; BEEF goes through go-sdk v1.7.11's
bounded parser under `settle.MaxBEEFBytes`), `cbor` (bflow's wire formats
are canonical JSON), `headers` (the SPV header source is the lab chain; a
real one is the `station.Chain` seam), `goldentest` (bflow's goldens use its
own lab keys and chain), and the carrier, minting, funding, publishing,
wallet, lookup and resolution packages (bflow builds 2-of-2 legs and
commitments, not committed records, and broadcasts only to the lab chain).

Still candidates for bcommon, each in its own change set, never copied: the
strict public-key gate (every key from the wire still passes bflow's
`keys.ParsePubKey` before go-sdk or bcommon sees it), the native signature
backend installer, the synthetic lab chain, canonical JSON (if a second
application needs it), a compact Merkle proof serialization, and the atomic
file writer. The `PPF` payload, the schemas and the key-id triples are
bflow's protocol and stay here.
