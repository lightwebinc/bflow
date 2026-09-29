# bflow

bflow is a runnable proof of concept of pay-per-flow: bilateral payment
channels that settle what two independent meters agreed. A payer and a payee
agree a canonical-JSON contract, open a half-channel (a bare 2-of-2 funded
after the payee counter-signs a timelocked refund), meter the service on both
sides, reconcile on cumulatives (the lower value settles), and the payer
signs cumulative commitments that the payee gates service on and settles
on-chain with a `PPF` OP_RETURN committing to a Merkle root of the usage.

## Protocol of record

The protocol of record is **pay-per-flow** (`pay-per-flow/DESIGN.md` and its
`docs/`). bflow implements that protocol; where the proof of concept
simplifies it or reads an ambiguous passage, [docs/protocol.md](docs/protocol.md)
and a code comment say so. The build contract is the private design note
`1bsv-ops/docs/apps/bflow/design.md`.

## Scope

**Proof of concept, local only.** Everything runs over loopback on a
synthetic lab chain, in process or as separate daemons; nothing broadcasts to
a real network. bflow picks no prices: every rate, deposit, fee, cap and
throttle in code, fixtures and the simulation is a labelled example.

The PoC proves the mechanism end to end in both modes (bound and sovereign)
and binds to the bgateway router and the 1BSV listener's usage record shape.
It names, and does not build, the commercial seams: treasury custody, the
consumer wallet, value shaping, rating and invoicing, pricing and terms
acceptance, subject ownership, admission control, incentivisation, durable
enforcement, the dispute workflow, operations, scale, BRC-103/104 sessions,
broadcast and receipts, net-settle discipline and cooperative re-anchor.
Each is listed with its stand-in and interface in [docs/seams.md](docs/seams.md).

## What is built

| Package | What |
| --- | --- |
| `core/canon` | canonical JSON: strict guarded parser, encoder, hashes |
| `core/keys` | strict public-key gate, BRC-42/43 key ids, lane and descriptor signatures, lab keys |
| `core/contract` | contract v3, validation, hash, segments, propose/accept/reject |
| `internal/leaf`, `internal/summary` | usage leaves (usage-v1, flow5-v1, bgw-v1), Merkle trees and proofs, summaries, rating |
| `internal/meter` | adapter contract; 1BSV usage records, bgateway usage tap, synthetic flow5 |
| `internal/reconcile` | two-sided reconciliation on cumulatives, tolerance flags, disputes |
| `internal/channel` | 2-of-2 legs, refunds, commitments, completion, close |
| `internal/settle` | `PPF` payload, jittered triggers, SPV wrapper, net summary |
| `internal/lane` | payment lane: framing, signed envelopes, replay window, descriptors |
| `internal/enforce` | funded predicate, gate, escalator seam, funded-state feed |
| `internal/station` | payer and payee stations, payee server, tee, verify-only agent, sovereign pairing, state files |
| `internal/labchain` | synthetic chain: UTXOs, scripts, lock times, BUMPs, tracker, loopback API and faucet |
| `internal/sigbackend` | native (`-tags bdk`, cgo) and pure-Go signature backends |
| `internal/seam` | integration proofs against bgateway and the 1BSV listener record shape (tests only) |
| `cmd/bflow-sim` | the end-to-end simulation; `chain` serves the lab chain, `contract` prints an example proposal |
| `cmd/bflow-payer`, `cmd/bflow-payee`, `cmd/bflow-agent` | the daemons |

The design note places the core under `core/`; this build keeps most of it
under `internal/`. The empty `core/` and `adapters/`, `agent`, `payer` and
`claim` placeholder packages were removed (nothing imported them).

**Not built:** `cmd/bflow-lab`, `cmd/bflow-claim` and `cmd/bflow-audit` are
stubs that print what replaces them and exit 2. `bflow-sim` replaces
`bflow-lab`; `bflow-payee` holds the payee key as the claim stand-in and
`bflow-agent` verifies by reading its tee; the simulation's in-process audit
replaces `bflow-audit`.

## Running it

Every target runs with `GOWORK=off`, `GOPROXY=off` and `GOFLAGS=-mod=mod`
(set by the Makefile; nothing is fetched).

```sh
go run ./cmd/bflow-sim        # end to end; prints a report, RESULT: PASS, non-zero on any failed invariant
go run ./cmd/bflow-sim -v     # with every station event
make vet test-race test-bdk test-nocgo
make fuzz                     # every Fuzz target for FUZZTIME each
make golden                   # rewrite goldens; a diff is a protocol change
```

The bgateway seam test runs bgateway's `bgw-router` and `bgw-pub` binaries
and is skipped unless `BGW_SEAM_BIN` names a directory holding them:

```sh
BGW_SEAM_BIN=/path/to/bgateway-bins go test -race ./internal/seam
```

bflow depends on go-sdk v1.5.2 exactly. Every externally supplied public key
passes `keys.ParsePubKey` before go-sdk sees it.

## Open owner questions

From section 11 of the design note; none is ruled yet.

1. `PPF` payload length: 104 bytes (the fields' sum) or 105 (DESIGN's figure).
2. Usage-root arithmetic: DESIGN's duplicated-last tree with the leaf count
   bound in (built), or RFC 6962. Frozen at the first on-chain anchor.
3. The 1BSV aggregator tee is not read-only: raise it as a network question
   now, or hold (recommended).
4. Rolling legs (a settlement ends its leg) as a lab-only reading; outside
   the lab, cooperative re-anchor or an hours-long elapsed bound.
5. The listener admission input reading the funded-state feed: raise now,
   or hold with question 3.
6. Contract version 3: fold bflow's additions into DESIGN, or keep separate.
7. Whether a stale funded-state feed should be bounded at the router.
8. The bounded exhausted key window (throttle after one credit window).
9. Readings R9 (settled floor plus prepaid headroom) and R10 (fixed
   `operator_output` at close, or a derived per-channel close key).

## License

Apache License 2.0; see [LICENSE](LICENSE).
