# bflow

[![CI](https://github.com/lightwebinc/bflow/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/bflow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/bflow)](https://github.com/lightwebinc/bflow/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/lightwebinc/bflow.svg)](https://pkg.go.dev/github.com/lightwebinc/bflow)
[![Go version](https://img.shields.io/github/go-mod/go-version/lightwebinc/bflow)](go.mod)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**Pay-Per-Flow: network service paid for as it flows.** bflow is a runnable
proof of concept of Pay-Per-Flow, a payment channel protocol on BSV in
which both sides meter the same service, the lower of the two counts is what
gets paid, and every payment settles on chain with the usage it pays for.

> [!WARNING]
> **Experimental software: proof of concept.** bflow builds on
> [bstack](https://github.com/lightwebinc/bstack) and
> [BSV Layered Multicast](https://github.com/lightwebinc/bsv-multicast). It is
> published to be built on and improved. Interfaces, formats and behavior may
> change rapidly between releases; pin an exact version.

## Pay-Per-Flow

Pay-Per-Flow pays for a flow of service (bytes delivered, packets carried,
a link held up) while it flows, between two parties that need not trust each
other. A payer funds a channel, both parties count the service with their own
meters, and every period the payer signs a commitment to the running total.
The payee serves only while the commitments keep up, and settles on chain
whenever it chooses. Each settlement is a spendable token whose payment
output commits to a Merkle root of the usage it pays for, so any period can
be proven later, one leaf at a time.

![A payer and a payee meter the same service, agree on the lower count, and the payee settles on chain](docs/figures/pay-per-flow.svg)

| Property | How Pay-Per-Flow gets it |
| --- | --- |
| Neither side has to trust the other's meter | Both meter the service. Reconciliation compares their cumulatives, and the lower one settles. A gap beyond the contract's tolerance is flagged, and repeated flags raise a dispute record that carries both signed summaries |
| Payment keeps pace with delivery | Commitments are cumulative and signed every period. A payee that stops delivering stops being paid within one credit window; a payer whose commitments fall behind is throttled, then dropped |
| The payee is never left unpaid | The deposit is locked in a 2-of-2 output before service starts, and the payee can settle the latest commitment on chain at any time |
| The payer can always get its money back | The payee counter-signs a timelocked refund before the deposit is broadcast. Prepaid credit above what was used comes back at settlement |
| Settlements that prove the usage | The payment output commits to an RFC 6962 Merkle root of the usage summary, so a single period can be checked against a mined transaction |
| A gate anyone can check | A verify-only agent follows every signed record with public keys alone and reaches the same funded state as the payee |

The protocol, and every place this proof of concept simplifies it:
[docs/protocol.md](docs/protocol.md).

## How it works

1. **Contract.** The payer proposes a canonical-JSON contract: the parties,
   the leaf schema (what is metered), a rate schedule pinned by hash, the
   period, the tolerance and the credit terms. The payee accepts, or counters
   with its own schedule.
2. **Fund.** The payer builds a deposit into a bare 2-of-2 output. The payee
   counter-signs a timelocked refund first; only then is the deposit
   broadcast.
3. **Meter and reconcile.** Each period both sides exchange signed meter
   summaries over a loopback payment lane. Each reconciles on cumulatives;
   the lower count settles.
4. **Commit and gate.** The payer signs a commitment to the cumulative owed.
   The payee checks it and publishes its gate on a funded-state feed: a
   router or listener reads `funded`, `throttled` or `dropped` per payer,
   channel and subject.
5. **Settle.** At a threshold, a leg roll or the close, the payee settles on
   chain with an `MCH` commitment token and sends the txid; the payer checks
   it by SPV. A channel can also settle by cooperative re-anchor, with no new
   coin per settlement.
6. **Audit.** `bflow-audit` checks a channel's settlements against the chain
   and the summaries both parties signed, holding no key.

## Two modes

| Mode | Who pays whom | Used for |
| --- | --- | --- |
| Bound | one channel: the consumer or publisher pays the operator of the service | a consumer edge paying for delivery; a publisher paying a gateway |
| Sovereign | two identical stations on a link, each the payer of the carriage it receives and the payee of the carriage it sends; settled by prepay or by one net transaction per period | interconnect, transit and peering between independent networks |

```text
   bound mode: one channel, payer = consumer or publisher, payee = operator

   bflow-payer ══ payment lane (signed envelopes, loopback) ══▶ bflow-payee
     own meter ─▶ METER_SUMMARY ─────────────────────────────▶ own meter ─▶ reconcile (lower settles)
     COMMITMENT (cumulative, signed) ────────────────────────▶ verify ─▶ gate ─▶ GET /v1/funded
     SPV check ◀── LEG_SETTLED (txid) ◀──────────────────────── settle ─▶ chain (MCH token)
                                                                  │
                                            tee (GET /v1/tee): every record signed by payer or payee
                                                                  ▼
                                     bflow-agent: verify-only, no private key
                                       own meter ─▶ own reconcile ─▶ own gate ─▶ GET /v1/funded
```

The modes, stations, lane, lifecycle and package map:
[docs/architecture.md](docs/architecture.md).

## What is built

| Command | What it does |
| --- | --- |
| `bflow-sim` | the end-to-end simulation: a bound channel, a refund channel, a re-anchored, claimed and audited channel and a sovereign link in one process, 39 invariants checked |
| `bflow-sim chain` | serves the synthetic lab chain and its faucet on loopback, for the daemons and other projects' tests |
| `bflow-sim contract` | prints a labeled example contract proposal for `bflow-payer` |
| `bflow-payee` | the payee: lane listener, one station per channel, the funded-state feed and the tee; holds the payee key. Lab chain, or a real chain with `-header-source` |
| `bflow-payer` | the payer: proposes, funds legs (lab faucet, or a BRC-100 wallet on a real chain), meters, reconciles, commits, verifies settlements, refunds, closes; `-reanchor` settles by cooperative re-anchor |
| `bflow-station` | a station with many channels, one per neighbor, prepay and net settlement side by side; `bflow-station close` closes one neighbor's link. Lab chain only |
| `bflow-agent` | the verify-only edge agent: follows the tee with public keys only and serves its own feed |
| `bflow-claim` | claims a channel for the payee from its state file: the smallest held commitment that covers the settled floor, with a credit refund of the rest |
| `bflow-sweep` | collects the settlement tokens paid to a station into its wallet (lab chain) |
| `bflow-rxmeter` | a channel consumer's own receive counter, a relay in front of the receiver ([rxmeter/README.md](rxmeter/README.md)) |
| `bflow-audit` | checks a channel's settlements against the chain and the signed summaries, and single-leaf proofs against a mined usage root; holds no key |

Importable packages: `core/canon` (canonical JSON), `core/keys` (key
derivation and signing) and `core/contract` (the contract). Everything under
`internal/` is not importable.

## Status

| Where | State |
| --- | --- |
| Synthetic lab chain, loopback | the default. The simulation, every test and the walkthroughs run here; coins come from the lab chain's faucet (faucet and coinbase exist only on the synthetic lab chain, for development and tests) |
| A real chain | `-header-source` selects it: transactions go out through a broadcaster with the ARC interface, proofs are checked by SPV against a header source, and a BRC-100 wallet funds each leg within a budget you set. Run end to end on a private test chain with real proof of work; **not run on mainnet or the public testnet** |
| Not built yet | coin left over at the payer's and payee's derived keys is not swept back to a wallet; the payee daemon holds its own key; `bflow-station` and net settlement run on the lab chain only |

Re-anchoring is off by default and capped: a payee can hold up the coin a
re-anchor carries on ([what a re-anchor puts at risk](docs/protocol.md#what-a-re-anchor-puts-at-risk)).
On a real chain, use coin you can afford to leave behind. The payment lane,
the feed and the tee accept loopback addresses only (`127.0.0.1`, `[::1]`).

bflow picks no prices. Every rate, deposit, fee, cap and throttle in code,
fixtures and the simulation is a labeled example. Custody, the consumer
wallet, value shaping, rating, pricing, admission, durable enforcement,
disputes and operations are commercial seams it names and does not build:
[docs/seams.md](docs/seams.md).

## Quickstart

```console
$ go install github.com/lightwebinc/bflow/cmd/bflow-sim@latest
$ bflow-sim
bflow-sim: Pay-Per-Flow proof of concept, end to end over loopback on a synthetic lab chain
  ...
main channel 15d539ef2676e36c (bound mode, usage-v1, prepay; payer 02540319a515c4f9, payee 0289957849c4fe6d)
  ...
RESULT: PASS (39 of 39 invariants held)
```

The simulation takes a few seconds and exits non-zero if any invariant
fails. [docs/quickstart.md](docs/quickstart.md) then runs the payee, payer and
agent as separate processes and reads the funded-state feed, in about five
minutes.

## Install

| Form | Where |
| --- | --- |
| Binary | each [release](https://github.com/lightwebinc/bflow/releases): Linux and macOS, amd64 and arm64, every command, with `SHA256SUMS` and the licenses in every tarball |
| Image | `ghcr.io/lightwebinc/bflow:<version>`; its default command is `bflow-sim` |
| Go | `go install github.com/lightwebinc/bflow/cmd/<command>@latest` (Go 1.27) |
| Source | `make build` puts every command in `bin/` |

## What it runs with

| Part | What |
| --- | --- |
| [go-sdk](https://github.com/bsv-blockchain/go-sdk) | transactions, scripts, BRC-103 sessions and SPV (`spv.Verify` for every funding and settlement proof). Pinned to v1.7.11 exactly |
| [bcommon](https://github.com/lightwebinc/bcommon) | RFC 6962 roots, key derivation, and the real-chain path: header source, broadcaster, chain view, BRC-100 wallet, input guards |
| a header source | on a real chain: the host's own header daemon, or a service whose headers carry their work |
| a broadcaster | on a real chain: one with the ARC interface, such as BSV Broadcaster |
| bgateway, a 1BSV listener | optional: they read the funded-state feed to admit, throttle or drop traffic ([docs/seams.md](docs/seams.md#integration-seams-built)) |

## Documentation

| Document | For |
| --- | --- |
| [Quickstart](docs/quickstart.md) | the simulation, then a channel between separate processes |
| [Protocol](docs/protocol.md) | Pay-Per-Flow as bflow builds it: contract, channels, commitments, metering, settlement, enforcement, security |
| [Architecture](docs/architecture.md) | modes, stations, the lane, the channel lifecycle, the lab chain, a real chain, the package map |
| [Configuration](docs/configuration.md) | every flag of every command, the contract and rate schedule formats, the container image |
| [Examples](docs/examples.md) | walkthroughs: the daemons, the feed, a custom rate schedule, the bgateway seam test, the container, a real chain, re-anchor with claim and audit |
| [Seams](docs/seams.md) | the commercial seams (named, not built) and the integration seams (built) |
| [rxmeter](rxmeter/README.md) | the consumer's receive counter |
| [Golden files](testdata/README.md) | the frozen fixtures |

## Develop

```sh
make build        # every command into bin/, CGO_ENABLED=0
make test         # go test ./...; test-race with the race detector
make test-bdk     # the native libsecp256k1 signature backend (cgo)
make fuzz         # every Fuzz target, FUZZTIME each (default 30s)
make golden       # rewrite the goldens: a diff is a protocol change
make help         # every target
```

Report a vulnerability privately: [SECURITY.md](SECURITY.md). Contributing:
[CONTRIBUTING.md](CONTRIBUTING.md). Licensed under the
[Apache License 2.0](LICENSE); see [NOTICE](NOTICE), and
[LICENSE-THIRD-PARTY](LICENSE-THIRD-PARTY) for the modules the binaries link.
