# bflow

[![CI](https://github.com/lightwebinc/bflow/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/bflow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/bflow)](https://github.com/lightwebinc/bflow/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/lightwebinc/bflow.svg)](https://pkg.go.dev/github.com/lightwebinc/bflow)
[![Go version](https://img.shields.io/github/go-mod/go-version/lightwebinc/bflow)](go.mod)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**Pay-Per-Flow: network service paid for as it flows.** bflow runs
Pay-Per-Flow payment channels on BSV. Both sides meter the same service, the
lower count is what gets paid, and every payment settles on chain with the
usage it pays for.

> [!WARNING]
> **Experimental software.** bflow builds on
> [bstack](https://github.com/lightwebinc/bstack) and
> [BSV Layered Multicast](https://github.com/lightwebinc/bsv-multicast). It is
> published to be built on and improved. Interfaces, formats and behavior may
> change rapidly between releases; pin an exact version.

## Pay-Per-Flow

Pay-Per-Flow pays for a flow of service while it flows: bytes delivered,
packets carried, a link kept up. The two parties do not need to trust each
other. The payer funds a channel. Both parties count the service with their
own meters. Every period the payer signs a commitment to the running total.
The payee serves only while the commitments keep up, and settles on chain
when it chooses. Each settlement is a token that commits to the usage it
pays for, so any period can be proven later.

![A payer and a payee meter the same service, agree on the lower count, and the payee settles on chain](docs/figures/pay-per-flow.svg)

| What you get | How |
| --- | --- |
| No trust in the other side's meter | Both sides meter. The lower count settles. A gap beyond the agreed tolerance is flagged, and repeated flags raise a dispute record |
| Payment keeps pace with delivery | The payer commits every period. A payee that stops delivering stops being paid within one credit window. A payer that falls behind is throttled or dropped, as the contract says |
| The payee is always covered | The deposit is locked before service starts, and the payee can settle the latest commitment at any time |
| The payer can always get its money back | The payee signs a timelocked refund before the deposit is sent. Unused credit comes back when the channel settles |
| Settlements that prove the usage | Each payment commits to a Merkle root of the usage, so one period can be checked against a mined transaction |
| A gate anyone can check | An edge agent follows every signed record with public keys only and reaches the same funded state as the payee |

The full protocol: [docs/protocol.md](docs/protocol.md).

## How it works

![A Pay-Per-Flow channel from contract to close](docs/figures/lifecycle.svg)

1. **Contract.** The payer proposes a contract: the parties, what is
   metered, a rate schedule pinned by its hash, the period and the credit
   terms. The payee accepts it or counters.
2. **Fund.** The payee signs the payer's timelocked refund. Then the payer
   sends the deposit into a 2-of-2 output.
3. **Meter and commit.** Each period both sides exchange signed meter
   summaries, and the lower count settles. The payer signs a commitment to
   the total owed.
4. **Gate.** The payee checks each commitment and publishes the result on a
   funded-state feed. A router or listener reads it and admits, throttles or
   drops the flow.
5. **Settle.** The payee settles on chain at a threshold, when a leg rolls
   over, and at close. The payer checks each settlement by SPV.
6. **Audit.** `bflow-audit` checks a channel's settlements against the chain
   and the summaries both sides signed, with no key.

## Two modes

![Bound mode: one channel from a customer to the operator. Sovereign mode: two equal stations pay each other for carriage](docs/figures/modes.svg)

| Mode | Who pays whom | For |
| --- | --- | --- |
| Bound | the consumer or publisher pays the operator, over one channel | a consumer edge paying for delivery, a publisher paying a gateway |
| Sovereign | two equal stations on one link; each pays for the carriage it receives | interconnect, transit and peering between independent networks |

How the pieces fit: [docs/architecture.md](docs/architecture.md).

## Commands

| Command | What it does |
| --- | --- |
| `bflow-payee` | the payee: accepts channels, gates the service, settles, serves the funded-state feed and the tee |
| `bflow-payer` | the payer: proposes, funds, meters, commits, checks settlements, refunds and closes |
| `bflow-station` | one station with a channel per neighbor, for sovereign links that net-settle or prepay both ways; `bflow-station close` closes one link |
| `bflow-agent` | the edge agent: checks every signed record with public keys only and serves its own feed |
| `bflow-claim` | settles a channel for the payee from its state file |
| `bflow-sweep` | collects the settlement tokens paid to a station into its wallet |
| `bflow-audit` | checks a channel's settlements against the chain, and single-leaf usage proofs against a mined settlement; holds no key |
| `bflow-rxmeter` | a consumer's own receive counter, run in front of its receiver ([rxmeter/README.md](rxmeter/README.md)) |
| `bflow-sim` | runs whole channels end to end in one process and checks 39 invariants; `bflow-sim chain` runs a local test chain; `bflow-sim contract` writes an example contract |

The packages `core/canon` (canonical JSON), `core/keys` (key derivation and
signing), `core/contract` and `rxmeter` can be imported.

## Status

| Area | State |
| --- | --- |
| Local test chain | every command runs against a local test chain from `bflow-sim chain`, with coins from its faucet. The tests, the simulation and the quickstart use it |
| Real chain | the payer, payee, station, agent, claim and audit run on a real chain (`-header-source`, or `header_source` in the station's config): a broadcaster with the ARC interface, SPV against a header source, and a BRC-100 wallet that funds each leg or net payment within a budget. Proven on a private test chain with real proof of work; not yet run on mainnet or the public testnet |
| Not built yet | leftover coin at derived keys is not swept back to a wallet; the payee daemon holds its own key; `bflow-sweep` takes the real chain flags but has been run only against a simulated real chain |

The payment lane, the feed and the tee listen on loopback only (`127.0.0.1`,
`[::1]`). Settling by re-anchor saves a funding transaction per settlement
but lets a payee hold up the coin it carries on, so it is off by default and
capped ([the risk](docs/protocol.md#what-a-re-anchor-puts-at-risk)). On a real
chain, start with coin you can afford to lose.

bflow sets no prices: rates, deposits, fees and limits in its examples are
examples. Custody, pricing, rating, admission, enforcement and operations are
left to the operator: [docs/seams.md](docs/seams.md).

## Quickstart

```console
$ go install github.com/lightwebinc/bflow/cmd/bflow-sim@latest
$ bflow-sim
bflow-sim: Pay-Per-Flow end to end on a local test chain
  ...
RESULT: PASS (39 of 39 invariants held)
```

The simulation runs a channel, a refund, a re-anchored channel with its
claim and audit, and a sovereign link in a few seconds.
[docs/quickstart.md](docs/quickstart.md) then runs the payee, payer and edge
agent as separate processes.

## Install

| Form | Where |
| --- | --- |
| Binary | each [release](https://github.com/lightwebinc/bflow/releases): Linux and macOS, amd64 and arm64, every command, with `SHA256SUMS` and the licenses |
| Image | `ghcr.io/lightwebinc/bflow:<version>`; it runs `bflow-sim` by default |
| Go | `go install github.com/lightwebinc/bflow/cmd/<command>@latest` (Go 1.27) |
| Source | `make build` puts every command in `bin/` |

## What it runs with

| Part | What |
| --- | --- |
| [go-sdk](https://github.com/bsv-blockchain/go-sdk) | transactions, scripts, BRC-103 sessions and SPV. Pinned to v1.7.11 exactly |
| [bcommon](https://github.com/lightwebinc/bcommon) | Merkle roots, key derivation, and the real-chain clients: header source, broadcaster, chain view, BRC-100 wallet |
| a header source | on a real chain: the host's own header daemon, or a service whose headers carry their proof of work |
| a broadcaster | on a real chain: one with the ARC interface, such as BSV Broadcaster |
| bgateway, a 1BSV listener | optional: they read the funded-state feed to admit, throttle or drop traffic |

## Documentation

| Document | For |
| --- | --- |
| [Quickstart](docs/quickstart.md) | the simulation, then a channel between separate processes |
| [Protocol](docs/protocol.md) | Pay-Per-Flow as bflow builds it |
| [Architecture](docs/architecture.md) | modes, stations, the channel lifecycle, running on a real chain, the packages |
| [Configuration](docs/configuration.md) | every flag of every command, the contract and rate schedule formats |
| [Examples](docs/examples.md) | walkthroughs: the feed, your own rates, the container, a real chain, re-anchor, claim and audit |
| [Extension points](docs/seams.md) | what an operator adds, and how other systems connect |
| [rxmeter](rxmeter/README.md) | the consumer's receive counter |
| [Golden files](testdata/README.md) | the frozen test fixtures |

## Develop

```sh
make build        # every command into bin/
make test         # go test ./...; test-race adds the race detector
make test-bdk     # the native libsecp256k1 signature backend (cgo)
make fuzz         # every fuzz target
make golden       # rewrite the golden files: a diff is a protocol change
make help         # every target
```

Report a vulnerability privately: [SECURITY.md](SECURITY.md). Contributing:
[CONTRIBUTING.md](CONTRIBUTING.md). Licensed under the
[Apache License 2.0](LICENSE); see [NOTICE](NOTICE), and
[LICENSE-THIRD-PARTY](LICENSE-THIRD-PARTY) for the modules the binaries link.
