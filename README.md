# bflow

[![CI](https://github.com/lightwebinc/bflow/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/bflow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/bflow)](https://github.com/lightwebinc/bflow/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/lightwebinc/bflow.svg)](https://pkg.go.dev/github.com/lightwebinc/bflow)
[![Go version](https://img.shields.io/github/go-mod/go-version/lightwebinc/bflow)](go.mod)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

> [!WARNING]
> **Experimental software: proof of concept.** bflow builds on [bstack](https://github.com/lightwebinc/bstack) and [BSV Layered Multicast](https://github.com/lightwebinc/bsv-multicast). It is published to be built on and improved. Interfaces, formats and behavior may change rapidly between releases; pin an exact version.

> [!NOTE]
> **Restarted 2026-12-21.** After a deferral from 2026-10-10 this proof of concept is under active work again, as the channel of the BEEF over IP program. What it does not do yet is listed under Status. The seams it does not build are in [docs/seams.md](docs/seams.md).

bflow is a runnable proof of concept of **pay-per-flow**: bilateral payment
channels that settle what two independent meters agreed. A payer and a payee
agree a canonical-JSON contract, open a half-channel (a bare 2-of-2 funded
after the payee counter-signs a timelocked refund), meter the service on both
sides, reconcile on cumulatives (the lower value settles), and the payer
signs cumulative commitments that the payee gates service on and settles
on-chain with a spendable `MCH` commitment token: the payment output itself
commits to an RFC 6962 Merkle root of the usage.

![A payer and a payee meter the same service, agree on the lower count, and the payee settles on chain](docs/figures/pay-per-flow.svg)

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

   sovereign mode: two identical stations, each the payer of the carriage it
   receives and the payee of the carriage it sends
```

## Status and supported networks

By default bflow runs **on its own synthetic lab chain, over loopback**.
Coins on the lab chain come from its faucet, which mints each in a lab
faucet transaction (faucet and coinbase: only on the synthetic lab chain,
for development and tests). The simulation and the unit tests always use it.

The daemons can also run **on a real chain**, selected with
`-header-source`: transactions go out through a broadcaster with the ARC
interface, transactions and proofs are read from a chain view, every proof
is checked by SPV against a header source (the host's own header daemon,
or a service whose headers carry their work),
and a BRC-100 wallet funds each leg within a budget you set
([docs/architecture.md](docs/architecture.md#a-real-chain)). This path has
been run end to end on a private test chain with real proof of work. It has
not been run on mainnet or the public testnet, and several things a real
deployment needs are still missing: prepaid coin that is left over stays at
keys derived from the payer's and the payee's identity keys and is not
swept back to a wallet, and the payee holds its own key. A channel settles
without new coin only when the payer runs with `-reanchor`; otherwise every
settlement funds a new leg. A re-anchor carries a risk a funded leg does
not: a payee can hold up what it carries on, so it is off by default and
capped ([docs/protocol.md](docs/protocol.md#what-a-re-anchor-puts-at-risk)).
Use it with coin you can afford to leave behind.

In both cases the payment lane, the feed and the tee refuse an address that
is not a loopback IP literal (`127.0.0.1`, `[::1]`).

bflow picks no prices: every rate, deposit, fee, cap and throttle in code,
fixtures and the simulation is a labeled example. It proves the mechanism
end to end in both modes and binds to the bgateway router and the 1BSV
listener's usage record shape; the commercial seams it names and does not
build (custody, the consumer wallet, value shaping, rating, pricing,
admission, durable enforcement, disputes, operations, BRC-103 certificate
policy) are in [docs/seams.md](docs/seams.md). A sovereign link settles by
prepay or by net settlement, one net transaction per period
([docs/protocol.md](docs/protocol.md#net-settlement-sovereign)). Net
settlement runs in a `station.Host`, a station with many channels (one per
neighbor, net-settle and prepay side by side, its loop running each net
step), served by the `bflow-station` daemon (lab chain only), and in the
simulation; `bflow-payer` and `bflow-payee` refuse a
net-settle contract at start.

## Install

```sh
go install github.com/lightwebinc/bflow/cmd/bflow-sim@latest
go install github.com/lightwebinc/bflow/cmd/bflow-payee@latest
go install github.com/lightwebinc/bflow/cmd/bflow-payer@latest
go install github.com/lightwebinc/bflow/cmd/bflow-agent@latest
```

Release tarballs `bflow_<version>_<os>_<arch>.tar.gz` (linux and darwin,
amd64 and arm64) are on [GitHub Releases](https://github.com/lightwebinc/bflow/releases)
with a `SHA256SUMS` file; each holds every command plus `LICENSE`, `NOTICE`,
`LICENSE-THIRD-PARTY` and `README.md`. The container image is
`ghcr.io/lightwebinc/bflow:<version>`; its default command is `bflow-sim`
([docs/configuration.md](docs/configuration.md#container-image)).

From a checkout, `make build` puts every command in `bin/`.

## Example

The end-to-end simulation runs a bound channel, a refund channel, a channel
that settles by cooperative re-anchor and a sovereign link in one process on
the synthetic lab chain, checks 39 invariants and exits non-zero if any
fails (about 10 seconds):

```console
$ bflow-sim
bflow-sim: pay-per-flow proof of concept, end to end over loopback on a synthetic lab chain
  signature backend go; state in /tmp/bflow-sim-1985454679; every rate, deposit, fee, cap and throttle is a LABELED EXAMPLE

main channel ebbec36e9812c7b2 (bound mode, usage-v1, prepay; payer 02540319a515c4f9, payee 0289957849c4fe6d)
  ...
  paid 26498 sat in 4 on-chain settlements for a reconciled floor of 26498 sat; prepaid headroom left at close: 0 sat ...
...
RESULT: PASS (39 of 39 invariants held)
```

[docs/examples.md](docs/examples.md) runs the payee, payer and agent as
separate processes, reads the funded-state feed, uses a rate schedule of
your own, runs the bgateway seam test and the container, and settles a
channel by cooperative re-anchor, claims it and audits it.

## Commands

| Command | What it does |
| --- | --- |
| `bflow-sim` | the end-to-end simulation: a bound channel, a refund channel and a sovereign link and a re-anchored, claimed and audited channel in one process, 39 invariants checked |
| `bflow-sim chain` | serves the synthetic lab chain and its faucet on loopback, for the daemons and other projects' tests (coinbase: only on the synthetic lab chain, for development and tests) |
| `bflow-sim contract` | prints a labeled example contract proposal for `bflow-payer` |
| `bflow-payee` | the payee: lane listener, one station per channel, the funded-state feed and the tee; holds the payee key (the claim and treasury stand-in). On the lab chain, or on a real chain with `-header-source` |
| `bflow-station` | a station with many channels: one payee lane for every neighbor, a payer half per net-settle neighbor, the net settlement step of every link each period; `-config` names a JSON host file (key, lab chain, lane, state directory, neighbors). Lab chain only; meters through the meter seam |
| `bflow-payer` | the payer: proposes, funds legs from the lab faucet or, on a real chain, from a BRC-100 wallet, meters, reconciles, commits, verifies settlements, refunds, closes; with `-reanchor` it settles by cooperative re-anchor, with no new coin per settlement |
| `bflow-agent` | the verify-only edge agent: follows the tee with public keys only and serves its own feed; its header source is the lab chain's or a real chain's |
| `bflow-claim` | claims a channel for the payee: completes and broadcasts the smallest commitment held on the open leg that covers the settled floor, with a credit refund of what it pays above the floor, from the payee's state file, and verifies it by SPV |
| `bflow-sweep` | collects the settlement commitment tokens paid to a station (payee settlements, net payments) into its wallet, lab chain |
| `bflow-rxmeter` | a channel-mode consumer's own receive counter: a relay in front of the receiver that serves what it counted on the usage tee wire `bflow-payer -meter usage-tee:` reads ([rxmeter/README.md](rxmeter/README.md)) |
| `bflow-audit` | holds no key: checks a channel's settlements against the chain and the summaries both parties signed, and verifies single-leaf proofs against a mined usage root |
| `bflow-lab` | not built: a placeholder that prints what replaces it and exits 2 (`bflow-sim`) |

Every flag is in [docs/configuration.md](docs/configuration.md); those of `bflow-rxmeter` are in [rxmeter/README.md](rxmeter/README.md).

## Make targets

Modules come from the public Go module proxy. `make help` lists the targets.

| Target | What |
| --- | --- |
| `build` | every command into `bin/`, `CGO_ENABLED=0` |
| `vet`, `test`, `test-race` | `go vet` and `go test`, with the race detector for `test-race` |
| `test-bdk` | the native libsecp256k1 signature backend (build tag `bdk`, cgo) |
| `test-nocgo` | build and test with `CGO_ENABLED=0` (the pure-Go backend) |
| `fuzz` | every Fuzz target for `FUZZTIME` each (default 30s) |
| `golden` | rewrite the goldens; a diff is a protocol change |
| `docker-build`, `docker-smoke` | build the image (tagged `bflow:<version>` and `bflow:dev`); run the simulation in it |

## Documentation

| Document | What |
| --- | --- |
| [Architecture](docs/architecture.md) | modes, stations, the lane, the channel lifecycle, metering and reconciliation, settlement, enforcement, the agent, the lab chain, a real chain, the package map, design decisions and open questions |
| [Configuration](docs/configuration.md) | every flag of every command, the contract and rate-schedule formats, the container image |
| [Examples](docs/examples.md) | runnable walkthroughs: the simulation, the daemons, the feed, a custom rate schedule, the bgateway seam test, the container, a channel on a real chain, re-anchor with claim and audit |
| [Protocol](docs/protocol.md) | the pay-per-flow protocol as bflow builds it, and every place the proof of concept simplifies it |
| [Seams](docs/seams.md) | the commercial seams (named, not built) and the integration seams (built) |
| [rxmeter](rxmeter/README.md) | the consumer's receive counter: the relay, the library, its flags |
| [Golden files](testdata/README.md) | the frozen fixtures |

## Dependencies

bflow requires Go 1.27.2, [go-sdk](https://github.com/bsv-blockchain/go-sdk)
v1.7.11 exactly, and [bcommon](https://github.com/lightwebinc/bcommon)
v0.68.0 for the RFC 6962 roots (`commit`), the anyone-counterparty
derivation (`pushdrop`), and everything the real-chain path talks to: the
header source and its proof-of-work check (`headers`), the broadcaster
(`publish`), the chain view (`nodeapi`), the wallet (`walletfund`,
`jsonwallet`) and the checks on bytes a service answers (`guard`). Funding
and settlement evidence is a payment, so it
goes through go-sdk's `spv.Verify` itself, with its finality and coinbase
maturity rules. Every externally
supplied public key passes `keys.ParsePubKey` (length and prefix checks in
front of bcommon's strict `guard.ParsePubKey`) before go-sdk sees it. The native signature backend
is libsecp256k1 through go-sdk's `transaction/bdk`, compiled in only with
`-tags bdk` and cgo. The `core/canon`, `core/keys` and `core/contract`
packages are importable; everything under `internal/` is not.

## License

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE). The
licenses of the modules the static binaries link are in
[LICENSE-THIRD-PARTY](LICENSE-THIRD-PARTY); release tarballs carry all
three, and the container image carries them under `/usr/share/doc/bflow/`.
