# bflow

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

bflow is a runnable proof of concept of **pay-per-flow**: bilateral payment
channels that settle what two independent meters agreed. A payer and a payee
agree a canonical-JSON contract, open a half-channel (a bare 2-of-2 funded
after the payee counter-signs a timelocked refund), meter the service on both
sides, reconcile on cumulatives (the lower value settles), and the payer
signs cumulative commitments that the payee gates service on and settles
on-chain with a `PPF` OP_RETURN committing to an RFC 6962 Merkle root of the
usage.

```text
   bound mode: one channel, payer = consumer or publisher, payee = operator

   bflow-payer ══ payment lane (signed envelopes, loopback) ══▶ bflow-payee
     own meter ─▶ METER_SUMMARY ─────────────────────────────▶ own meter ─▶ reconcile (lower settles)
     COMMITMENT (cumulative, signed) ────────────────────────▶ verify ─▶ gate ─▶ GET /v1/funded
     SPV check ◀── LEG_SETTLED (txid) ◀──────────────────────── settle ─▶ lab chain (PPF OP_RETURN)
                                                                  │
                                            tee (GET /v1/tee): every record signed by payer or payee
                                                                  ▼
                                     bflow-agent: verify-only, no private key
                                       own meter ─▶ own reconcile ─▶ own gate ─▶ GET /v1/funded

   sovereign mode: two identical stations, each the payer of the carriage it
   receives and the payee of the carriage it sends
```

## Status: proof of concept, local only

Everything runs over loopback on a synthetic lab chain, in process or as
separate daemons; nothing broadcasts to a real network, and every listener
and client refuses an address that is not a loopback IP literal. bflow picks
no prices: every rate, deposit, fee, cap and throttle in code, fixtures and
the simulation is a labelled example.

The proof of concept proves the mechanism end to end in both modes (bound
and sovereign) and binds to the bgateway router and the 1BSV listener's usage
record shape. It names, and does not build, the commercial seams: treasury
custody, the consumer wallet, value shaping, rating and invoicing, pricing and
terms acceptance, subject ownership, admission control, incentivisation,
durable enforcement, the dispute workflow, operations, scale, BRC-103/104
sessions, broadcast and receipts, net-settle discipline and cooperative
re-anchor. Each is listed with its stand-in and interface in
[docs/seams.md](docs/seams.md). The owner's rulings of 2026-09-29 (RFC 6962
usage roots, a derived close key, and the rest) and what bflow does for each
are in [Owner rulings](docs/architecture.md#owner-rulings).

## Protocol of record

The protocol of record is **pay-per-flow** (`pay-per-flow/DESIGN.md` and its
`docs/`). bflow implements that protocol; where the proof of concept
simplifies it or reads an ambiguous passage, [docs/protocol.md](docs/protocol.md)
and a code comment say so. The build contract is the private design note
`1bsv-ops/docs/apps/bflow/design.md`.

## Quick start

```sh
make build                  # every command into bin/ (pure Go, nothing fetched)
bin/bflow-sim               # end to end; prints a report and RESULT: PASS, non-zero on any failed invariant

make docker-build           # the image, built offline, tagged bflow:<version> and bflow:dev
make docker-smoke           # bflow-sim in the container; fails unless RESULT: PASS
```

[docs/examples.md](docs/examples.md) walks through the simulation, the three
daemons as separate processes, the funded-state feed, the bgateway seam test
and the container.

## Commands

| Command | What it does |
| --- | --- |
| `bflow-sim` | the end-to-end simulation: a bound channel, a refund channel and a sovereign link in one process, 30 invariants checked |
| `bflow-sim chain` | serves the synthetic lab chain and its faucet on loopback, for the daemons and other projects' tests |
| `bflow-sim contract` | prints a labelled example contract proposal for `bflow-payer` |
| `bflow-payee` | the payee: lane listener, one station per channel, the funded-state feed and the tee; holds the payee key (the claim and treasury stand-in) |
| `bflow-payer` | the payer: proposes, funds legs, meters, reconciles, commits, verifies settlements, refunds, closes |
| `bflow-agent` | the verify-only edge agent: follows the tee with public keys only and serves its own feed |
| `bflow-lab`, `bflow-claim`, `bflow-audit` | not built: stubs that print what replaces them and exit 2 |

`bflow-sim` replaces `bflow-lab`; `bflow-payee` holds the payee key as the
claim stand-in and `bflow-agent` verifies by reading its tee; the
simulation's in-process audit replaces `bflow-audit`. Every flag is in
[docs/configuration.md](docs/configuration.md).

## Make targets

Every target runs with `GOWORK=off`, `GOPROXY=off` and `GOFLAGS=-mod=mod`
(set by the Makefile; nothing is fetched). `make help` lists them.

| Target | What |
| --- | --- |
| `build` | every command into `bin/`, `CGO_ENABLED=0` |
| `vet`, `test`, `test-race` | `go vet` and `go test`, with the race detector for `test-race` |
| `test-bdk` | the native libsecp256k1 signature backend (build tag `bdk`, cgo) |
| `test-nocgo` | build and test with `CGO_ENABLED=0` (the pure-Go backend) |
| `fuzz` | every Fuzz target for `FUZZTIME` each (default 30s) |
| `golden` | rewrite the goldens; a diff is a protocol change |
| `docker-build`, `docker-smoke` | build the image offline; run the simulation in it |

## Documentation

- [Architecture](docs/architecture.md): modes, stations, the lane, the channel lifecycle, metering and reconciliation, settlement, enforcement, the agent, the lab chain, the seams, the package map and the open owner questions
- [Configuration](docs/configuration.md): every flag of every command, the contract and rate-schedule file formats
- [Examples](docs/examples.md): runnable loopback walkthroughs, the bgateway seam test and the container
- [Protocol](docs/protocol.md): DESIGN.md section by section, and every place the proof of concept simplifies or reads it
- [Seams](docs/seams.md): the commercial seams (named, not built) and the integration seams (built)
- [Golden files](testdata/README.md): the frozen fixtures

## Dependencies

bflow depends on go-sdk v1.5.2 exactly, and on the portfolio library
[bcommon](https://github.com/lightwebinc/bcommon) v0.1.0 for what it shares
with the other applications: the RFC 6962 roots (`commit`), the
anyone-counterparty derivation (`pushdrop`) and the SPV verdict (`verify`).
Every externally supplied public key passes `keys.ParsePubKey` (a strict
gate on decred's secp256k1) before go-sdk or bcommon sees it. The native signature backend is GoBDK's libsecp256k1 through
go-sdk's `transaction/bdk`, compiled in only with `-tags bdk` and cgo.

## License

Apache License 2.0; see [LICENSE](LICENSE). The container image carries it,
and the licence texts of the modules its static binaries link, under
`/usr/share/doc/bflow/`.
