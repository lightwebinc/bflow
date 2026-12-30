# rxmeter

The payer's own meter for a channel-mode consumer. Pay-Per-Flow settles what
two independent meters agree on, so the consumer counts what it received
itself and never copies the edge's records. `rxmeter` counts what reached
the consumer per contract period (aligned to the Unix epoch) and serves the
records on the usage tee wire (`GET /v1/usage/tee`) that
`bflow-payer -meter usage-tee:` reads.

There are three ways to use it:

| Way in | Counts |
| --- | --- |
| `bflow-rxmeter -proto udp` (the default): a datagram relay in front of the receiver | bytes and packets (one datagram is one packet), as one aggregate: no txs, no classes |
| `bflow-rxmeter -proto tcp`: an accept-and-forward byte relay | bytes from the edge only (`["bytes"]`), so `bflow-payer` refuses a contract that prices packets. The receiver's replies are relayed, not counted |
| this library, imported by the receiver (`Add`, `AddClass`) | bytes and packets by default. Txs and classes only when `Config.Counts` opts in and the receiver counts them. Bytes are always counted |

The relay prices bytes. For tx or class pricing, import the library and
count members yourself.

Every tee response declares what the counter counts (`"counts"`).
`bflow-payer` reads it before it reaches the payee and stops, before any
commitment, when the contract prices a dimension the counter does not count.
Ingress dimensions are always refused: a receive counter never counts
ingress. The check repeats on every read, so a counter that later declares
less stalls the meter (its reads are refused).

## Example

```sh
bin/bflow-rxmeter -listen 127.0.0.1:19700 -forward 127.0.0.1:19701 \
    -consumer cu_example -edge edge-1 -interval 5s
curl -s http://127.0.0.1:9710/v1/usage/tee
```

```json
{"usage":[{"consumer_id":"cu_example","edge_id":"edge-1","bytes":1000,"packets":10,"txs":0,"bytes_total":1000,...,"interval_sec":5,"seq":1}],"cursor":1,"generation":...,"counts":["bytes","packets"]}
```

The payer then reads it with
`-meter usage-tee:http://127.0.0.1:9710/v1/usage/tee:edge-1`.

## Relay flags (`bflow-rxmeter`)

| Flag | Default | Notes |
| --- | --- | --- |
| `-listen` | none, **required** | address the edge delivers to (`host:port`) |
| `-forward` | none, **required** | address of the real receiver (`host:port`) |
| `-consumer` | none, **required** | consumer id (the contract subject) |
| `-edge` | none, **required** | edge id |
| `-interval` | none, **required** | the contract's `interval_sec` as a duration (for example `5s`): whole seconds, at least one |
| `-channel` | none | the consumer's contract `channel_id` (64 hex) |
| `-proto` | `udp` | `udp` (datagram relay) or `tcp` (accept-and-forward byte relay) |
| `-tee` | `127.0.0.1:9710` | HTTP address of the usage tee, `/healthz` and `/metrics` (loopback) |
| `-from` | none | source address or prefix that is counted and forwarded; repeatable (see [Relay sources](#relay-sources)) |
| `-max-conns` | `64` | tcp: live connections at most; more are closed unread (`bflow_rxmeter_refused_total`) |
| `-idle` | `0` (never) | tcp: close a connection with no bytes either way for this long and free its slot. Bytes already read are forwarded first; a write stalled that long (a peer not reading) counts as idle too (`bflow_rxmeter_idle_closed_total`). The default never closes, so a quiet feed is not cut |
| `-grace` | twice `-interval` | how long the tee keeps serving after the shutdown flush |
| `-scale-bp` | `10000` | LAB ONLY: scale counted bytes in basis points, to reproduce a meter disagreement |

## Shutdown and crashes

On shutdown the open period is flushed as a final partial record, and the
tee keeps serving for `-grace` so the payer reads it. Records live in memory
only: a crash loses the records the payer has not yet read. The payer then
pays for less than was received, so the payee is underpaid, never
overpaid, and the payee's reconciliation flags the gap.

## Relay sources

When `-listen` is not loopback, `-from` is required. Datagrams (udp) or
connections (tcp) from other sources are dropped, neither counted nor
forwarded, and counted in `bflow_rxmeter_dropped_total` on `/metrics`. A tcp
connection whose receiver cannot be reached is closed unread and counted in
`bflow_rxmeter_forward_errors_total`.
