# rxmeter

The payer's own meter for a channel-mode consumer. Pay-Per-Flow settles
what two independent meters agree on. So the consumer counts what it
received itself, and never copies the edge's records.

`rxmeter` counts what reached the consumer in each contract period, aligned
to the Unix epoch. It serves the records on the usage tee wire
(`GET /v1/usage/tee`), which `bflow-payer -meter usage-tee:` reads.

There are three ways to use it:

| Way in | Counts |
| --- | --- |
| `bflow-rxmeter -proto udp` (default): a datagram relay in front of the receiver | bytes and packets, as one aggregate; one datagram is one packet; no txs, no classes |
| `bflow-rxmeter -proto tcp`: an accept-and-forward byte relay | bytes from the edge only (`["bytes"]`) |
| this library, imported by the receiver (`Add`, `AddClass`) | bytes and packets by default; txs and classes when `Config.Counts` opts in |

- With `-proto tcp`, `bflow-payer` refuses a contract that prices packets.
  The receiver's replies are relayed, not counted.
- The library always counts bytes. It counts txs and classes only when
  `Config.Counts` opts in and the receiver counts them.
- For tx or class pricing, import the library and count members yourself.

Every tee response declares what the counter counts (`"counts"`).
`bflow-payer` reads it before it contacts the payee. If the contract prices
something the counter does not count, the payer stops before any
commitment. Ingress dimensions are always refused, since a receive counter
never counts ingress. The check repeats on every read. A counter that later
declares less stalls the meter, because its reads are refused.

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
| `-interval` | none, **required** | the contract's `interval_sec` as a duration, for example `5s`; whole seconds, at least one |
| `-channel` | none | the consumer's contract `channel_id` (64 hex) |
| `-proto` | `udp` | `udp` (datagram relay) or `tcp` (accept-and-forward byte relay) |
| `-tee` | `127.0.0.1:9710` | loopback HTTP address of the usage tee, `/healthz` and `/metrics` |
| `-from` | none | a source address or prefix to count and forward; repeatable ([Relay sources](#relay-sources)) |
| `-max-conns` | `64` | tcp: the most live connections; more are closed unread |
| `-idle` | `0` (never) | tcp: close a connection idle this long and free its slot |
| `-grace` | twice `-interval` | how long the tee keeps serving after the shutdown flush |
| `-scale-bp` | `10000` | for tests: scale counted bytes in basis points, to reproduce a meter disagreement |

- Connections over `-max-conns` count in `bflow_rxmeter_refused_total`.
- `-idle` means no bytes in either direction. Bytes already read are
  forwarded first. A write stalled that long, by a peer not reading, also
  counts as idle. Idle closes count in `bflow_rxmeter_idle_closed_total`.
  The default never closes, so a quiet feed is not cut.

## Metrics

`GET /metrics` on the `-tee` address. All are counters.

| Metric | Counts |
| --- | --- |
| `bflow_rxmeter_forwarded_total` | datagrams (udp) or reads (tcp) counted and forwarded |
| `bflow_rxmeter_dropped_total` | datagrams (udp) or connections (tcp) from sources outside `-from`, dropped and not counted |
| `bflow_rxmeter_forward_errors_total` | forwards that failed (udp: datagrams already counted; tcp: dials or writes) |
| `bflow_rxmeter_connections_total` | connections relayed (tcp) |
| `bflow_rxmeter_refused_total` | connections closed unread at `-max-conns` (tcp) |
| `bflow_rxmeter_idle_closed_total` | connections closed by `-idle` (tcp) |

## Shutdown and crashes

On shutdown, the open period is flushed as a final partial record. The tee
keeps serving for `-grace` so the payer can read it.

Records live in memory only. A crash loses the records the payer has not
yet read. The payer then pays for less than was received. So the payee is
underpaid, never overpaid, and the payee's reconciliation flags the gap.

## Relay sources

When `-listen` is not loopback, `-from` is required. Datagrams (udp) or
connections (tcp) from other sources are dropped. They are not counted or
forwarded, and they show in `bflow_rxmeter_dropped_total` on `/metrics`.

A tcp connection whose receiver cannot be reached is closed unread. It
shows in `bflow_rxmeter_forward_errors_total`.
