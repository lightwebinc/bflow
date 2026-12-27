# rxmeter

A channel-mode consumer's own receive counter. It counts what reached the
consumer per contract period (aligned to the Unix epoch) and serves the
records on the usage tee wire that `bflow-payer -meter usage-tee:` reads.
It is never a copy of the edge's records.

| Way in | Counts |
|---|---|
| `cmd/bflow-rxmeter -proto udp` (datagram relay in front of the receiver, the default) | bytes and packets (datagrams), one aggregate: no txs, no classes |
| `cmd/bflow-rxmeter -proto tcp` (accept-and-forward byte relay, at most `-max-conns` at once, half-close honoured; `-idle <duration>` closes a connection with no bytes either way for that long and frees its slot, bytes already read forwarded first, a write stalled that long (a peer not reading) counts as idle too, counted in `bflow_rxmeter_idle_closed_total`; default 0 = never, so a quiet feed is not cut) | bytes from the edge only: counts `["bytes"]`, so `bflow-payer` refuses a contract that prices packets; the receiver's replies are relayed and not counted |
| this library, imported by the receiver (`Add`, `AddClass`) | bytes and packets by default; txs and classes when `Config.Counts` opts in (bytes is the one dimension always counted) and the receiver counts members |

The relay prices bytes. For tx or class pricing, import the library and
count members yourself.

Every tee response declares what the counter counts: `"counts"`, the relay
`["bytes","packets"]`, the library `Config.Counts` (default bytes and
packets; add txs and classes only when your software counts them). `bflow-payer` reads it before it reaches the payee
and stops, before any commitment, when the contract prices a dimension the
counter does not count (any ingress dimension included: a receive counter
never counts ingress). The check stays on every later read: a counter that
later declares less stalls the meter (its reads are refused).

## Relay flags (`bflow-rxmeter`)

| Flag | Default | Notes |
| --- | --- | --- |
| `-listen` | none, **required** | address the edge delivers to (`host:port`) |
| `-forward` | none, **required** | address of the real receiver (`host:port`) |
| `-consumer` | none, **required** | consumer id (the contract subject) |
| `-edge` | none, **required** | edge id |
| `-channel` | none | the consumer's contract `channel_id` (64 hex) |
| `-interval` | none, **required** | the contract's `interval_sec` as a duration (for example `5s`): whole seconds, at least one |
| `-proto` | `udp` | `udp` (datagram relay) or `tcp` (accept-and-forward byte relay) |
| `-tee` | `127.0.0.1:9710` | HTTP address of the usage tee and `/metrics` (loopback) |
| `-from` | none | source address or prefix that is counted and forwarded; repeatable (see Relay sources) |
| `-max-conns` | `64` | tcp: live connections at most; more are closed unread (`bflow_rxmeter_refused_total`) |
| `-idle` | `0` (never) | tcp: close a connection with no bytes either way for this long |
| `-grace` | twice `-interval` | how long the tee keeps serving after the shutdown flush |
| `-scale-bp` | `10000` | LAB ONLY: scale counted bytes in basis points, to reproduce a meter disagreement |

## Shutdown and crashes

`Flush` emits the open period as a final partial; the relay keeps the tee
serving for `-grace` (default twice the period) so the payer reads it. Records
live in memory only: a crash loses the records the payer has not yet polled.
The payer then pays for less than was received, so the payee is underpaid,
never overpaid; the payee's reconciliation flags the gap.

## Relay sources

When `-listen` is not loopback, `-from` (an address or prefix, repeatable) is
required. Datagrams (udp) or connections (tcp) from other sources are dropped,
not counted and not forwarded; a tcp connection whose receiver cannot be
reached is closed unread; `bflow_rxmeter_dropped_total` on the tee's `/metrics` counts them.
