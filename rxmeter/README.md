# rxmeter

A channel-mode consumer's own receive counter. It counts what reached the
consumer per contract period (aligned to the Unix epoch) and serves the
records on the usage tee wire that `bflow-payer -meter usage-tee:` reads.
It is never a copy of the edge's records.

| Way in | Counts |
|---|---|
| `cmd/bflow-rxmeter` (UDP relay in front of the receiver) | bytes and packets, one aggregate: no txs, no classes |
| this library, imported by the receiver (`Add`, `AddClass`) | bytes and packets by default; txs and classes when `Config.Counts` opts in and the receiver counts members |

The relay prices bytes. For tx or class pricing, import the library and
count members yourself.

Every tee response declares what the counter counts: `"counts"`, the relay
`["bytes","packets"]`, the library `Config.Counts` (default bytes and
packets; add txs and classes only when your software counts them). `bflow-payer` reads it before it reaches the payee
and stops, before any commitment, when the contract prices a dimension the
counter does not count (any ingress dimension included: a receive counter
never counts ingress). The check stays on every later read: a counter that
later declares less stalls the meter (its reads are refused).

## Shutdown and crashes

`Flush` emits the open period as a final partial; the relay keeps the tee
serving for `-grace` (default twice the period) so the payer reads it. Records
live in memory only: a crash loses the records the payer has not yet polled.
The payer then pays for less than was received, so the payee is underpaid,
never overpaid; the payee's reconciliation flags the gap.

## Relay sources

When `-listen` is not loopback, `-from` (an address or prefix, repeatable) is
required. Datagrams from other sources are dropped, not counted and not
forwarded; `bflow_rxmeter_dropped_total` on the tee's `/metrics` counts them.
