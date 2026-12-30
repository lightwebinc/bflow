# Quickstart

A Pay-Per-Flow channel end to end on one Linux or macOS machine, in about
five minutes: first the simulation, then a payee, a payer and a verify-only
agent as separate processes. Everything runs on loopback against bflow's
synthetic lab chain. Its coins come from the lab chain's faucet (faucet and
coinbase exist only on the synthetic lab chain, for development and tests),
so no real coin is involved.

You need Go 1.27 and `curl`. Run every command from a checkout of this
repository:

```sh
git clone https://github.com/lightwebinc/bflow
cd bflow
make build        # every command into bin/
```

Channel ids, keys, txids and times differ on every run.

## 1. The simulation

```sh
bin/bflow-sim
```

One process runs the lab chain, a payee, a payer, a verify-only agent and
the funded-state feed on a virtual clock: a bound channel, a channel whose
payee vanishes (the payer takes its refund), a channel settled by
cooperative re-anchor and then claimed and audited, and a sovereign link
settled by net transactions. It prints a table per period and checks 39
invariants:

```text
main channel 15d539ef2676e36c (bound mode, usage-v1, prepay; payer 02540319a515c4f9, payee 0289957849c4fe6d)
  ...
invariants
  ok   contract propose/reject/accept     first proposal rejected with a counter pinning the payee's schedule; counter accepted
  ok   refund counter-signed first        the payee's refund signature verified before the funding transaction was broadcast
  ...
RESULT: PASS (39 of 39 invariants held)
```

It exits non-zero if any invariant fails. `bin/bflow-sim -v` prints every
station event as it happens.

## 2. A channel between processes

The same code, one process per role. The contract uses the `flow5-v1` leaf
schema, whose synthetic meter needs no input: both sides meter the same
synthetic link from the same seed. Periods are 5 seconds long so the channel
settles and closes within a minute.

```sh
mkdir -p state

# The lab chain and its faucet, on 127.0.0.1:18332.
bin/bflow-sim chain 2> state/chain.log &

# The payee: payment lane on 127.0.0.1:9600, feed and tee on 127.0.0.1:9601.
bin/bflow-payee -lab-key payee -state-dir state/payee -meter flow5:link-a-b:7 \
    -settle-delay 2s -feed-file state/funded.json 2> state/payee.log &

# A contract proposal effective in 15 seconds; the payer starts at once,
# proposes, funds the first leg and closes after 45 seconds.
bin/bflow-sim contract -schema flow5-v1 -subject link-a-b -interval 5 -in 15s > state/proposal.json
bin/bflow-payer -lab-key payer -contract state/proposal.json -state state/payer.json \
    -meter flow5:link-a-b:7 -payee-settle-delay 2s -close-after 45s 2> state/payer.log &

# The verify-only agent, with public keys only; its feed on 127.0.0.1:9602.
CHANNEL=$(sed -n 's/.*"channel_id":"\([0-9a-f]*\)".*/\1/p' state/proposal.json)
PAYEE_KEY=$(sed -n 's/.*identity \([0-9a-f]*\),.*/\1/p' state/payee.log)
bin/bflow-agent -payee-key "$PAYEE_KEY" -channel "$CHANNEL" -chain 127.0.0.1:18332 \
    -meter flow5:link-a-b:7 -feed-file state/agent-funded.json 2> state/agent.log &
```

The payee counter-signs a refund, the payer funds the leg, and from then on
both sides send signed meter summaries and the payer signs a commitment
every period.

## 3. Watch it

While the channel runs, read the payee's gate and the agent's, which it
reached from the signed records alone:

```sh
curl -s http://127.0.0.1:9601/v1/funded?subject=link-a-b
curl -s http://127.0.0.1:9602/v1/funded?subject=link-a-b
```

```json
{"since":"...","state":"funded","subject":"link-a-b"}
```

Settlements appear in the payee's log as legs roll:

```sh
grep -E " settlement | close " state/payee.log
```

```text
... payee 51e92203 settlement           leg 1 settled by seq 1 (leg_roll): 10000 sat to the payee key, txid 0a331a90...
... payee 51e92203 close                channel closed: seq 0xFFFFFFFF paid 21 sat to the close key, txid 5545d6c6...
```

After 45 seconds the payer closes the channel and exits. The close pays the
settled floor, and the prepaid credit above it comes back to the payer in a
credit refund, which it checks on chain:

```sh
tail -3 state/payer.log
```

```text
... payer 51e92203 settlement_verified  leg 3 settled by seq 4294967295, txid 5545d6c6...: SPV verified to depth 1
... payer 51e92203 close                channel closed on-chain
bflow-payer: channel closed
```

The agent's feed now reads `closed`. Stop the rest:

```sh
kill -INT %1 %2 %4     # the chain, the payee and the agent
```

## Next

| To | Read |
| --- | --- |
| understand the protocol | [protocol.md](protocol.md) |
| read the whole feed, use your own rates, run the container, settle by re-anchor, claim and audit | [examples.md](examples.md) |
| run on a real chain with a BRC-100 wallet | [examples.md](examples.md) and [architecture.md](architecture.md#a-real-chain) |
| see every flag | [configuration.md](configuration.md) |
