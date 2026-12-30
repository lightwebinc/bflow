# Golden files

Every value here is a lab value. Keys come from `keys.LabKey` (deterministic,
never for value); rates, caps, thresholds and terms in fixtures are
labeled examples, not commercial terms.

| Path | What | Written by |
| --- | --- | --- |
| `canon/vectors.json` | canonical JSON: inputs and their canonical forms, and inputs the strict parser refuses, by error | hand |
| `keys/derivation.json` | the BRC-42 key ids of the `[2, "metered channel"]` protocol (settlement `<channel_id> <seq>`, `close`, `fund`, `change`, `refund`, `credit-refund`, `credit-owed` and `lane`), each derived on both sides | `go test ./core/keys -update` |
| `contract/contract-v3.json`, `.sha256` | an example version 3 contract and its hash | `go test ./core/contract -update` |

These goldens pin the frozen parts of the Pay-Per-Flow wire format
([docs/protocol.md](../docs/protocol.md)): canonical JSON, the key-id
triples and the contract. A diff here is a protocol change: review it as
one. `make golden` rewrites them from the code.
