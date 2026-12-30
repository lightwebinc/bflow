# Golden files

These files pin the fixed parts of the Pay-Per-Flow wire format
([docs/protocol.md](../docs/protocol.md)): canonical JSON, the key-id
triples and the contract.

| Path | What | Written by |
| --- | --- | --- |
| `canon/vectors.json` | canonical JSON: inputs and their canonical forms, and inputs the strict parser refuses, by error | hand |
| `keys/derivation.json` | the BRC-42 key ids of the `[2, "metered channel"]` protocol (settlement `<channel_id> <seq>`, `close`, `fund`, `change`, `refund`, `credit-refund`, `credit-owed` and `lane`), each derived on both sides | `go test ./core/keys -update` |
| `contract/contract-v3.json`, `.sha256` | an example version 3 contract and its hash | `go test ./core/contract -update` |

- Keys come from `keys.LabKey`. They are deterministic test keys: never use
  them for value.
- Rates, caps, thresholds and terms are examples, not commercial terms.
- A diff here is a protocol change. Review it as one.
- `make golden` rewrites the files from the code.

## Specification vectors

| Path | What | Source |
| --- | --- | --- |
| `vectors/d-contract-v4.json` | BRC-287 version 4 contracts and their hashes, and contracts a reader refuses | the BRC-287 specification's test vectors, copied unchanged |
| `vectors/d-contract-v5.json` | BRC-287 version 5 contracts (agreement documents and party limits), their hashes, two agreement documents with their bytes, and contracts a reader refuses | the BRC-287 specification's test vectors, copied unchanged |

`go test ./core/contract` runs every one. Copy a newer set over these
files unchanged; never edit them here.
