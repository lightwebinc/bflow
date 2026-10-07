# Golden files

Every value here is a lab value. Keys come from `keys.LabKey` (deterministic,
never for value); rates, caps, thresholds and terms in fixtures are
labeled examples, not commercial terms.

| Path | What | Written by |
| --- | --- | --- |
| `canon/vectors.json` | canonical JSON: inputs and their canonical forms, and refusals by error (design 3.1) | hand |
| `keys/derivation.json` | every key id of design 3.8 and the close key id `<channel_id> close` (design decision F9), derived on both sides | `go test ./core/keys -update` |
| `contract/contract-v3.json`, `.sha256` | an example version 3 contract and its hash (design 3.2) | `go test ./core/contract -update` |

Goldens pin frozen items (design section 10; "design N.N" citations are
explained in [docs/protocol.md](../docs/protocol.md)). A diff here is a protocol
change: review it as one.
