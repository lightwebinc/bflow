// Package settle is bflow's settlement layer: the commitment token and its
// MCH payload (docs/protocol.md "Transaction structure"), the settlement
// triggers with jitter (docs/protocol.md "Triggers"), the SPV wrapper that
// refuses a nil tracker and checks confirmation depth, the sovereign net
// settlement (docs/protocol.md "Net settlement (sovereign)"), and the
// Broadcaster seam over the lab chain.
//
// Proof of concept. Where the PoC reads or simplifies the Pay-Per-Flow
// protocol it says so at the point of use:
//
//   - the payload is 104 bytes, the protocol's field list;
//   - the triggers draw jitter from an injected source (Rand) so tests are
//     deterministic; production draws from crypto/rand (CryptoRand), fresh
//     per leg; Benford value shaping of amounts and timing is a commercial
//     seam and is not built;
//   - the only Broadcasters are the lab chain in process and over loopback;
//     ARC and fabric-native broadcast are the commercial seam
//     (Broadcaster), not built here;
//   - net settlement is the protocol's primitive (summary, net payer's
//     transaction, recipient check); the PoC's sovereign lifecycle still runs
//     two prepay half-channels and does not wire net settlement into it.
package settle
