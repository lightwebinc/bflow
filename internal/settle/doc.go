// Package settle is bflow's settlement layer: the commitment token and its PPF payload
// (pay-per-flow DESIGN "Transaction structure", bflow design 3.10), the
// settlement triggers with jitter (DESIGN "Triggers", design 3.9), the SPV
// wrapper that refuses a nil tracker and checks confirmation depth (design
// 3.3), the sovereign net settlement (DESIGN "Net settlement"), and the
// Broadcaster seam over the lab chain.
//
// Proof of concept. Where the PoC reads or simplifies DESIGN it says so at
// the point of use:
//
//   - the payload is 104 bytes, DESIGN's field list (design 3.12 R4);
//   - the triggers draw jitter from an injected source (Rand) so tests are
//     deterministic; production draws from crypto/rand (CryptoRand), fresh
//     per leg; Benford value shaping of amounts and timing is a commercial
//     seam (design section 7) and is not built;
//   - the only Broadcasters are the lab chain in process and over loopback;
//     ARC and fabric-native broadcast are the commercial seam
//     (Broadcaster), not built here;
//   - net settlement is the DESIGN primitive (summary, net payer's
//     transaction, recipient check); the PoC's sovereign lifecycle still runs
//     two prepay half-channels (design 1.2, lever 8.2) and does not wire
//     net settlement into it.
//
// This package lives at internal/settle for this build step; design section
// 6 placed it at core/settle; it lives here.
package settle
