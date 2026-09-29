// Package station runs the two sides of a pay-per-flow channel over the
// payment lane (pay-per-flow DESIGN "Modes & architecture"; bflow design 3.3
// to 3.15), and the verify-only edge agent of bound mode.
//
//   - A payer Station (NewPayer, Connect) proposes a contract, opens funding
//     legs (refund counter-signed before the funding is broadcast), meters
//     what it receives, reconciles with the payee, signs cumulative
//     commitments (the reconciled floor plus bounded headroom: payment
//     leads service), SPV-verifies every settlement, refunds a matured
//     unsettled leg, and closes.
//   - A payee Server (NewServer, Listen) accepts contracts and runs one
//     Station per channel: it counter-signs refunds, checks funding with SPV,
//     verifies commitments cheapest first, reconciles, gates service
//     (internal/enforce), fires jittered settlement triggers, rolls legs,
//     completes and broadcasts settlements, and serves the funded-state feed
//     and the tee.
//   - An Agent follows a payee's tee with public keys only (no private key,
//     no signer): bound mode's edge agent.
//   - Sovereign pairs a station's payer half and payee half for a
//     station-to-station link and computes the net SettlementSummary.
//
// Bound mode: payer = consumer or publisher, payee = operator or router.
// Sovereign mode: symmetric stations, each paying for the carriage it
// receives.
//
// Persistence: a station journals every mutating call it makes on the core
// packages and snapshots its own state in one JSON file, rewritten atomically
// after every step and message; Restore replays it (state.go).
//
// Proof of concept: policy numbers are labelled lab values; custody, value
// shaping, pricing, rating, HA and BRC-103 sessions are named seams
// (docs/seams.md). Everything binds to loopback; the only chain is the lab
// chain.
package station
