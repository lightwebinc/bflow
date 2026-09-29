// Package seam holds bflow's integration proofs against other projects'
// seams, run over loopback on the synthetic lab chain (docs/seams.md):
//
//   - bgateway: the bgw-router binary's usage tap (GET /v1/bflow/usage)
//     feeds a payee station and a verify-only agent, and the agent's
//     funded-state feed (GET /v1/funded) gates the router through its
//     "funded" policy rule. A publisher that stops paying is throttled,
//     then dropped, and forwarded again once it pays. The test runs the
//     router and publisher binaries built from bgateway and skips when
//     BGW_SEAM_BIN does not name a directory holding them.
//   - 1BSV bound mode: records in the exact shape shard-listener-1bsv
//     ships (a field-for-field mirror of its usageWire, checked against the
//     listener's source when that checkout is present) feed the UsageRecord
//     meter adapter through reconciled periods to a mined, SPV-verified
//     settlement whose usage root proves a listener leaf, with no change to
//     the listener.
//
// Nothing here imports another project: the seams are HTTP/JSON documents
// and record shapes. The package has no non-test code.
package seam
