// Package seam holds bflow's integration proofs against other projects'
// extension points, run over loopback on the local test chain (docs/seams.md):
//
//   - bgateway: the bgw-router binary's usage tap (GET /v1/bflow/usage)
//     feeds a payee station and a verify-only agent, and the agent's
//     funded-state feed (GET /v1/funded) gates the router through its
//     "funded" policy rule: by the feed's publishers member, or, with the
//     publisher's channel registered in the rule, by the router's door on
//     the channel's own entry. A publisher that stops paying is throttled
//     (slowed), then dropped (stopped), and forwarded again once it pays.
//     The tests run the router and publisher binaries built from bgateway
//     and skip unless BGW_SEAM_BIN names a directory holding them and
//     BGW_SEAM_HOME a bgw-pub home with a proven sheet (its identity key is
//     the channel's payer key; its stamps are spent).
//   - 1BSV bound mode: records in the exact shape the 1BSV listener
//     ships (a field-for-field mirror of its usage record, checked against
//     the listener's source when BFLOW_LISTENER_DIR names a checkout) feed the UsageRecord
//     meter adapter through reconciled periods to a mined, SPV-verified
//     settlement whose usage root proves a listener leaf, with no change to
//     the listener.
//
// Nothing here imports another project: the seams are HTTP/JSON documents
// and record shapes. The package has no non-test code.
package seam
