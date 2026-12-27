package station

import (
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/reconcile"
)

// TestPeerFaultsSaidOnce: a peer fault is logged once while it repeats,
// a new reason is logged too, and the station's own faults are not the
// peer's.
func TestPeerFaultsSaidOnce(t *testing.T) {
	s := &Station{role: contract.RolePayer}
	delta := reconcile.Fault{Index: -1, Party: reconcile.Payee, Reason: "declared units_delta is not the sum of its leaves; no proofs from this party"}
	order := reconcile.Fault{Index: -1, Party: reconcile.Payee, Reason: "leaves are not in tree order; no proofs from this party"}
	own := reconcile.Fault{Index: -1, Party: reconcile.Payer, Reason: "declared roots do not match its valid leaves; no proofs from this party"}
	for n := uint64(1); n <= 5; n++ {
		fs := []reconcile.Fault{delta, own}
		if n == 3 {
			fs = append(fs, order)
		}
		s.notePeerFaultsLocked(&reconcile.Result{Period: n, Faults: fs})
	}
	if got := countEvents(s, "peer_fault", "units_delta"); got != 1 {
		t.Fatalf("delta fault said %d times", got)
	}
	if got := countEvents(s, "peer_fault", "tree order"); got != 1 {
		t.Fatalf("order fault said %d times", got)
	}
	if got := countEvents(s, "peer_fault", "declared roots"); got != 0 {
		t.Fatalf("own fault said as the peer's %d times", got)
	}
	// The payee hears the payer's faults, not its own.
	q := &Station{role: contract.RolePayee}
	q.notePeerFaultsLocked(&reconcile.Result{Period: 1, Faults: []reconcile.Fault{delta, own}})
	if countEvents(q, "peer_fault", "declared roots") != 1 || countEvents(q, "peer_fault", "units_delta") != 0 {
		t.Fatalf("payee events %v", q.Events())
	}
}
