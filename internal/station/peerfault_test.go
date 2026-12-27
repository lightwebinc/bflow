package station

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/reconcile"
)

var (
	faultDelta = reconcile.Fault{Index: -1, Party: reconcile.Payee, Reason: "declared units_delta is not the sum of its leaves; no proofs from this party"}
	faultOrder = reconcile.Fault{Index: -1, Party: reconcile.Payee, Reason: "leaves are not in tree order; no proofs from this party"}
	faultOwn   = reconcile.Fault{Index: -1, Party: reconcile.Payer, Reason: "declared roots do not match its valid leaves; no proofs from this party"}
)

// TestPeerFaultsSaidOnce: a peer fault class is logged once while it
// repeats, a new class is logged too, and the station's own faults are
// not the peer's.
func TestPeerFaultsSaidOnce(t *testing.T) {
	s := &Station{role: contract.RolePayer}
	for n := uint64(1); n <= 5; n++ {
		fs := []reconcile.Fault{faultDelta, faultOwn}
		if n == 3 {
			fs = append(fs, faultOrder)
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
	q := &Station{role: contract.RolePayee}
	q.notePeerFaultsLocked(&reconcile.Result{Period: 1, Faults: []reconcile.Fault{faultDelta, faultOwn}})
	if countEvents(q, "peer_fault", "declared roots") != 1 || countEvents(q, "peer_fault", "units_delta") != 0 {
		t.Fatalf("payee events %v", q.Events())
	}
}

// TestPeerFaultClearsAndReturns: a fault absent for a period is forgotten,
// so it is said again when it returns.
func TestPeerFaultClearsAndReturns(t *testing.T) {
	s := &Station{role: contract.RolePayer}
	for n, fs := range [][]reconcile.Fault{{faultDelta}, {faultDelta}, nil, {faultDelta}, {faultDelta}} {
		s.notePeerFaultsLocked(&reconcile.Result{Period: uint64(n + 1), Faults: fs})
	}
	if got := countEvents(s, "peer_fault", "units_delta"); got != 2 {
		t.Fatalf("a fault that cleared and returned said %d times, want 2", got)
	}
}

// TestPeerFaultsBounded: 1,024 differently bad leaves a period, each
// reason quoting peer text, over several periods, keep a bounded number of
// entries and log lines.
func TestPeerFaultsBounded(t *testing.T) {
	s := &Station{role: contract.RolePayer}
	for n := uint64(1); n <= 4; n++ {
		var fs []reconcile.Fault
		for i := 0; i < 1024; i++ {
			fs = append(fs, reconcile.Fault{Index: i, Party: reconcile.Payee,
				Reason: fmt.Sprintf("leaf: class %q is not valid", fmt.Sprintf("x%d-%d-%s", n, i, strings.Repeat("z", 500)))})
		}
		fs = append(fs, reconcile.Fault{Index: -1, Party: reconcile.Payee, Reason: fmt.Sprintf("seq %d, reconciling period %d", n+7, n)})
		s.notePeerFaultsLocked(&reconcile.Result{Period: n, Faults: fs})
	}
	if len(s.said) > 2 {
		t.Fatalf("%d said entries", len(s.said))
	}
	if got := countEvents(s, "peer_fault", ""); got != 2 {
		t.Fatalf("%d peer_fault events, want 2", got)
	}
	for _, e := range s.Events() {
		if len(e.Detail) > maxFaultDetail+200 {
			t.Fatalf("event of %d bytes", len(e.Detail))
		}
	}
}
