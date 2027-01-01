package station

import (
	"fmt"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
)

// TestDisputeWindowNeedsDepth: the payee records a settlement when it
// broadcasts it; a settlement broadcast and not mined opens no dispute
// window, and is not marked at depth. Once the chain has it at the
// confirmation depth the payee marks it (DepthAt) at its next step, and
// the window of each period it pays for opens then.
func TestDisputeWindowNeedsDepth(t *testing.T) {
	t.Parallel()
	r := newRig(t, func(c *contract.Contract) { c.Enforcement.DisputeWindowSec = 600 })
	r.start()
	var n uint64
	r.run(&n, func() bool { return len(r.payee().Info().Settlements) >= 1 })
	q := r.payee()
	q.mu.Lock()
	mined := q.snap.Settlements[0]
	// As the payee holds a settlement just broadcast: not at depth.
	q.snap.Settlements[0].DepthAt, q.snap.Settlements[0].Verified = "", false
	// And one broadcast that the chain never took, for a later period.
	fake := "11"
	if mined.Txid[:2] == fake {
		fake = "22" // never the mined transaction itself
	}
	q.snap.Settlements = append(q.snap.Settlements, Settlement{
		Leg: mined.Leg + 1, Seq: 1, Txid: fake + mined.Txid[2:], Period: mined.Period + 2, At: fmtTime(r.clock.Now()),
	})
	now := r.clock.Now()
	early := ""
	for _, p := range []uint64{mined.Period, mined.Period + 2} {
		if at, opened := q.disputeWindowLocked(p, now); opened || !at.Equal(q.c.End()) {
			early = fmt.Sprintf("period %d: a settlement broadcast and not at depth opened its window at %s", p, at)
		}
	}
	q.mu.Unlock()
	if early != "" {
		t.Fatal(early)
	}
	r.sv.Step(r.ctx)
	q.mu.Lock()
	got, unmined := q.snap.Settlements[0], q.snap.Settlements[len(q.snap.Settlements)-1]
	at, opened := q.disputeWindowLocked(mined.Period, r.clock.Now())
	end := q.c.End()
	q.mu.Unlock()
	if got.DepthAt == "" || !got.Verified {
		t.Fatalf("a settlement at depth was not marked: %+v", got)
	}
	if unmined.DepthAt != "" || unmined.Verified {
		t.Fatalf("a settlement not on chain was marked at depth: %+v", unmined)
	}
	if !opened || at.Equal(end) {
		t.Fatalf("period %d: at depth, window at %s, opened %v", mined.Period, at, opened)
	}
	if !sawEvent(q, "settlement_verified", "dispute windows") {
		t.Fatalf("no settlement_verified event: %+v", q.Events())
	}
}
