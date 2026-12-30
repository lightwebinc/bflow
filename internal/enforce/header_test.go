package enforce

import (
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
)

// TestHeaderStale: a header source stale from a moment makes every control
// input stale from then, though the control input itself is refreshed;
// the stale_windows hold counts from that moment, then a funded subject is
// throttled; lifted, the next fresh evaluation decides again.
func TestHeaderStale(t *testing.T) {
	c := &clock{t0}
	tm := terms(contract.LapseDrop, "suspend")
	tm.StaleWindows = 1
	g := newGate(c, tm, nil)
	in := Inputs{BestSat: 5000, OwedSat: 1000}
	g.ControlSeen(c.add(time.Second))
	g.Evaluate(c.t, in)
	since := c.t.Add(-30 * time.Second)
	g.SetHeaderStale(since)
	g.ControlSeen(c.t)
	if st := g.Evaluate(c.t, in); !st.Stale || st.Action != ActionFunded {
		t.Fatalf("inside the hold: %+v", st)
	}
	g.ControlSeen(c.add(31 * time.Second))
	if st := g.Evaluate(c.t, in); st.Action != ActionThrottled || st.Reason != ReasonControlStale {
		t.Fatalf("one credit window after the headers went stale: %+v", st)
	}
	if st := g.Tick(c.add(time.Hour)); st.Action == ActionDropped {
		t.Fatalf("staleness dropped: %+v", st)
	}
	g.SetHeaderStale(time.Time{})
	g.ControlSeen(c.t)
	if st := g.Evaluate(c.t, in); st.Stale || st.Action != ActionFunded {
		t.Fatalf("lifted: %+v", st)
	}
	// A moment still ahead stales nothing yet.
	g.SetHeaderStale(c.t.Add(time.Minute))
	if st := g.Evaluate(c.t, in); st.Stale {
		t.Fatalf("not yet: %+v", st)
	}
}
