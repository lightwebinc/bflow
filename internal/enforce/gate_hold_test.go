package enforce

import (
	"testing"
	"time"
)

// TestGateHold: a held gate never shows funded, whatever the predicate says,
// keeps a worse state, and re-decides once the hold is lifted.
func TestGateHold(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	clock := func() time.Time { return now }
	g := NewGate(GateConfig{Channel: "c", Terms: Terms{Period: time.Minute}, Now: clock})
	paid := Inputs{BestSat: 1000, OwedSat: 10}
	if st := g.SetHold(now, ReasonNoMeter); st.Action != ActionThrottled || st.Reason != ReasonNoMeter {
		t.Fatalf("hold: %+v", st)
	}
	for i := 0; i < 3; i++ {
		now = now.Add(time.Second)
		if st := g.Evaluate(now, paid); st.Action != ActionThrottled || st.Reason != ReasonNoMeter {
			t.Fatalf("evaluate %d while held: %+v", i, st)
		}
		if st := g.Tick(now); st.Action != ActionThrottled {
			t.Fatalf("tick %d while held: %+v", i, st)
		}
	}
	since := g.Status().Since
	now = now.Add(time.Second)
	if g.Evaluate(now, paid).Since != since {
		t.Error("a held gate's since moves on every evaluation")
	}
	g.SetHold(now, "")
	now = now.Add(time.Second)
	if st := g.Evaluate(now, paid); st.Action != ActionFunded {
		t.Fatalf("lifted: %+v", st)
	}
	g.Close(now)
	if st := g.SetHold(now, ReasonNoMeter); st.Action != ActionDropped {
		t.Fatalf("closed then held: %+v", st)
	}
}
