package station

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestCatchUpCommitsOnce: a payer that falls many periods behind (stopped,
// then restarted) reconciles them in one pass and signs one commitment
// after the catch-up. A commitment per period would re-issue summaries the
// payee has already moved past (summary_mismatch).
func TestCatchUpCommitsOnce(t *testing.T) {
	t.Parallel()
	catchUp(t, false)
}

// TestStepMidCatchUp: payer steps landing while the payee's summaries are
// still arriving sign nothing the payee refuses.
func TestStepMidCatchUp(t *testing.T) {
	t.Parallel()
	catchUp(t, true)
}

func catchUp(t *testing.T, midSteps bool) {
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	c := r.payer.Contract()
	r.link.Close() // the payer is away: it meters and closes periods offline
	for n := uint64(2); n <= 9; n++ {
		ps, pe, _ := summary.PeriodBounds(c, n)
		for _, side := range []struct {
			name string
			st   *Station
		}{{"payee", r.payee()}, {"payer", r.payer}} {
			r.cum[side.name] += 2_000_000
			w := &meter.UsageWire{ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: 2_000_000, BytesTotal: r.cum[side.name], Epoch: 1,
				RecordID: fmt.Sprintf("%s-%d", side.name, n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe)}
			rd, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
			if err != nil || !ok {
				t.Fatalf("map: %v", err)
			}
			if _, err := side.st.Ingest(rd); err != nil {
				t.Fatal(err)
			}
		}
		r.clock.Set(pe.Add(3 * time.Second))
		r.sv.Step(r.ctx)
		r.payer.Step(r.ctx)
	}
	before := r.payer.Info().BestSeq
	var err error
	if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.link.Close)
	if midSteps {
		r.sv.Step(r.ctx)
		for i := 0; i < stepBehindHold; i++ {
			r.payer.Step(r.ctx) // the payee's summaries are in flight
		}
		r.quiesce()
	}
	r.step()
	r.step()
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != 9 || qi.Reconciled != 9 {
		t.Fatalf("reconciled payer %d payee %d", pi.Reconciled, qi.Reconciled)
	}
	for _, e := range r.payer.Events() {
		if e.Kind == "commitment_refused" || strings.Contains(e.Detail, "summary_mismatch") {
			t.Errorf("payer: %s %s", e.Kind, e.Detail)
		}
	}
	if n := qi.Results[channel.ErrSummary.Error()]; n != 0 {
		t.Errorf("payee refused %d commitments: %v", n, qi.Results)
	}
	if pi.BestSeq != before+1 {
		t.Errorf("best seq %d -> %d, want one commitment after catch-up", before, pi.BestSeq)
	}
}

// commitWhys counts the payer's signed commitments by their reason.
func commitWhys(st *Station) map[string]int {
	out := map[string]int{}
	for _, e := range st.Events() {
		if e.Kind != "commitment" {
			continue
		}
		i := strings.LastIndex(e.Detail, ", ")
		out[strings.TrimSuffix(e.Detail[i+2:], ")")]++
	}
	return out
}

// TestOrdinaryCommitPerPeriod: in step, each reconciled period signs one
// commitment and none is refused.
func TestOrdinaryCommitPerPeriod(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for n := uint64(1); n <= 5; n++ {
		before := r.payer.Info().BestSeq
		r.period(n, 2_000_000, 10_000)
		if got := r.payer.Info().BestSeq; got != before+1 {
			t.Errorf("period %d: best seq %d -> %d", n, before, got)
		}
	}
	if w := commitWhys(r.payer); w["reconciled"] != 5 {
		t.Errorf("commitments by reason %v", w)
	}
	for _, e := range r.payer.Events() {
		if e.Kind == "commitment_refused" {
			t.Errorf("%s", e.Detail)
		}
	}
}

// TestStepHoldsWhileBehind: a step while behind holds its commitment for
// stepBehindHold steps, then commits anyway; caught up, it resets.
func TestStepHoldsWhileBehind(t *testing.T) {
	s := &Station{}
	if !s.stepGate(false, true) {
		t.Fatal("not behind: held")
	}
	for i := 0; i < 5; i++ {
		if s.stepGate(true, false) || s.behindSteps != 0 {
			t.Fatalf("offline step %d: committed or counted (%d)", i, s.behindSteps)
		}
	}
	for i := 1; i <= stepBehindHold; i++ {
		if s.stepGate(true, true) {
			t.Fatalf("behind step %d committed", i)
		}
	}
	if !s.stepGate(true, true) {
		t.Fatal("behind past the hold: still held (stall)")
	}
	if !s.stepGate(false, true) || s.behindSteps != 0 {
		t.Fatal("caught up: not reset")
	}
	if s.stepGate(true, true) {
		t.Fatal("hold did not restart after catching up")
	}
	s.behindSteps = stepBehindHold
	s.attachLocked(nil)
	s.attachLocked(&lane.Conn{})
	if s.behindSteps != 0 {
		t.Fatal("a new link did not zero the hold")
	}
}

// TestBoundedCatchUp: a station whose window opened long before it steps
// closes at most Policy.CatchUpPeriods periods a step, so its handlers run
// between steps mid-catch-up, and in the end it has closed every period
// exactly once and in order, on both sides, with the same money as two
// stations that stepped through every period live: the same reconciled
// summaries and the same floor (what is owed), the best commitment at or
// above it. Mid catch-up nothing is
// committed on a reconcile or a step, after it at most once, and a restart
// from the state files resumes where it stopped.
//
// Unbounded (the whole catch-up in one step) the run never reconciles: the
// peer's summaries more than meter.DefaultMaxAhead+4 periods ahead of this
// side's last reconciled one are refused and not sent again while the lane
// stays up, which is why the bound is that small.
func TestBoundedCatchUp(t *testing.T) {
	t.Parallel()
	const total = 40
	type outcome struct {
		cum, qcum, floor, qfloor uint64
		paced                    int
		last                     [2][32]byte
	}
	run := func(limit int, live bool) outcome {
		r := newRig(t, nil)
		r.pcfg.Policy.CatchUpPeriods, r.qcfg.Policy.CatchUpPeriods = limit, limit
		r.start()
		r.period(1, 2_000_000, 10_000)
		r.period(2, 3_000_000, 9_990)
		// Period 3's traffic is metered, then the stations stop stepping
		// until period total has long ended (or, live, step each period).
		c := r.payer.Contract()
		ps, pe, _ := summary.PeriodBounds(c, 3)
		for _, side := range []struct {
			name string
			st   *Station
		}{{"payee", r.payee()}, {"payer", r.payer}} {
			r.cum[side.name] += 1_500_000
			w := &meter.UsageWire{ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: 1_500_000, BytesTotal: r.cum[side.name], Epoch: 1,
				RecordID: fmt.Sprintf("%s-3", side.name), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
				Classes: map[string]meter.ClassVolume{"tx": {Bytes: 1_500_000}}}
			rd, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
			if err != nil || !ok {
				t.Fatalf("map: %v", err)
			}
			if _, err := side.st.Ingest(rd); err != nil {
				t.Fatal(err)
			}
		}
		w0 := commitWhys(r.payer)
		paced := func() int {
			w := commitWhys(r.payer)
			return w["reconciled"] + w["step"] - w0["reconciled"] - w0["step"]
		}
		if live {
			for n := uint64(3); n <= total; n++ {
				_, end, _ := summary.PeriodBounds(c, n)
				r.clock.Set(end.Add(3 * time.Second))
				r.step()
			}
		}
		_, end, _ := summary.PeriodBounds(c, total)
		r.clock.Set(end.Add(3 * time.Second))
		for i := 0; !live; i++ {
			if i > 4*total {
				t.Fatalf("limit %d: no catch-up in %d steps: payer %+v", limit, i, r.payer.Info())
			}
			pb, qb := r.payer.Info().MeterClosed, r.payee().Info().MeterClosed
			r.sv.Step(r.ctx)
			r.quiesce()
			// Handlers while the payer steps: Info takes the station's lock.
			done := make(chan struct{})
			var slow time.Duration
			go func() {
				defer close(done)
				for k := 0; k < 3; k++ {
					t0 := time.Now()
					_ = r.payer.Info()
					slow = max(slow, time.Since(t0))
				}
			}()
			r.payer.Step(r.ctx)
			<-done
			// The payee's lane handlers take in the payer's summaries.
			r.quiesce()
			pi, qi := r.payer.Info(), r.payee().Info()
			if pi.MeterClosed-pb > uint64(limit) || qi.MeterClosed-qb > uint64(limit) {
				t.Fatalf("step %d closed %d (payer) %d (payee) periods, at most %d", i, pi.MeterClosed-pb, qi.MeterClosed-qb, limit)
			}
			if slow > 10*time.Second {
				t.Fatalf("a handler waited %s mid-catch-up", slow)
			}
			if i == 0 && pi.MeterClosed >= total {
				t.Fatalf("one step caught up: %+v", pi)
			}
			if pi.MeterClosed < total && paced() != 0 {
				t.Fatalf("committed mid-catch-up at period %d: %v -> %v", pi.MeterClosed, w0, commitWhys(r.payer))
			}
			if pi.Reconciled == total && qi.Reconciled == total {
				break
			}
		}
		r.step()
		pi, qi := r.payer.Info(), r.payee().Info()
		for name, st := range map[string]*Station{"payer": r.payer, "payee": r.payee()} {
			var seen []uint64
			for _, e := range st.Events() {
				var n uint64
				if e.Kind == "meter_summary" {
					if _, err := fmt.Sscanf(e.Detail, "period %d closed", &n); err == nil {
						seen = append(seen, n)
					}
				}
			}
			// Periods 1 and 2 were closed before; the events kept are the
			// last maxEvents.
			if len(seen) < total-2 || seen[len(seen)-1] != total {
				t.Fatalf("limit %d %s: closed %v, want 1..%d", limit, name, seen, total)
			}
			for i := 1; i < len(seen); i++ {
				if seen[i] != seen[i-1]+1 {
					t.Fatalf("limit %d %s: closed out of order or twice: %v", limit, name, seen)
				}
			}
		}
		if pi.MeterClosed != total || qi.MeterClosed != total || pi.Reconciled != total || qi.Reconciled != total || pi.BestCum != qi.BestCum {
			t.Fatalf("limit %d: payer %+v payee %+v", limit, pi, qi)
		}
		for _, e := range r.payer.Events() {
			if e.Kind == "commitment_refused" || strings.Contains(e.Detail, "summary_mismatch") {
				t.Errorf("limit %d payer: %s %s", limit, e.Kind, e.Detail)
			}
		}
		if pi.BestCum < pi.Floor {
			t.Fatalf("limit %d: best commitment %d below the floor %d", limit, pi.BestCum, pi.Floor)
		}
		out := outcome{cum: pi.BestCum, qcum: qi.BestCum, floor: pi.Floor, qfloor: qi.Floor, paced: paced()}
		for i, n := range []uint64{total - 1, total} {
			ph, ok := r.payer.Reconciled(n)
			qh, ok2 := r.payee().Reconciled(n)
			if !ok || !ok2 || ph != qh {
				t.Fatalf("limit %d period %d: reconciled %v %v, sides agree %v", limit, n, ok, ok2, ph == qh)
			}
			out.last[i] = ph
		}
		// The saves are consistent: both restart where they stopped.
		r.link.Close()
		r.sv.Close()
		var err error
		if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
			t.Fatal(err)
		}
		r.start()
		pa, qa := r.payer.Info(), r.payee().Info()
		if pa.MeterClosed != total || pa.Reconciled != total || pa.BestCum != pi.BestCum || pa.BestSeq != pi.BestSeq ||
			qa.MeterClosed != total || qa.Reconciled != total || qa.BestCum != qi.BestCum {
			t.Fatalf("limit %d resume: payer %+v -> %+v, payee %+v -> %+v", limit, pi, pa, qi, qa)
		}
		return out
	}
	bounded := run(5, false)
	if bounded.paced > 1 {
		t.Fatalf("%d reconciled or step commitments after the catch-up, want at most one", bounded.paced)
	}
	def := run(DefaultCatchUpPeriods, false)
	live := run(DefaultCatchUpPeriods, true)
	// What is owed (the floor, from the reconciled summaries) is the live
	// run's; the best commitment above it is the floor plus headroom sized
	// on the spend estimate when it was signed, so it is compared between
	// the two catch-ups only.
	for name, o := range map[string]outcome{"bound 5": bounded, "default bound": def} {
		if o.floor != live.floor || o.qfloor != live.qfloor || o.last != live.last {
			t.Fatalf("%s: %+v, live %+v", name, o, live)
		}
	}
	if bounded.cum != def.cum || bounded.qcum != def.qcum {
		t.Fatalf("bound 5 %+v, default bound %+v", bounded, def)
	}
}
