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
