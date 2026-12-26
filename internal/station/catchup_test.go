package station

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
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

// meterOn meters bytes of traffic in period n on both sides, unclosed.
func (r *rig) meterOn(n, bytes uint64) {
	r.t.Helper()
	c := r.payer.Contract()
	ps, pe, _ := summary.PeriodBounds(c, n)
	for _, side := range []struct {
		name string
		st   *Station
	}{{"payee", r.payee()}, {"payer", r.payer}} {
		r.cum[side.name] += bytes
		w := &meter.UsageWire{ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: bytes, BytesTotal: r.cum[side.name], Epoch: 1,
			RecordID: fmt.Sprintf("%s-%d", side.name, n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
			Classes: map[string]meter.ClassVolume{"tx": {Bytes: bytes}}}
		rd, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
		if err != nil || !ok {
			r.t.Fatalf("map: %v", err)
		}
		if _, err := side.st.Ingest(rd); err != nil {
			r.t.Fatal(err)
		}
	}
}

// at sets the clock just past period n's close.
func (r *rig) at(n uint64) {
	_, end, _ := summary.PeriodBounds(r.payer.Contract(), n)
	r.clock.Set(end.Add(3 * time.Second))
}

// gateFunded fails unless the payee's gate holds an honest payer funded.
func (r *rig) gateFunded(when string) {
	r.t.Helper()
	if g := r.payee().Info().Gate; g == nil || g.Action != enforce.ActionFunded {
		r.t.Fatalf("%s: the payee's gate is %+v", when, g)
	}
}

// closedSeq is the periods a station's events say it closed, in order.
func closedSeq(st *Station) []uint64 {
	var seen []uint64
	for _, e := range st.Events() {
		var n uint64
		if e.Kind == "meter_summary" {
			if _, err := fmt.Sscanf(e.Detail, "period %d closed", &n); err == nil {
				seen = append(seen, n)
			}
		}
	}
	return seen
}

// TestBoundedCatchUp: a station whose window opened long before it steps
// closes at most Policy.CatchUpPeriods periods a step, so its handlers run
// between steps mid-catch-up, and in the end it has closed every period
// exactly once and in order, on both sides, with the same money as two
// stations that stepped through every period live: the same reconciled
// summaries and the same floor (what is owed), the best commitment at or
// above it. Throughout, a catch-up far longer than the contract's
// lookahead, the payee's gate holds the honest payer funded; nothing is
// refused; a restart from the state files resumes where it stopped.
func TestBoundedCatchUp(t *testing.T) {
	t.Parallel()
	const total = 40
	type outcome struct {
		cum, qcum, floor, qfloor uint64
		last                     [2][32]byte
	}
	run := func(limit int, live bool) outcome {
		r := newRig(t, nil)
		r.pcfg.Policy.CatchUpPeriods, r.qcfg.Policy.CatchUpPeriods = limit, limit
		r.start()
		r.period(1, 2_000_000, 10_000)
		r.period(2, 3_000_000, 9_990)
		r.meterOn(3, 1_500_000)
		if live {
			for n := uint64(3); n <= total; n++ {
				r.at(n)
				r.step()
			}
		}
		r.at(total)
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
			r.quiesce()
			r.gateFunded(fmt.Sprintf("limit %d step %d", limit, i))
			pi, qi := r.payer.Info(), r.payee().Info()
			if pi.MeterClosed-pb > uint64(limit) || qi.MeterClosed-qb > uint64(limit) {
				t.Fatalf("step %d closed %d (payer) %d (payee) periods, at most %d", i, pi.MeterClosed-pb, qi.MeterClosed-qb, limit)
			}
			if slow > 10*time.Second {
				t.Fatalf("a handler waited %s mid-catch-up", slow)
			}
			if i == 0 && limit < total && pi.MeterClosed >= total {
				t.Fatalf("one step caught up: %+v", pi)
			}
			if pi.Reconciled == total && qi.Reconciled == total {
				break
			}
		}
		r.step()
		r.gateFunded(fmt.Sprintf("limit %d after", limit))
		pi, qi := r.payer.Info(), r.payee().Info()
		for name, st := range map[string]*Station{"payer": r.payer, "payee": r.payee()} {
			seen := closedSeq(st)
			if len(seen) != total || seen[0] != 1 || seen[len(seen)-1] != total {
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
		if pi.BestCum < pi.Floor {
			t.Fatalf("limit %d: best commitment %d below the floor %d", limit, pi.BestCum, pi.Floor)
		}
		for _, e := range r.payer.Events() {
			if e.Kind == "commitment_refused" || strings.Contains(e.Detail, "summary_mismatch") {
				t.Errorf("limit %d payer: %s %s", limit, e.Kind, e.Detail)
			}
		}
		out := outcome{cum: pi.BestCum, qcum: qi.BestCum, floor: pi.Floor, qfloor: qi.Floor}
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
	live := run(DefaultCatchUpPeriods, true)
	// What is owed (the floor, from the reconciled summaries) is the live
	// run's; the best commitment above it is the floor plus headroom sized
	// on the spend estimate when it was signed.
	for _, limit := range []int{5, DefaultCatchUpPeriods} {
		if o := run(limit, false); o.floor != live.floor || o.qfloor != live.qfloor || o.last != live.last {
			t.Fatalf("limit %d: %+v, live %+v", limit, o, live)
		}
	}
}

// TestCatchUpLongSteps: steps further apart than CatchUpPeriods periods
// (StepInterval of five periods, bound two) still shrink a backlog to
// nothing (the bound grows to the step's periods plus one), the
// payer commits along the way and the payee's gate holds it funded.
func TestCatchUpLongSteps(t *testing.T) {
	t.Parallel()
	const limit, gap = 2, 5
	r := newRig(t, nil)
	r.pcfg.Policy.CatchUpPeriods, r.qcfg.Policy.CatchUpPeriods = limit, limit
	step := gap * time.Duration(r.c.Settlement.IntervalSec) * time.Second
	r.pcfg.Policy.StepInterval, r.qcfg.Policy.StepInterval = step, step
	r.start()
	r.period(1, 2_000_000, 10_000)
	seq0 := r.payer.Info().BestSeq
	due := uint64(41)
	r.at(due)
	r.step()
	backlog := due - r.payer.Info().MeterClosed
	for i := 0; backlog > 0; i++ {
		if i > 200 {
			t.Fatalf("backlog %d after %d steps", backlog, i)
		}
		due += gap
		// Traffic keeps coming, in the period each meter has open.
		r.meterOn(min(r.payer.Info().MeterClosed, r.payee().Info().MeterClosed)+1, 20_000_000)
		r.at(due)
		r.step()
		r.gateFunded(fmt.Sprintf("step %d", i))
		pi, qi := r.payer.Info(), r.payee().Info()
		if b := due - min(pi.MeterClosed, qi.MeterClosed); b >= backlog {
			t.Fatalf("step %d: backlog %d -> %d (payer %d, payee %d closed)", i, backlog, b, pi.MeterClosed, qi.MeterClosed)
		} else {
			backlog = b
		}
	}
	r.step()
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != due || qi.Reconciled != due || pi.BestSeq <= seq0 || pi.BestCum < pi.Floor {
		t.Fatalf("caught up: payer %+v payee %+v (seq was %d)", pi, qi, seq0)
	}
}

// TestCatchUpDifferentBacklogs: one side closes a long backlog (further
// ahead than maxPeerAhead) while the other has not stepped, or started
// later, over a lane that stays up. The side behind keeps what it can,
// the side ahead sends the rest again, and both reconcile every period
// without a reconnect.
func TestCatchUpDifferentBacklogs(t *testing.T) {
	t.Parallel()
	const total = 2 + maxPeerAhead + 40
	for _, ahead := range []string{"payer", "payee"} {
		t.Run(ahead+" ahead", func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.start()
			r.period(1, 2_000_000, 10_000)
			r.period(2, 3_000_000, 9_990)
			r.meterOn(3, 1_500_000)
			r.at(total)
			// The side ahead closes all of it at once (the behind side's
			// lane takes it all in); the other is slow, a few a step.
			fast, slow := r.payer, r.payee()
			if ahead == "payee" {
				fast, slow = slow, fast
			}
			fast.mu.Lock()
			fast.cfg.Policy.CatchUpPeriods = 4 * total
			fast.mu.Unlock()
			slow.mu.Lock()
			slow.cfg.Policy.CatchUpPeriods = 5
			slow.mu.Unlock()
			if ahead == "payer" {
				r.payer.Step(r.ctx)
			} else {
				r.sv.Step(r.ctx)
			}
			r.quiesce()
			for i := 0; r.payer.Info().Reconciled != total || r.payee().Info().Reconciled != total; i++ {
				if i > 100 {
					t.Fatalf("not reconciled: payer %+v payee %+v", r.payer.Info(), r.payee().Info())
				}
				r.step()
			}
			select {
			case <-r.link.Done():
				t.Fatal("the lane closed")
			default:
			}
			if n := r.sv.liveConns(); n != 1 {
				t.Fatalf("%d connections, want the one lane", n)
			}
			r.gateFunded("after")
			for _, st := range []*Station{r.payer, r.payee()} {
				seen := closedSeq(st)
				for i := 1; i < len(seen); i++ {
					if seen[i] != seen[i-1]+1 {
						t.Fatalf("closed out of order or twice: %v", seen)
					}
				}
			}
			ph, _ := r.payer.Reconciled(total)
			qh, _ := r.payee().Reconciled(total)
			if ph != qh {
				t.Fatal("the two sides reconciled different summaries")
			}
		})
	}
}

// TestCatchUpStepTime measures one step closing DefaultCatchUpPeriods
// periods (the lock it holds), on both sides.
func TestCatchUpStepTime(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.at(1 + DefaultCatchUpPeriods)
	t0 := time.Now()
	r.sv.Step(r.ctx)
	q := time.Since(t0)
	r.quiesce()
	t0 = time.Now()
	r.payer.Step(r.ctx)
	p := time.Since(t0)
	if r.payer.Info().MeterClosed != 1+DefaultCatchUpPeriods {
		t.Fatalf("closed %d", r.payer.Info().MeterClosed)
	}
	t.Logf("one step closing %d periods (race %v): payee %s, payer %s", DefaultCatchUpPeriods, raceOn, q, p)
	if q > 10*time.Second || p > 10*time.Second {
		t.Fatalf("a step of %d periods held the lock %s / %s", DefaultCatchUpPeriods, q, p)
	}
}

// TestPeerSummaryHugeSeq: a peer summary naming a period past the
// contract's window (up to the largest uint64), or further ahead than this
// side keeps, raises nothing: this side's send window does not wrap, its
// summaries still go out and both sides go on reconciling.
func TestPeerSummaryHugeSeq(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	q := r.payee()
	q.mu.Lock()
	e, err := lane.Decode(q.snap.Own[1], 0)
	q.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	ms, err := summary.DecodeMeterSummary(e.Body)
	if err != nil {
		t.Fatal(err)
	}
	p := r.payer
	for _, seq := range []uint64{^uint64(0), ^uint64(0) - maxPeerAhead, 1 << 40, 1 + 2*maxPeerAhead} {
		ms.Seq = seq
		body, err := ms.Encode()
		if err != nil {
			t.Fatal(err)
		}
		p.mu.Lock()
		p.onPeerSummaryLocked(r.ctx, &lane.Envelope{Body: body}, nil)
		high, limit := p.peerHigh, p.sendLimitLocked()
		_, held := p.snap.Peer[seq]
		p.mu.Unlock()
		if high > 1+maxPeerAhead || limit < p.Info().Reconciled+maxPeerAhead || held {
			t.Fatalf("seq %d: peer high %d, send limit %d, kept %v", seq, high, limit, held)
		}
	}
	for n := uint64(2); n <= 4; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	if pi, qi := p.Info(), q.Info(); pi.Reconciled != 4 || qi.Reconciled != 4 {
		t.Fatalf("reconciled payer %d payee %d", pi.Reconciled, qi.Reconciled)
	}
}

// TestAgentBoundedCatchUp: the verify-only agent closes a backlog at most
// CatchUpPeriods (or StepInterval's periods plus one) a Follow, never the
// whole backlog under its lock, and still reaches the end.
func TestAgentBoundedCatchUp(t *testing.T) {
	t.Parallel()
	iv := func(r *rig) time.Duration { return time.Duration(r.c.Settlement.IntervalSec) * time.Second }
	for _, tc := range []struct {
		name  string
		limit int
		steps int // StepInterval in periods (0: unset)
		want  int // periods closed per Follow at most
	}{
		{"bound", 3, 0, 3},
		{"step wider", 2, 5, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, nil)
			r.start()
			r.period(1, 2_000_000, 10_000)
			q := r.payee()
			ex := summary.ExampleSchedule()
			ref, _ := ex.Ref()
			ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
				Tee: &fakeTee{recs: q.Tee(0, 0).Records}, Now: r.clock.Now,
				CatchUpPeriods: tc.limit, StepInterval: time.Duration(tc.steps) * iv(r)})
			if err != nil {
				t.Fatal(err)
			}
			closed := func() uint64 {
				ag.mu.Lock()
				defer ag.mu.Unlock()
				return ag.m.Closed()
			}
			if err := ag.Follow(r.ctx); err != nil {
				t.Fatal(err)
			}
			const due = 40
			r.at(due)
			prev := closed()
			for i := 0; prev < due; i++ {
				if i > due {
					t.Fatalf("closed %d of %d after %d calls", prev, due, i)
				}
				if err := ag.Follow(r.ctx); err != nil {
					t.Fatal(err)
				}
				n := closed()
				if n == prev || n-prev > uint64(tc.want) {
					t.Fatalf("call %d closed %d -> %d, want 1..%d", i, prev, n, tc.want)
				}
				prev = n
			}
		})
	}
}
