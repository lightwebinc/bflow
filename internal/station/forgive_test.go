package station

import (
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// The loss rig: 2,000 sat of use a period, 10% tolerance, and a prepay cap
// of 6,000 sat, of which the lookahead takes 2,000.
const (
	lossBytes  = 2_000_000
	lossSat    = 2_000
	lossCap    = 6_000
	lossBp     = 1_000
	lossWithin = 9_100 // the payer counts 9% less
	lossEdge   = 9_000 // 10%: at the tolerance
)

func lossRig(t *testing.T, mutate func(*contract.Contract)) *rig {
	t.Helper()
	r := newRig(t, func(c *contract.Contract) {
		c.Settlement.ReconciliationToleranceBp, c.Settlement.PrepayCapSat = lossBp, lossCap
		if mutate != nil {
			mutate(c)
		}
	})
	r.start()
	return r
}

func (r *rig) funded() bool { return r.payee().Info().Gate.State == enforce.StateFunded }

// gap is what the payee's own meter reads above the settled floor, in sat.
func (r *rig) gap() uint64 { i := r.payee().Info(); return i.Owed - i.Floor }

// follow gives the agent the payee's readings it has not had, and a Follow.
func (r *rig) follow(ag *Agent, from int) int {
	r.t.Helper()
	ag.SetTee(stationTee{st: r.payee()})
	for _, rd := range r.reads[from:] {
		if err := ag.Ingest(rd); err != nil {
			r.t.Fatal(err)
		}
	}
	if err := ag.Follow(r.ctx); err != nil {
		r.t.Fatal(err)
	}
	return len(r.reads)
}

// payerGone meters period n on the payee alone: the payer has gone.
func (r *rig) payerGone(n uint64) {
	r.t.Helper()
	r.link.Close()
	p := r.payer
	r.cum["payee"] += lossBytes
	_, pe, _ := summary.PeriodBounds(p.Contract(), n)
	if _, err := r.payee().Ingest(r.reading("payee", n, lossBytes)); err != nil {
		r.t.Fatal(err)
	}
	r.clock.Set(pe.Add(3 * time.Second))
	r.sv.Step(r.ctx)
}

// Steady loss within the tolerance stays funded long after the difference
// has passed the prepay cap, over leg rolls and restarts of both sides, and
// the verify-only agent decides the same at every period.
func TestLossWithinToleranceStaysFunded(t *testing.T) {
	t.Parallel()
	r := lossRig(t, nil)
	ag, at := newTestAgent(t, r, r.payee()), 0
	for n := uint64(1); n <= 70; n++ {
		r.period(n, lossBytes, lossWithin)
		r.mine()
		at = r.follow(ag, at)
		q, a := r.payee(), ag.Info()
		if !r.funded() || a.Gate.State != enforce.StateFunded {
			t.Fatalf("period %d: gate %+v, agent %+v, gap %d, forgiven %d; %v", n, q.Info().Gate, a.Gate, r.gap(), q.Info().Forgiven, q.Events())
		}
		if f := q.Info().Forgiven; f != ag.forgiven.Sat || f != r.gap() {
			t.Fatalf("period %d: forgiven %d at the payee, %d at the agent, gap %d", n, f, ag.forgiven.Sat, r.gap())
		}
		if n == 20 || n == 45 {
			was := q.snap.Forgiven.Sat
			r.restart()
			if got := r.payee().snap.Forgiven.Sat; got != was || was == 0 {
				t.Fatalf("forgiven %d after a restart, %d before", got, was)
			}
		}
	}
	if r.gap() <= 2*lossCap || r.payee().Info().ActiveLeg < 2 {
		t.Fatalf("the run proves nothing: gap %d, leg %d", r.gap(), r.payee().Info().ActiveLeg)
	}
	t.Logf("gap %d; %d periods flagged, %d disputes", r.gap(), r.payee().snap.Flagged, r.payee().Info().Disputes)
}

// Loss above the tolerance lapses the gate all the same, and the durable
// path is asked; the agent lapses at the same period.
func TestLossBeyondToleranceLapses(t *testing.T) {
	t.Parallel()
	r := lossRig(t, nil)
	ag, at := newTestAgent(t, r, r.payee()), 0
	lapsed := uint64(0)
	for n := uint64(1); n <= 40; n++ {
		r.period(n, lossBytes, 8_000)
		at = r.follow(ag, at)
		if p, a := r.payee().Info().Gate, ag.Info().Gate; p.State != a.State || p.Action != a.Action {
			t.Fatalf("period %d: payee %+v, agent %+v", n, p, a)
		}
		if lapsed == 0 && !r.funded() {
			lapsed = n
		}
	}
	g := r.payee().Info().Gate
	if lapsed == 0 || g.Action == enforce.ActionFunded || g.State != enforce.StateDelinquent {
		t.Fatalf("lapsed at period %d, gate %+v", lapsed, g)
	}
	t.Logf("lapsed at period %d", lapsed)
}

// A payer that stops reporting lapses as soon as one on a path with no loss,
// however much was forgiven it before.
func TestSilentPayerLapsesAsSoon(t *testing.T) {
	t.Parallel()
	until := func(bp uint64) (periods uint64) {
		r := lossRig(t, nil)
		n := uint64(1)
		for ; n <= 30; n++ {
			r.period(n, lossBytes, bp)
		}
		was := r.payee().Info().Forgiven
		if !r.funded() || (bp < 10_000) != (was > 0) {
			t.Fatalf("%d bp: gate %+v, forgiven %d", bp, r.payee().Info().Gate, was)
		}
		for ; r.funded(); n++ {
			if periods++; periods > 10 {
				t.Fatalf("%d bp: still funded", bp)
			}
			r.payerGone(n)
			if got := r.payee().Info().Forgiven; got != was {
				t.Fatalf("%d bp: forgiven %d -> %d with nothing reconciled", bp, was, got)
			}
		}
		return periods
	}
	none, some := until(10_000), until(lossWithin)
	if some > none {
		t.Fatalf("lapsed after %d silent periods, %d on a path with no loss", some, none)
	}
	t.Logf("lapsed after %d and %d silent periods", none, some)
}

// A long run with no difference banks nothing: a payer that then reports no
// use gets one period's allowance for each period it does so.
func TestHonestRunBanksNothing(t *testing.T) {
	t.Parallel()
	r := lossRig(t, nil)
	n := uint64(1)
	for ; n <= 60; n++ {
		r.period(n, lossBytes, 10_000)
	}
	if f := r.payee().Info().Forgiven; f != 0 {
		t.Fatalf("%d sat banked", f)
	}
	for i := uint64(1); r.funded(); i++ {
		r.period(n, lossBytes, 0)
		n++
		if f := r.payee().Info().Forgiven; f != i*lossSat*lossBp/10_000 {
			t.Fatalf("%d sat forgiven after %d periods of cheating", f, i)
		}
		if i > 5 {
			t.Fatalf("still funded: gap %d", r.gap())
		}
	}
}

// The most carriage a payer can have unpaid while its gate is funded: the
// prepay cap less the lookahead, as before, and the tolerance of all its use.
// A payer that counts low by the whole tolerance and then stops counting
// comes within two periods' use of it.
func TestMostFreeCarriage(t *testing.T) {
	t.Parallel()
	r := lossRig(t, nil)
	most, limit := uint64(0), uint64(0)
	bp := uint64(lossEdge)
	for n := uint64(1); n <= 80 && r.funded(); n++ {
		if n > 50 {
			bp = 0
		}
		r.period(n, lossBytes, bp)
		if !r.funded() {
			break
		}
		own := r.payee().Info().Owed
		limit = lossCap - lossSat + own*lossBp/10_000
		if most = r.gap(); most > limit {
			t.Fatalf("period %d: %d sat of use unpaid while funded, the bound is %d", n, most, limit)
		}
	}
	if r.funded() || most+2*lossSat < limit {
		t.Fatalf("funded %v; %d sat unpaid at most, the bound is %d", r.funded(), most, limit)
	}
	t.Logf("%d sat unpaid while funded, the bound is %d, without the tolerance %d", most, limit, lossCap-lossSat)
}

// Late owed returns are owed on top of what is forgiven, to the satoshi, at
// both gates.
func TestForgivenWithLateReturns(t *testing.T) {
	t.Parallel()
	r := lossRig(t, nil)
	ag, at := newTestAgent(t, r, r.payee()), 0
	for n := uint64(1); n <= 50; n++ {
		r.period(n, lossBytes, lossWithin)
		at = r.follow(ag, at)
	}
	q := r.payee()
	i := q.Info()
	room := i.BestCum - (i.Owed - i.Forgiven + lossSat)
	for _, c := range []struct {
		late uint64
		want enforce.State
	}{{room, enforce.StateFunded}, {room + 1, enforce.StateLapsed}} {
		q.mu.Lock()
		q.snap.LateSat = c.late
		q.evaluateLocked(r.ctx, 0)
		q.mu.Unlock()
		ag.mu.Lock()
		ag.late = c.late
		ag.evaluateLocked(r.clock.Now(), true)
		ag.mu.Unlock()
		if p, a := q.Gate().Status().State, ag.Info().Gate.State; p != c.want || a != c.want {
			t.Fatalf("%d sat late, room for %d: payee %s, agent %s", c.late, room, p, a)
		}
	}
}

// Loss within the tolerance over re-anchors, and over settlements of the
// payee's own that return the unused credit: the gate stays funded, both
// sides have one net, and the amounts settled are those of the lower meter.
func TestForgivenOverSettlements(t *testing.T) {
	t.Parallel()
	t.Run("re-anchor", func(t *testing.T) {
		t.Parallel()
		r, _ := reRig(t)
		r.c.Settlement.ReconciliationToleranceBp, r.c.Settlement.PrepayCapSat = lossBp, lossCap
		r.start()
		for n := uint64(1); n <= 60; n++ {
			r.period(n, lossBytes, lossWithin)
			r.mine()
			if !r.funded() {
				t.Fatalf("period %d: %+v; %v", n, r.payee().Info().Gate, r.payee().Events())
			}
		}
		if got := reasons(r.payee().Info()); len(got) < 2 || got[0] != "reanchor" || r.gap() <= lossCap {
			t.Fatalf("settlements %v, gap %d", got, r.gap())
		}
		r.paysTheLowerMeter()
	})
	t.Run("credit returned", func(t *testing.T) {
		t.Parallel()
		r := lossRig(t, nil)
		n := uint64(1)
		for range 4 {
			for range 12 {
				r.period(n, lossBytes, lossWithin)
				n++
			}
			if !r.funded() {
				t.Fatalf("period %d: %+v; %v", n-1, r.payee().Info().Gate, r.payee().Events())
			}
			if _, err := r.payee().Claim(r.ctx); err != nil {
				t.Fatal(err)
			}
			r.idle(6)
		}
		if i := r.payee().Info(); len(i.Credits) == 0 || r.gap() <= lossCap {
			t.Fatalf("credits %+v, gap %d", i.Credits, r.gap())
		}
		r.paysTheLowerMeter()
	})
}

func (r *rig) paysTheLowerMeter() {
	r.t.Helper()
	for i := 0; i < 60 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		_ = r.payer.Close(r.ctx, "test")
		r.idle(1)
	}
	want := r.cum["payer"] / 1_000
	if i := r.payee().Info(); !i.Closed || i.Floor != want {
		r.t.Fatalf("closed %v at %d sat, the payer's meter reads %d", i.Closed, i.Floor, want)
	}
	r.replayAgree()
}

// A state file from before this was kept loads with nothing forgiven, and
// what was metered under it earns nothing either. Evidence collection keeps
// what is forgiven, and its checkpoint says it.
func TestForgivenOnFile(t *testing.T) {
	t.Parallel()
	r := lossRig(t, func(c *contract.Contract) { c.Enforcement.DisputeWindowSec = 60 })
	r.qcfg.Policy.CollectEvery, r.pcfg.Policy.CollectEvery = -1, -1
	n := uint64(1)
	for ; n <= 15; n++ {
		r.period(n, lossBytes, lossWithin)
	}
	r.link.Close()
	r.sv.Close()
	r.editPayee(func(sn map[string]any) {
		if sn["forgiven"] == nil {
			t.Fatal("nothing on file")
		}
		delete(sn, "forgiven")
	})
	r.start()
	if f := r.payee().Info().Forgiven; f != 0 {
		t.Fatalf("%d sat forgiven from an old file", f)
	}
	for i := uint64(0); i < 5; i++ {
		r.period(n, lossBytes, lossWithin)
		n++
		if f := r.payee().Info().Forgiven; f != i*lossSat*lossBp/10_000 {
			t.Fatalf("%d periods on: %d sat forgiven", i+1, f)
		}
	}
}

func TestForgivenCollected(t *testing.T) {
	t.Parallel()
	r, _ := collectRig(t, nil)
	for n := r.payee().Info().Reconciled + 1; n%8 != 0; n++ {
		r.period(n, lossBytes, 9_950)
	}
	r.clock.Set(r.clock.Now().Add(time.Hour))
	for range 20 {
		r.mine()
	}
	q := r.payee()
	was := q.Info().Forgiven
	through, err := q.Collect(r.ctx)
	if err != nil || through == 0 || was == 0 {
		t.Fatalf("collected through %d, forgiven %d: %v", through, was, err)
	}
	body, err := readCkpt(sumDir(r.payeeState()), q.snap.Ckpt, q.ch, nil)
	if err != nil || body.ForgivenSat != was {
		t.Fatalf("the checkpoint says %+v, want %d: %v", body, was, err)
	}
	r.restart()
	if f := r.payee().Info().Forgiven; f != was {
		t.Fatalf("forgiven %d after the restart, %d before", f, was)
	}
}

// The rule on its own: parts of a satoshi add up, a new price moves nothing,
// and the agent's order (reconciled before its own close) gives the same.
func TestForgivenRule(t *testing.T) {
	t.Parallel()
	const bp = 100
	c := summary.ExampleContract("forgiven", contract.SchemaUsageV1, []string{subject}, []string{contract.DirEgress})
	sch := func(sat uint64) (string, *summary.Schedule) {
		s := summary.ExampleSchedule()
		s.Prices["egress.bytes"] = summary.Price{Per: 1_000, Sat: sat}
		ref, err := s.Ref()
		if err != nil {
			t.Fatal(err)
		}
		return ref, s
	}
	cheap, s1 := sch(1)
	dear, s2 := sch(100)
	sched := map[string]*summary.Schedule{cheap: s1, dear: s2}
	_, e, _ := summary.PeriodBounds(c, 100)
	c.Pricing.RateScheduleRef = cheap
	c.Segments = []contract.Segment{{EffectiveFrom: canon.FormatTime(e), RateScheduleRef: dear}}

	c.Settlement.ReconciliationToleranceBp = bp

	// 30 sat a period: 0.3 sat of allowance each. Rounding never costs more
	// than 1 sat in all.
	var f, g forgiveness
	dim := func(cum uint64) map[string]uint64 { return map[string]uint64{"egress.bytes": cum} }
	own := func(n, cum uint64) {
		t.Helper()
		for _, x := range []*forgiveness{&f, &g} {
			if err := x.close(n, dim(cum), c, sched); err != nil {
				t.Fatal(err)
			}
		}
	}
	settle := func(n, floor, settled uint64) {
		f.reconciled(n, floor, dim(settled), nil)
		f.settle(n, c, sched)
	}
	for n := uint64(1); n <= 100; n++ {
		floor := (n*297 + 9) / 10 // rated up
		own(n, n*30_000)
		settle(n, floor, n*29_700)
		g.reconciled(n, floor, dim(n*29_700), nil)
		g.settle(n-1, c, sched)
		g.settle(n, c, sched)
		gap := n*30 - floor
		if f.Sat > gap || f.Sat+1 < gap || g.Sat != f.Sat || g.Rem != f.Rem || len(f.Own) != 0 || len(g.sums) != 0 {
			t.Fatalf("period %d: %+v, in the agent's order %+v", n, f, g)
		}
	}
	// A dear segment with no new use: the gap is worth what it was.
	was := f.Sat
	own(101, 3_000_000)
	settle(101, 2_970, 2_970_000)
	if f.Sat != was || *f.Prev != 3_000 || f.Rate.Seg != 1 {
		t.Fatalf("%+v at a new price, %d sat before", f, was)
	}
	// Use in it has the new price, and so has its allowance: 1% of 10,000.
	own(102, 3_100_000)
	settle(102, 2_970+9_900, 3_069_000)
	if f.Sat != was+100 || *f.Prev != 13_000 {
		t.Fatalf("%+v after dear use", f)
	}
	// The 30,000 bytes missing since before the change settle late, at the new
	// price: what is owed is what is billed, and 1,000 bytes are missing.
	own(103, 3_100_000)
	settle(103, 2_970+12_900, 3_099_000)
	if *f.Prev != 15_870+1 || f.Sat != 1 {
		t.Fatalf("%+v after late use", f)
	}
	// The gap closes: nothing is left to forgive.
	own(104, 3_100_000)
	settle(104, 15_970, 3_100_000)
	if f.Sat != 0 || f.Rem != 0 {
		t.Fatalf("%+v with no gap", f)
	}
}
