package station

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// lateRig is a loss rig whose contract drops a lapsed payer, run for periods
// periods with a block after each, and collected when collect is set.
func lateRig(t *testing.T, periods uint64, collect bool) *rig {
	t.Helper()
	r := lossRig(t, func(c *contract.Contract) {
		c.Enforcement.LapseAction = contract.LapseDrop
		c.Enforcement.DisputeWindowSec = 60
	})
	r.qcfg.Policy.CollectEvery, r.pcfg.Policy.CollectEvery = -1, -1
	r.restart()
	for n := uint64(1); n <= periods; n++ {
		r.period(n, lossBytes, lossWithin)
		r.mine()
	}
	if collect {
		r.collect()
	}
	return r
}

func (r *rig) collect() {
	r.t.Helper()
	r.clock.Set(r.clock.Now().Add(20 * time.Second))
	for range 20 { // bury the settlements
		r.mine()
	}
	if got, err := r.payee().Collect(r.ctx); err != nil || got == 0 {
		r.t.Fatalf("collected through %d: %v", got, err)
	}
}

// sameAs fails unless the agent stands where the payee does, with its gate
// funded.
func (r *rig) sameAs(ag *Agent, when string) {
	r.t.Helper()
	p, a := r.payee().Info(), ag.Info()
	if a.ActiveLeg != p.ActiveLeg || ag.payee.Enforceable() != r.payee().payee.Enforceable() || a.Reconciled != p.Reconciled {
		r.t.Fatalf("%s: agent on leg %d at %d sat, period %d; payee on leg %d at %d, period %d; refused %v", when,
			a.ActiveLeg, ag.payee.Enforceable(), a.Reconciled, p.ActiveLeg, r.payee().payee.Enforceable(), p.Reconciled, a.Refused)
	}
	if p.Gate.State != enforce.StateFunded || a.Gate.State != enforce.StateFunded || a.Gate.Action != enforce.ActionFunded || a.Gate.Stale {
		r.t.Fatalf("%s: payee gate %+v, agent gate %+v", when, p.Gate, a.Gate)
	}
}

// An agent started after the payee collected periods stands on the payee's
// leg and best, and goes on with it.
func TestLateAgentAfterCollection(t *testing.T) {
	t.Parallel()
	for _, k := range []struct {
		name  string
		setup func(t *testing.T) *rig
	}{
		{"rolls", func(t *testing.T) *rig { return lateRig(t, 100, true) }},
		{"re-anchors", func(t *testing.T) *rig {
			r, _ := reRig(t)
			r.c.Settlement.ReconciliationToleranceBp, r.c.Settlement.PrepayCapSat = lossBp, lossCap
			r.c.Enforcement.DisputeWindowSec = 60
			r.qcfg.Policy.CollectEvery, r.pcfg.Policy.CollectEvery = -1, -1
			r.start()
			for n := uint64(1); n <= 100; n++ {
				r.period(n, lossBytes, lossWithin)
				r.mine()
			}
			r.collect()
			return r
		}},
		{"credit returned", func(t *testing.T) *rig {
			r := lateRig(t, 0, false)
			n := uint64(1)
			for range 4 {
				for range 20 {
					r.period(n, lossBytes, lossWithin)
					n++
				}
				if _, err := r.payee().Claim(r.ctx); err != nil {
					t.Fatal(err)
				}
				r.idle(6)
			}
			for ; n <= 100; n++ {
				r.period(n, lossBytes, lossWithin)
			}
			r.collect()
			return r
		}},
	} {
		if raceOn && k.name != "rolls" {
			continue
		}
		t.Run(k.name, func(t *testing.T) {
			t.Parallel()
			r := k.setup(t)
			if leg := r.payee().Info().ActiveLeg; leg < 4 {
				t.Fatalf("the run proves nothing: leg %d", leg)
			}
			ag, at := newTestAgent(t, r, r.payee()), len(r.reads)
			at = r.follow(ag, at)
			r.sameAs(ag, "started")
			for n := uint64(101); n <= 140; n++ {
				r.period(n, lossBytes, lossWithin)
				r.mine()
				at = r.follow(ag, at)
				r.sameAs(ag, "after")
			}
			if ref := ag.Info().Refused; len(ref) != 0 {
				t.Fatalf("refused %v", ref)
			}
		})
	}
}

// An agent given its whole meter history on a late start, before or after it
// first reads the tee, never acts on the payer for its own backlog, and then
// reads what the payee does.
func TestLateAgentHistory(t *testing.T) {
	t.Parallel()
	for _, periods := range []uint64{20, 150} {
		if raceOn && periods > 20 {
			continue
		}
		for _, first := range []string{"history", "tee"} {
			for _, collect := range []bool{false, true} {
				t.Run(first+" first", func(t *testing.T) {
					t.Parallel()
					r := lateRig(t, periods, collect)
					ag, at := newTestAgent(t, r, r.payee()), 0
					if first == "tee" {
						r.follow(ag, len(r.reads))
						if g := ag.Info().Gate; g.Action != enforce.ActionFunded {
							t.Fatalf("no history yet: %+v", g)
						}
					}
					look := func(when string) {
						t.Helper()
						if g := ag.Info().Gate; g.State != enforce.StateFunded || g.Action != enforce.ActionFunded {
							t.Fatalf("%d periods, %s: %+v, payee %+v", periods, when, g, r.payee().Info().Gate)
						}
					}
					for range 4 {
						at = r.follow(ag, at)
						look("catching up")
					}
					for n := periods + 1; n <= periods+8; n++ {
						r.period(n, lossBytes, lossWithin)
						at = r.follow(ag, at)
						look("after")
						r.sameAs(ag, "after")
						if p, a := r.payee().Info().Gate.Inputs, ag.Info().Gate.Inputs; a.LookaheadSat != p.LookaheadSat || a.OwedSat != p.OwedSat {
							t.Fatalf("period %d: agent reads %+v, payee %+v", n, a, p)
						}
					}
				})
			}
		}
	}
}

// An agent started with no history holds a payer that counts low from then
// on, or stops, to what the payee does.
func TestLateAgentStillLapses(t *testing.T) {
	t.Parallel()
	for _, collect := range []bool{false, true} {
		if raceOn && !collect {
			continue
		}
		for _, bp := range []uint64{5_000, 0} {
			r := lateRig(t, 60, collect)
			ag, at := newTestAgent(t, r, r.payee()), len(r.reads)
			at = r.follow(ag, at)
			r.sameAs(ag, "started")
			for n := uint64(61); ; n++ {
				r.period(n, lossBytes, bp)
				at = r.follow(ag, at)
				p, a := r.payee().Info().Gate, ag.Info().Gate
				if p.State != a.State {
					t.Fatalf("%d bp, period %d: payee %+v, agent %+v", bp, n, p, a)
				}
				if p.State != enforce.StateFunded {
					break
				}
				if n > 75 {
					t.Fatalf("%d bp: still funded", bp)
				}
			}
		}
		// The payer gone altogether: what it has not reported is held
		// against it even by an agent that starts afterwards.
		r := lateRig(t, 60, collect)
		for n := uint64(61); r.funded(); n++ {
			r.payerGone(n)
		}
		ag := newTestAgent(t, r, r.payee())
		r.follow(ag, len(r.reads))
		if g := ag.Info().Gate; g.Action == enforce.ActionFunded {
			t.Fatalf("payee %+v, agent %+v", r.payee().Info().Gate, g)
		}
	}
}

// capTee serves the payee's tee up to a record.
type capTee struct {
	stationTee
	upTo uint64
}

func (c capTee) Tee(ctx context.Context, ch string, since uint64) (*TeeResponse, error) {
	resp, err := c.stationTee.Tee(ctx, ch, since)
	if err != nil {
		return nil, err
	}
	for i, rec := range resp.Records {
		if rec.I > c.upTo {
			resp.Records = resp.Records[:i]
			break
		}
	}
	if len(resp.Records) == 0 {
		return nil, errNoTee
	}
	resp.Next = resp.Records[len(resp.Records)-1].I
	return resp, nil
}

// An agent that cannot catch up holds the payer for one period and the
// contract's stale_windows, then throttles it, and never drops it. Caught
// up, it goes on.
func TestLateAgentHoldIsBounded(t *testing.T) {
	t.Parallel()
	r := lateRig(t, 30, false)
	ag, at := newTestAgent(t, r, r.payee()), 0
	tee := capTee{stationTee{st: r.payee()}, 60}
	terms := enforce.TermsOf(r.payer.Contract())
	from, hold := r.clock.Now(), terms.Period+terms.StaleHold()
	throttled := false
	for n := uint64(31); n <= 45; n++ {
		r.period(n, lossBytes, lossWithin)
		for _, rd := range r.reads[at:] {
			_ = ag.Ingest(rd)
		}
		at = len(r.reads)
		ag.SetTee(tee)
		_ = ag.Follow(r.ctx)
		if ag.Info().Gate == nil {
			t.Fatal("no contract yet")
		}
		if n == 31 {
			from = r.clock.Now()
		}
		g, want := ag.Info().Gate, enforce.ActionFunded
		if r.clock.Now().Sub(from) > hold {
			want, throttled = enforce.ActionThrottled, true
		}
		if g.Action != want || g.State != enforce.StateFunded || g.Escalated {
			t.Fatalf("%v on, hold %v: %+v", r.clock.Now().Sub(from), hold, g)
		}
	}
	if !throttled {
		t.Fatal("the run proves nothing")
	}
	r.follow(ag, at)
	r.sameAs(ag, "caught up")
}

// The payer's last commitment over a summary the payee collected, which the
// agent cannot verify: it holds as long and throttles, never drops, and the
// next commitment ends it.
func TestUnseenCommitmentHoldIsBounded(t *testing.T) {
	t.Parallel()
	r := lateRig(t, 20, false)
	ag, at := newTestAgent(t, r, r.payee()), 0
	at = r.follow(ag, at)
	r.sameAs(ag, "started")
	terms := enforce.TermsOf(r.payer.Contract())
	hold := terms.Period + terms.StaleHold()
	unseen := func(late uint64) {
		ag.mu.Lock()
		ag.skipped[ag.payee.ActiveLeg()] = map[uint32]uint64{ag.payee.Best().Commitment.Seq + 1: 1}
		ag.late = late // more than the best it knows covers
		ag.mu.Unlock()
	}
	unseen(0)
	for range 10 { // enough without it: nothing to hold
		r.clock.Set(r.clock.Now().Add(time.Second))
		r.follow(ag, at)
		r.sameAs(ag, "enough")
	}
	from := r.clock.Now()
	unseen(10 * lossCap)
	for r.clock.Now().Sub(from) < 10*hold {
		r.clock.Set(r.clock.Now().Add(7 * time.Second))
		if err := ag.Follow(r.ctx); err != nil {
			t.Fatal(err)
		}
		g, want := ag.Info().Gate, enforce.ActionFunded
		if r.clock.Now().Sub(from) > hold {
			want = enforce.ActionThrottled
		}
		if g.Action != want || g.State != enforce.StateFunded || g.Escalated {
			t.Fatalf("%v on, hold %v: %+v", r.clock.Now().Sub(from), hold, g)
		}
	}
	ag.late = 0
	r.step()
	n, _ := summary.PeriodOf(r.payer.Contract(), r.clock.Now())
	for end := n + 4; n < end; n++ {
		r.period(n, lossBytes, lossWithin)
		at = r.follow(ag, at)
	}
	r.sameAs(ag, "committed")
}

// Agents started at any point of a random run, with or without their history,
// before or after the tee, over price changes, collections and settlements:
// caught up, each reads what the payee does, or less by no more than the
// payee has not forgiven yet, and never less than the settled floor.
func TestLateAgentRandom(t *testing.T) {
	t.Parallel()
	seeds := uint64(8)
	if raceOn {
		seeds = 1
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			x := rand.New(rand.NewPCG(seed, 7))
			price := func() summary.Price { return summary.Price{Per: 1_000 * (1 + x.Uint64N(5)), Sat: 1 + x.Uint64N(3)} }
			r := priceRig(t, price(), price())
			type late struct {
				ag      *Agent
				at      int
				history bool
				from    uint64
			}
			var ags []*late
			late0 := uint64(0)
			out := uint64(0) // the payer reports nothing through this period
			for n := uint64(1); n <= 50; n++ {
				bytes, bp := 200_000+x.Uint64N(2_000_000), 9_050+x.Uint64N(950)
				if out < n && n <= 40 && (n == 19 || x.IntN(6) == 0) {
					out = n + x.Uint64N(3)
				}
				if n <= out {
					late0 += bytes * bp / 10_000 // it reads its meter later
					bp = 0
				} else if late0 > 0 {
					bp += late0 * 10_000 / bytes
					late0 = 0
				}
				r.period(n, bytes, bp)
				r.mine()
				if n%4 == 0 {
					l := &late{ag: newTestAgent(t, r, r.payee()), from: n, history: x.IntN(2) == 0}
					l.ag.cfg.Metered = l.history // as the daemon: its first poll comes after it read the tee
					if !l.history || x.IntN(2) == 0 {
						l.at = r.follow(l.ag, len(r.reads))
						if l.history {
							l.at = 0
						}
					}
					ags = append(ags, l)
				}
				p := r.payee().Info()
				for _, l := range ags {
					if l.ag.c == nil {
						l.at = r.follow(l.ag, l.at)
					}
					l.ag.MeterAnswered(nil)
					l.at = r.follow(l.ag, l.at)
					a := l.ag.Info().Gate
					if n > 45 && p.Gate.State != enforce.StateFunded || p.Gate.State == enforce.StateFunded && a.State != enforce.StateFunded || a.Inputs.LookaheadSat > p.Gate.Inputs.LookaheadSat {
						t.Fatalf("seed %d, period %d, started at %d (history %v): payee %s %+v, agent %s %+v", seed, n, l.from, l.history, p.Gate.State, p.Gate.Inputs, a.State, a.Inputs)
					}
					if a.Inputs.OwedSat > p.Gate.Inputs.OwedSat+2 || a.Inputs.OwedSat+2 < p.Floor {
						t.Fatalf("seed %d, period %d, started at %d (history %v): owed %d, payee %d, floor %d", seed, n, l.from, l.history, a.Inputs.OwedSat, p.Gate.Inputs.OwedSat, p.Floor)
					}
				}
			}
		})
	}
}

// priceRig is a loss rig whose price changes at the end of period 20.
func priceRig(t *testing.T, before, after summary.Price) *rig {
	t.Helper()
	return priceRigWith(t, before, after, nil)
}

func priceRigWith(t *testing.T, before, after summary.Price, mutate func(*contract.Contract)) *rig {
	t.Helper()
	first, second := summary.ExampleSchedule(), summary.ExampleSchedule()
	first.Prices["egress.bytes"], second.Prices["egress.bytes"] = before, after
	ref := func(s *summary.Schedule) string {
		x, err := s.Ref()
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	r := newRig(t, func(c *contract.Contract) {
		c.Settlement.ReconciliationToleranceBp, c.Settlement.PrepayCapSat = lossBp, 4*lossCap
		c.Pricing.RateScheduleRef = ref(first)
		_, e, _ := summary.PeriodBounds(c, 20)
		c.Segments = []contract.Segment{{EffectiveFrom: canon.FormatTime(e), RateScheduleRef: ref(second)}}
		if mutate != nil {
			mutate(c)
		}
	})
	for _, s := range []*summary.Schedule{first, second} {
		r.qcfg.Schedules[ref(s)] = s
		r.pcfg.Schedules[ref(s)] = s
	}
	r.start()
	return r
}

// A price cut or rise does not lapse an honest payer on a path with loss,
// at the payee or at the agent, and both read the same.
func TestPriceChangeStaysFunded(t *testing.T) {
	t.Parallel()
	for _, k := range []struct {
		name          string
		before, after summary.Price
	}{
		{"cut", summary.Price{Per: 1_000, Sat: 3}, summary.Price{Per: 5_000, Sat: 1}},
		{"rise", summary.Price{Per: 5_000, Sat: 1}, summary.Price{Per: 1_000, Sat: 3}},
	} {
		t.Run(k.name, func(t *testing.T) {
			t.Parallel()
			r := priceRig(t, k.before, k.after)
			ag, at := newTestAgent(t, r, r.payee()), 0
			for n := uint64(1); n <= 45; n++ {
				r.period(n, lossBytes, lossWithin)
				r.mine()
				at = r.follow(ag, at)
				p, a := r.payee().Info().Gate, ag.Info().Gate
				if p.State != enforce.StateFunded || a.State != enforce.StateFunded || p.Inputs.LookaheadSat != a.Inputs.LookaheadSat || p.Inputs.OwedSat != a.Inputs.OwedSat {
					t.Fatalf("period %d: payee %s %+v, agent %s %+v", n, p.State, p.Inputs, a.State, a.Inputs)
				}
				if most := lossSat * 3; p.Inputs.LookaheadSat > uint64(most) {
					t.Fatalf("period %d: lookahead %d, no period used more than %d", n, p.Inputs.LookaheadSat, most)
				}
			}
			late := newTestAgent(t, r, r.payee())
			r.follow(late, len(r.reads))
			r.sameAs(late, "started late")
		})
	}
}

// reads is a meter that hands over a list of readings, or answers with err.
type reads struct {
	err error
	rs  []meter.Reading
}

func (g *reads) Poll(context.Context) ([]meter.Reading, error) {
	if g.err != nil {
		return nil, g.err
	}
	rs := g.rs
	g.rs = nil
	return rs, nil
}

// An agent whose own meter gives no answer, or that was not running for a
// while, throttles at most, and once it has read its meter it goes on where
// the payee does: what it reads late is no use of one period.
func TestAgentMeterSilent(t *testing.T) {
	t.Parallel()
	for _, asked := range []bool{true, false} {
		r := lateRig(t, 20, false)
		ag, g := newTestAgent(t, r, r.payee()), &reads{}
		ag.cfg.Metered = true
		p, at := NewPoller(g), 0
		step := func() {
			t.Helper()
			ag.SetTee(stationTee{st: r.payee()})
			g.rs, at = append(g.rs, r.reads[at:]...), len(r.reads)
			if err := ag.Follow(r.ctx); err != nil {
				t.Fatal(err)
			}
			_ = p.FeedAgent(r.ctx, ag)
		}
		n := uint64(21)
		tick := func(served bool) {
			t.Helper()
			r.period(n, lossBytes, lossWithin)
			n++
			if served {
				step()
			}
		}
		for range 3 {
			step()
		}
		for range 5 {
			tick(true)
		}
		step()
		r.sameAs(ag, "before")
		g.err = errors.New("connection refused")
		throttled := false
		for range 12 {
			tick(asked)
			a := ag.Info().Gate
			if a.State != enforce.StateFunded || a.Action == enforce.ActionDropped {
				t.Fatalf("silent at period %d: %+v", n, a)
			}
			throttled = throttled || a.Reason == enforce.ReasonMeterSilent
		}
		if throttled != asked {
			t.Fatalf("asked %v, throttled %v: %+v", asked, throttled, ag.Info().Gate)
		}
		g.err = nil
		for range 3 {
			step()
			if a := ag.Info().Gate; a.State != enforce.StateFunded {
				t.Fatalf("asked %v, answering: %+v", asked, a)
			}
		}
		for range 5 {
			tick(true)
			step()
			r.sameAs(ag, "after")
			if a, q := ag.Info().Gate.Inputs, r.payee().Info().Gate.Inputs; a.OwedSat != q.OwedSat {
				t.Fatalf("period %d: agent %+v, payee %+v", n, a, q)
			}
		}
	}
}

// A payer whose meter gives nothing for the last k periods before a price
// change, and everything in the one after, is billed its late use at the new
// price. Having paid that it is funded again and stays so, at the payee, at
// an agent that followed, and at one started afterwards.
func TestLateUseOverPriceChange(t *testing.T) {
	t.Parallel()
	dear, cheap := summary.Price{Per: 1_000, Sat: 3}, summary.Price{Per: 5_000, Sat: 1}
	for _, c := range []struct {
		name          string
		before, after summary.Price
	}{{"cut", dear, cheap}, {"rise", cheap, dear}} {
		for k := uint64(1); k <= 6; k++ {
			if raceOn && k != 2 {
				continue
			}
			t.Run(fmt.Sprintf("%s %d", c.name, k), func(t *testing.T) {
				t.Parallel()
				r := priceRigWith(t, c.before, c.after, func(c *contract.Contract) {
					c.Settlement.ReconciliationToleranceBp = 100
					c.Enforcement.LapseAction = contract.LapseDrop
				})
				ag, at := newTestAgent(t, r, r.payee()), 0
				var late *Agent
				for n := uint64(1); n <= 70; n++ {
					bp := uint64(10_000)
					switch {
					case n > 20-k && n <= 20:
						bp = 0
					case n == 21:
						bp *= k + 1
					}
					r.period(n, lossBytes, bp)
					r.mine()
					at = r.follow(ag, at)
					if n < 25 {
						continue
					}
					if late == nil {
						late = newTestAgent(t, r, r.payee())
					}
					r.follow(late, at-1)
					r.sameAs(ag, fmt.Sprintf("period %d", n))
					r.sameAs(late, fmt.Sprintf("period %d, started late", n))
					i := r.payee().Info()
					for _, in := range []enforce.Inputs{i.Gate.Inputs, ag.Info().Gate.Inputs, late.Info().Gate.Inputs} {
						if in.OwedSat != i.Floor {
							t.Fatalf("period %d: owed %d with all use settled at %d", n, in.OwedSat, i.Floor)
						}
					}
				}
			})
		}
	}
}

// A payer away over a price change: an agent without history, started
// meanwhile, and a payee on a state file from before its own rating was kept,
// rate each period since the last reconciled one at its own price.
func TestBacklogOverPriceChange(t *testing.T) {
	t.Parallel()
	dear, cheap := summary.Price{Per: 1_000, Sat: 3}, summary.Price{Per: 5_000, Sat: 1}
	for _, p := range [][2]summary.Price{{dear, cheap}, {cheap, dear}} {
		for k := uint64(1); k <= 6; k++ { // periods away before the change
			if raceOn && k != 2 {
				continue
			}
			t.Run("", func(t *testing.T) {
				t.Parallel()
				r := priceRig(t, p[0], p[1])
				n := uint64(1)
				for ; n <= 20-k; n++ {
					r.period(n, lossBytes, 10_000)
				}
				for ; n <= 23; n++ {
					r.cum["payer"] += lossBytes
					r.payerGone(n)
				}
				was := r.payee().Info().Gate
				same := func(when string, got enforce.Status) {
					t.Helper()
					if (got.State == enforce.StateFunded) != (was.State == enforce.StateFunded) || got.Inputs.OwedSat != was.Inputs.OwedSat || got.Inputs.LookaheadSat != was.Inputs.LookaheadSat {
						t.Fatalf("%d periods before the change, %s: %s %+v, want %s %+v", k, when, got.State, got.Inputs, was.State, was.Inputs)
					}
				}
				ag := newTestAgent(t, r, r.payee())
				at := r.follow(ag, len(r.reads))
				same("agent", *ag.Info().Gate)
				r.link.Close()
				r.sv.Close()
				r.editPayee(func(sn map[string]any) { delete(sn, "forgiven") })
				var err error
				if r.sv, err = NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "payee")); err != nil {
					t.Fatal(err)
				}
				q := r.payee()
				q.mu.Lock()
				owed, err := q.owedLocked()
				q.mu.Unlock()
				if err != nil || owed != was.Inputs.OwedSat {
					t.Fatalf("%d periods before the change, old file: owed %d, want %d: %v", k, owed, was.Inputs.OwedSat, err)
				}
				r.sv.Close()
				r.start()
				for ; n <= 34; n++ {
					r.period(n, lossBytes, 10_000)
					at = r.follow(ag, at)
				}
				r.sameAs(ag, "the payer back")
			})
		}
	}
}

// A meter that never answers after the agent starts: the agent has nothing to
// judge by, holds as long, throttles and never drops.
func TestAgentMeterNeverAnswers(t *testing.T) {
	t.Parallel()
	r := lateRig(t, 20, false)
	ag := newTestAgent(t, r, r.payee())
	ag.cfg.Metered = true
	p := NewPoller(&gauge{err: errors.New("connection refused")})
	terms := enforce.TermsOf(r.payer.Contract())
	from, hold := r.clock.Now(), terms.Period+terms.StaleHold()
	for r.clock.Now().Sub(from) < 5*hold {
		if err := ag.Follow(r.ctx); err != nil {
			t.Fatal(err)
		}
		_ = p.FeedAgent(r.ctx, ag)
		g, on := ag.Info().Gate, r.clock.Now().Sub(from)
		if g.State != enforce.StateFunded || g.Action == enforce.ActionDropped || (on > hold) != (g.Action == enforce.ActionThrottled) {
			t.Fatalf("%v on, hold %v: %+v", on, hold, g)
		}
		r.clock.Set(r.clock.Now().Add(5 * time.Second))
	}
}

// An agent whose meter loses four records in a row, and then reads one whose
// cumulative makes up for them, counts that use once, at its own price: also
// when it closes all those periods in one go, has started without the history,
// or starts afterwards and reads a history that lacks them.
func TestAgentLostRecords(t *testing.T) {
	t.Parallel()
	dear, cheap := summary.Price{Per: 1_000, Sat: 3}, summary.Price{Per: 5_000, Sat: 1}
	for _, p := range [][2]summary.Price{{dear, dear}, {dear, cheap}, {cheap, dear}} {
		for _, from := range []uint64{15, 18, 21} { // the price changes after 20
			for _, start := range []string{"from the start", "no history", "after"} {
				for _, how := range []string{"at once", "closed first", "one by one"} {
					if start == "after" && how != "at once" {
						continue
					}
					t.Run(fmt.Sprintf("%v %d %s %s", p, from, start, how), func(t *testing.T) {
						if from != 18 || p[0] == p[1] {
							alikeTest(t)
						}
						t.Parallel()
						r := priceRig(t, p[0], p[1])
						var ag *Agent
						at := 0
						for n := uint64(1); n <= from+12; n++ {
							r.period(n, lossBytes/2+n*40_000, 10_000)
							r.mine()
							if start == "no history" && n < 8 || start == "after" && n < from+4 {
								continue
							}
							if ag == nil {
								ag = newTestAgent(t, r, r.payee())
								switch start {
								case "no history":
									at = len(r.reads)
								case "after":
									for _, rd := range r.reads[:from-1] {
										if err := ag.Ingest(rd); err != nil {
											t.Fatal(err)
										}
									}
									at = int(from) + 3
								}
							}
							switch {
							case n >= from && n < from+4:
								at = len(r.reads) // lost
								if how != "one by one" {
									continue
								}
							case n == from+4 && how == "closed first":
								if err := ag.Ingest(r.reads[at]); err != nil {
									t.Fatal(err)
								}
								at++
								ag.mu.Lock()
								ag.closePeriodsLocked()
								ag.mu.Unlock()
							}
							was := uint64(0)
							if ag.m != nil {
								was = ag.m.Closed()
							}
							at = r.follow(ag, at)
							if n == from+4 && how == "at once" && ag.m.Closed() < was+5 {
								t.Fatalf("the run proves nothing: closed %d, then %d", was, ag.m.Closed())
							}
							r.sameAs(ag, fmt.Sprintf("period %d", n))
							if a, q := ag.Info().Gate.Inputs, r.payee().Info().Gate.Inputs; a.OwedSat != q.OwedSat {
								t.Fatalf("period %d: agent %+v, payee %+v, lift %v", n, a, q, ag.lift)
							}
						}
					})
				}
			}
		}
	}
}

// The payee's meter is out, and the agent's loses records as that begins, which
// a later cumulative makes up for, and again as the payee counts the use of its
// outage at once. The agent takes neither for use it lacks.
func TestAgentLostRecordsPayeeOut(t *testing.T) {
	t.Parallel()
	price := summary.Price{Per: 1_000, Sat: 3}
	const out, back = 10, 18                    // the payee's meter reads nothing of out..back-1
	for lost := uint64(5); lost <= 10; lost++ { // the first record
		for _, asOne := range []bool{false, true} { // one cumulative, or each record
			t.Run(fmt.Sprintf("%d %v", lost, asOne), func(t *testing.T) {
				if lost != 6 {
					alikeTest(t)
				}
				t.Parallel()
				r := priceRig(t, price, price)
				ag, at, held := newTestAgent(t, r, r.payee()), 0, []meter.Reading(nil)
				for n := uint64(1); n <= back+12; n++ {
					if n >= out && n < back {
						r.cum["payee"] += lossBytes
						r.cum["payer"] += lossBytes
						rd := r.reading("payee", n, lossBytes)
						r.reads, held = append(r.reads, rd), append(held, rd)
						if _, err := r.payer.Ingest(r.reading("payer", n, lossBytes)); err != nil {
							t.Fatal(err)
						}
						_, end, _ := summary.PeriodBounds(r.c, n)
						r.clock.Set(end.Add(3 * time.Second))
						r.step()
					} else {
						for _, rd := range held {
							if asOne {
								break
							}
							if _, err := r.payee().Ingest(rd); err != nil {
								t.Fatal(err)
							}
						}
						held = nil
						r.period(n, lossBytes, 10_000)
					}
					r.mine()
					if n >= lost && n < out+2 || n >= back-2 && n < back+2 {
						at = len(r.reads)
					}
					at = r.follow(ag, at)
					if a, q := ag.Info().Gate.Inputs, r.payee().Info().Gate.Inputs; n >= back && a.OwedSat > q.OwedSat {
						t.Fatalf("period %d: agent %+v, payee %+v, lift %v", n, a, q, ag.lift)
					}
					if n < back+3 {
						continue
					}
					r.sameAs(ag, fmt.Sprintf("period %d", n))
					if a, q := ag.Info().Gate.Inputs, r.payee().Info().Gate.Inputs; a.OwedSat != q.OwedSat {
						t.Fatalf("period %d: agent %+v, payee %+v, lift %v", n, a, q, ag.lift)
					}
				}
			})
		}
	}
}

// A payer stops signing just before a price change, and the agent's meter
// loses the records around it. An agent that starts again once a cumulative
// has made up for them rates each period's use at its own price.
func TestAgentLostRecordsPriceChange(t *testing.T) {
	t.Parallel()
	dear, cheap := summary.Price{Per: 1_000, Sat: 3}, summary.Price{Per: 5_000, Sat: 1}
	for _, p := range [][2]summary.Price{{dear, cheap}, {cheap, dear}} {
		for gone := uint64(17); gone <= 20; gone++ { // the first period not signed
			t.Run(fmt.Sprintf("%v %d", p, gone), func(t *testing.T) {
				t.Parallel()
				r := priceRig(t, p[0], p[1])
				var left []meter.Reading // those not lost
				for n := uint64(1); n <= 24; n++ {
					if n < gone {
						r.period(n, lossBytes, 10_000)
					} else {
						r.payerGone(n)
					}
					if n < gone || n > 21 {
						left = append(left, r.reading("payee", n, lossBytes))
					}
				}
				ag := newTestAgent(t, r, r.payee())
				ag.cfg.Metered = true
				r.follow(ag, len(r.reads)) // the contract
				for _, rd := range left {
					if err := ag.Ingest(rd); err != nil {
						t.Fatal(err)
					}
				}
				for n := uint64(24); n <= 30; n++ {
					if n > 24 {
						r.payerGone(n)
						if err := ag.Ingest(r.reading("payee", n, lossBytes)); err != nil {
							t.Fatal(err)
						}
					}
					r.clock.Set(r.clock.Now().Add(time.Second))
					ag.meterRead(true, r.clock.Now(), meter.Position{All: true})
					ag.MeterAnswered(nil)
					r.follow(ag, len(r.reads))
					if a, q := ag.Info().Gate.Inputs, r.payee().Info().Gate.Inputs; !ag.joined || a.OwedSat != q.OwedSat {
						t.Fatalf("period %d: joined %v, agent %+v, payee %+v", n, ag.joined, a, q)
					}
				}
			})
		}
	}
}
