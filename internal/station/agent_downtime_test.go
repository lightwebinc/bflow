package station

import (
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
)

// agentRig is a catchRig followed by an agent whose own meter reads a source
// too.
type agentRig struct {
	*catchRig
	src  *source
	url  string
	ag   *Agent
	p    *Poller
	page bool // the agent reads one page a pass
	seen int  // records of the payee's source the agent's has
}

func newAgentRig(t *testing.T, use uint64) *agentRig {
	t.Helper()
	r := &agentRig{catchRig: newCatchRig(t, use), src: &source{page: 1000}}
	srv := httptest.NewServer(r.src)
	t.Cleanup(srv.Close)
	r.url = srv.URL + "/v1/usage/tee"
	r.restart()
	return r
}

// restart starts the agent's process again.
func (r *agentRig) restart() {
	r.t.Helper()
	r.ag = newTestAgent(r.t, r.rig, r.payee())
	r.ag.cfg.Metered = true
	r.p = r.poller(r.url)
	r.p.a = &onePage{Adapter: r.p.a}
}

// next passes d, and runs the daemons' pass and the agent's tick once.
func (r *agentRig) next(d time.Duration) {
	r.t.Helper()
	r.tick(d)
	r.payeeSrc.mu.Lock()
	recs := r.payeeSrc.recs[r.seen:]
	r.seen = len(r.payeeSrc.recs)
	r.payeeSrc.mu.Unlock()
	for _, rec := range recs {
		r.src.add(rec)
	}
	r.agentTick()
}

func (r *agentRig) agentTick() {
	r.ag.SetTee(CutTee{})
	if !r.off {
		r.ag.SetTee(stationTee{st: r.payee()})
	}
	_ = r.ag.Follow(r.ctx)
	o := r.p.a.(*onePage)
	for more := true; more; more = !r.page && !r.src.down && !r.p.pos.All {
		for o.left = 1; r.p.out != nil || o.left > 0; {
			_ = r.p.FeedAgent(r.ctx, r.ag) // no answer, past the page
		}
	}
}

func (r *agentRig) gate() *enforce.Status { return r.ag.Info().Gate }

// served fails when the agent cuts the payer off, or asks for more lookahead
// than one period's use.
func (r *agentRig) served(when string) {
	r.t.Helper()
	g := r.gate()
	if g == nil || g.State != enforce.StateFunded || g.Action == enforce.ActionDropped {
		r.t.Fatalf("%s, period %d: agent %+v, payee %+v", when, r.n, g, r.payee().Info().Gate)
	}
	if g.Inputs.LookaheadSat > r.sat(1) {
		r.t.Fatalf("%s, period %d: lookahead %d, want at most %d", when, r.n, g.Inputs.LookaheadSat, r.sat(1))
	}
}

// Starting the agent again and again puts off nothing: with a meter that does
// not answer, or reads a page a start, a payer that has stopped signing is cut
// off no later than one period after the payee does, and one that pays is not.
func TestAgentRestartsPutOffNothing(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"dead", "slow", "well"} {
		for _, every := range []time.Duration{0, 30 * time.Second, 60 * time.Second} {
			if raceOn && every != 30*time.Second {
				continue
			}
			t.Run(fmt.Sprintf("%s %v", kind, every), func(t *testing.T) {
				t.Parallel()
				r := newAgentRig(t, 2_400_000)
				period := r.c.Period()
				for range 20 {
					r.next(period / 4)
				}
				r.served("before")
				r.src.set(func() {
					r.src.down = kind == "dead"
					if kind == "slow" {
						r.src.page = 1
					}
				})
				r.page = kind == "slow"
				last := r.clock.Now()
				again := func() {
					if every > 0 && r.clock.Now().Sub(last) >= every {
						last = r.clock.Now()
						r.restart()
					}
				}
				for end := r.clock.Now().Add(12 * period); r.clock.Now().Before(end); {
					again()
					r.next(tickEvery)
					r.served("paying")
				}
				r.payerOff = true // gone for good
				r.link.Close()
				var payee time.Time
				for end := r.clock.Now().Add(30 * period); ; {
					again()
					r.next(tickEvery)
					now := r.clock.Now()
					if a, _ := r.feedAction(); payee.IsZero() && a != enforce.ActionFunded {
						payee = now
					}
					if g := r.gate(); g.State != enforce.StateFunded {
						return
					}
					if !payee.IsZero() && now.Sub(payee) > period+2*tickEvery || now.After(end) {
						t.Fatalf("still %+v, the payee stopped at %v, now %v", r.gate(), payee, now)
					}
				}
			})
		}
	}
}

// An outage of the agent's own meter, which then hands over its backlog a page
// a tick, costs a payer that pays nothing, and the agent then reads what the
// payee does.
func TestAgentMeterOutage(t *testing.T) {
	t.Parallel()
	for _, periods := range []int{2, 4, 8, 20} {
		if raceOn && periods != 4 {
			continue
		}
		t.Run(fmt.Sprint(periods), func(t *testing.T) {
			t.Parallel()
			r := newAgentRig(t, 2_400_000)
			period := r.c.Period()
			for range 20 {
				r.next(period / 4)
			}
			r.src.set(func() { r.src.down = true })
			for range 4 * periods {
				r.next(period / 4)
				r.served("out")
			}
			r.src.set(func() { r.src.down, r.src.page = false, 1 })
			r.page = true
			for range 40 * (periods + 2) {
				r.next(tickEvery)
				r.served("back")
			}
			for range 2 { // a record of this moment is read in the next tick
				r.next(tickEvery)
			}
			a, q := r.gate(), r.payee().Info().Gate
			if a.Inputs.OwedSat != q.Inputs.OwedSat || a.Inputs.LookaheadSat != q.Inputs.LookaheadSat || a.Action != enforce.ActionFunded {
				t.Fatalf("agent %+v, payee %+v", a, q)
			}
		})
	}
}

// The payee's downtime, or its meter's, costs the payer nothing at an agent
// whose own meter went on.
func TestAgentOverPayeeDowntime(t *testing.T) {
	t.Parallel()
	for _, what := range []string{"payee", "meter"} {
		for _, periods := range []int{2, 4, 8} {
			if raceOn && periods != 4 {
				continue
			}
			t.Run(fmt.Sprint(what, periods), func(t *testing.T) {
				t.Parallel()
				r := newAgentRig(t, 2_400_000)
				period := r.c.Period()
				for range 20 {
					r.next(period / 4)
				}
				if what == "payee" {
					r.kill()
				} else {
					r.payeeSrc.set(func() { r.payeeSrc.down = true })
				}
				for range 4 * periods {
					r.next(period / 4)
					// A payee whose meter stays away reports nothing, so
					// nothing is paid, and its own gate is throttled then.
					if a, _ := r.feedAction(); !r.off && a != enforce.ActionFunded {
						continue
					}
					if g := r.gate(); g.State != enforce.StateFunded {
						t.Fatalf("down, period %d: %+v", r.n, g)
					}
				}
				if what == "payee" {
					r.back()
				} else {
					r.payeeSrc.set(func() { r.payeeSrc.down = false })
				}
				if what == "meter" {
					r.next(tickEvery) // the payer signs for what was reported
					r.next(tickEvery)
				}
				for range 60 {
					r.next(tickEvery)
					r.served("back")
				}
			})
		}
	}
}

// A record of the agent's meter that comes after its period closed is counted
// once, whether the period was settled before or after.
func TestAgentLateRecord(t *testing.T) {
	t.Parallel()
	for _, after := range []uint64{0, 1, 2} { // periods it is late
		r := lateRig(t, 10, false)
		ag, at := newTestAgent(t, r, r.payee()), 0
		at = r.follow(ag, at)
		held, from := []meter.Reading(nil), uint64(0)
		for n := uint64(11); n <= 24; n++ {
			r.period(n, lossBytes, lossWithin)
			if n == 12 {
				held, from, at = r.reads[at:], n, len(r.reads)
				if after > 0 {
					r.follow(ag, at)
				} else { // closes n, and has the record before it reads of its end
					ag.mu.Lock()
					ag.closePeriodsLocked()
					ag.mu.Unlock()
				}
			}
			if held != nil && n >= from+after {
				for _, rd := range held {
					if err := ag.Ingest(rd); err != nil {
						t.Fatal(err)
					}
				}
				held = nil
			}
			at = r.follow(ag, at)
			if n < 16 {
				continue
			}
			r.sameAs(ag, "after")
			// Before what is forgiven, of which a late record costs some.
			a, q := ag.Info().Gate.Inputs, r.payee().Info().Gate.Inputs
			if a.OwedSat+ag.forgiven.Sat != q.OwedSat+r.payee().Info().Forgiven || a.LookaheadSat > q.LookaheadSat {
				t.Fatalf("%d periods late, period %d: agent %+v, payee %+v", after, n, a, q)
			}
		}
	}
}
