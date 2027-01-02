package station

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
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
	o, ok := r.p.a.(*onePage)
	if !ok || r.ag.Contract() == nil { // its meter is read once it has one
		_ = r.p.FeedAgent(r.ctx, r.ag)
		return
	}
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
// once, whether the period was settled before or after, and costs the payer none
// of what it was forgiven.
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
			if a, q := ag.Info().Gate.Inputs, r.payee().Info().Gate.Inputs; a.OwedSat != q.OwedSat || a.LookaheadSat > q.LookaheadSat {
				t.Fatalf("%d periods late, period %d: agent %+v, payee %+v", after, n, a, q)
			}
		}
	}
}

// chattyMeter has a record of another channel at every poll, so that no answer
// is empty. A slow one answers only when it is let.
type chattyMeter struct {
	meter.Adapter
	src  *source
	rec  func() any
	slow chan struct{} // nil: it answers at once
}

func (b *chattyMeter) Poll(ctx context.Context) ([]meter.Reading, error) {
	b.src.add(b.rec())
	rs, err := b.Adapter.Poll(ctx)
	if b.slow != nil {
		<-b.slow
	}
	return rs, err
}

func (b *chattyMeter) Position() (meter.Position, bool) {
	return b.Adapter.(meter.Positioned).Position()
}

// An agent started again on a running channel, whose meter has something new
// at every poll, answering at once or later than a tick waits for, takes up
// its own count: a payer that pays is served throughout, and one that stops
// signing is cut off.
func TestAgentRestartOnBusyMeter(t *testing.T) {
	t.Parallel()
	for _, slow := range []bool{false, true} {
		t.Run(fmt.Sprintf("slow %v", slow), func(t *testing.T) {
			t.Parallel()
			r := newAgentRig(t, 2_400_000)
			period := r.c.Period()
			for range 40 {
				r.next(period / 4)
			}
			r.restart()
			busy := &chattyMeter{Adapter: r.p.a.(*onePage).Adapter, src: r.src}
			if slow {
				busy.slow = make(chan struct{})
			}
			others := atomic.Uint64{}
			now := atomic.Uint64{}
			now.Store(r.n)
			c := r.payer.Contract()
			busy.rec = func() any {
				return shaped(c, now.Load(), 1500, 1, 0, true, fmt.Sprintf("other%d", others.Add(1)))
			}
			r.p = NewPoller(busy)
			next := func() {
				r.next(period / 4)
				now.Store(r.n)
				if slow && r.p.out != nil { // after the tick: its answer is there at the next
					busy.slow <- struct{}{}
					for len(r.p.out) == 0 {
						time.Sleep(time.Millisecond)
					}
				}
			}
			for k := range 40 {
				next()
				if g := r.gate(); g.Action != enforce.ActionFunded {
					t.Fatalf("tick %d: %+v", k, g)
				}
			}
			if a, q := r.gate().Inputs, r.payee().Info().Gate.Inputs; !r.ag.joined || a.OwedSat+r.sat(1) < q.OwedSat || a.OwedSat > q.OwedSat || a.LookaheadSat != q.LookaheadSat {
				t.Fatalf("joined %v: agent %+v, payee %+v", r.ag.joined, a, q)
			}
			r.payerOff = true
			r.link.Close()
			for k := 0; r.gate().State == enforce.StateFunded; k++ {
				if next(); k > 60 {
					t.Fatalf("still %+v, payee %+v", r.gate(), r.payee().Info().Gate)
				}
			}
		})
	}
}

// An agent joins when its meter is not past the last period the parties
// reconciled. Whether it has read that period's record, reads it afterwards or
// never does, the use counts once, at its own price.
func TestAgentJoinsOneBehind(t *testing.T) {
	t.Parallel()
	dear, cheap := summary.Price{Per: 1_000, Sat: 3}, summary.Price{Per: 5_000, Sat: 1}
	for _, p := range [][2]summary.Price{{dear, cheap}, {cheap, dear}} {
		for _, last := range []uint64{19, 20, 21} { // the price changes after 20
			for _, gone := range []bool{false, true} { // the payer is, for the last period
				for _, rec := range []string{"read", "later", "never", "no history"} {
					t.Run(fmt.Sprintf("%d %v %s", last, gone, rec), func(t *testing.T) {
						if last != 20 {
							alikeTest(t)
						}
						t.Parallel()
						r := priceRig(t, p[0], p[1])
						for n := uint64(1); n <= last; n++ {
							if gone && n == last {
								r.cum["payer"] += lossBytes
								r.payerGone(n)
								continue
							}
							r.period(n, lossBytes, 10_000)
						}
						ag := newTestAgent(t, r, r.payee())
						ag.cfg.Metered = true
						ag.SetTee(stationTee{st: r.payee()})
						if err := ag.Follow(r.ctx); err != nil {
							t.Fatal(err)
						}
						take := func(rs []meter.Reading) {
							t.Helper()
							for _, rd := range rs {
								if err := ag.Ingest(rd); err != nil {
									t.Fatal(err)
								}
							}
						}
						// Records of the last period are all it has read, so
						// that is not past.
						reads := r.reads
						var mine meter.Reading
						if gone {
							mine = r.reading("payee", last, lossBytes)
						} else {
							mine, reads = reads[len(reads)-1], reads[:len(reads)-1]
						}
						if rec != "no history" {
							take(reads)
						}
						if rec == "read" {
							take([]meter.Reading{mine})
						}
						_, end, _ := summary.PeriodBounds(r.c, last)
						ag.meterRead(true, r.clock.Now(), meter.Position{Through: end})
						ag.MeterAnswered(nil)
						look := func(when string) {
							t.Helper()
							if err := ag.Follow(r.ctx); err != nil {
								t.Fatal(err)
							}
							a, q := ag.Info().Gate, r.payee().Info().Gate
							if !ag.joined || a.Inputs.OwedSat != q.Inputs.OwedSat || (a.State == enforce.StateFunded) != (q.State == enforce.StateFunded) {
								t.Fatalf("%s: joined %v, agent %s %+v, payee %s %+v", when, ag.joined, a.State, a.Inputs, q.State, q.Inputs)
							}
						}
						look("joined")
						if got := ag.m.Closed(); got != last-1 {
							t.Fatalf("the run proves nothing: closed %d", got)
						}
						if rec == "later" {
							take([]meter.Reading{mine})
							look("its record read")
						}
						r.clock.Set(r.clock.Now().Add(time.Second))
						ag.meterRead(true, r.clock.Now(), meter.Position{All: true})
						look("closed")
						if got := ag.m.Closed(); got != last {
							t.Fatalf("closed %d", got)
						}
						if gone {
							return
						}
						for n := last + 1; n <= last+6; n++ {
							r.period(n, lossBytes, 10_000)
							take(r.reads[len(r.reads)-1:])
							ag.meterRead(true, r.clock.Now(), meter.Position{All: true})
							look(fmt.Sprintf("period %d", n))
						}
					})
				}
			}
		}
	}
}

// A payee whose own meter was out for many periods counts their use in one. An
// agent that had counted it in time does not take that for use it lacks, also
// when it starts again, or its busy meter is a period behind, as the payee
// catches up.
func TestAgentPayeeMeterOut(t *testing.T) {
	t.Parallel()
	for _, every := range []int{0, 1, 3, 4} { // ticks between the agent's starts
		for _, busy := range []bool{false, true} {
			t.Run(fmt.Sprintf("starts %d busy %v", every, busy), func(t *testing.T) {
				if every != 4 || !busy {
					alikeTest(t)
				}
				t.Parallel()
				r := newAgentRig(t, 2_400_000)
				period, had, others := r.c.Period(), 0, 0
				start := func() {
					r.restart()
					if busy { // past a period once it has records of the next
						c := r.payer.Contract()
						r.p = NewPoller(&chattyMeter{Adapter: r.p.a.(*onePage).Adapter, src: r.src, rec: func() any {
							others++
							return shaped(c, r.n, 1500, 1, 0, true, fmt.Sprintf("other%d", others))
						}})
					}
				}
				for k := range 4 * 26 {
					out := k >= 4*6 && k < 4*16
					r.payeeSrc.set(func() { r.payeeSrc.down = out })
					if k == 4*6 || every > 0 && k > 4*6 && k%every == 0 {
						start()
					}
					r.next(period / 4)
					q := r.payee().Info().Gate
					if k < 4*16 || q.State != enforce.StateFunded {
						continue
					}
					had++
					// The payee's own may be of a period later than the agent's.
					if g := r.gate(); g != nil && g.Inputs.OwedSat > q.Inputs.OwedSat+r.sat(1) {
						t.Fatalf("tick %d: agent %+v, payee %+v, lift %v", k, g.Inputs, q.Inputs, r.ag.lift)
					}
				}
				if had < 20 {
					t.Fatalf("the run proves nothing: %d", had)
				}
				if a, q := r.gate().Inputs, r.payee().Info().Gate.Inputs; a.OwedSat > q.OwedSat {
					t.Fatalf("agent %+v, payee %+v", a, q)
				}
			})
		}
	}
}
