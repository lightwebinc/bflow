package station

import (
	"encoding/json"
	"fmt"

	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// agentMeter is how the agent's own meter stands to the channel's. An agent
// keeps nothing, so each start is a late one: it joins the channel once it
// has read the tee to its end and closed every period due, and decides
// nothing against the payer before. What its meter then lacks of the use the
// parties reconciled, and of what the payee reported since, it takes from
// them (lift): owed is never less than that, and the use it meters itself
// comes on top. A source that gives it the history afterwards replaces the
// lift, and only what goes beyond it adds to owed.
type agentMeter struct {
	joined bool
	lift   map[string]uint64
	early  map[string]uint64 // of the meter's Early, taken into account
	// silence is the meter's, silent the cause once it has passed the hold.
	silence  Silence
	silent   string
	answered bool
	// joinSeg is the price segment of the period it joined at.
	joinSeg int
}

// MeterAnswered tells the agent how the last poll of its meter went, as
// Station.MeterAnswered: past SilentHold of failed polls its gate shows no
// better than throttled until the meter answers, and never drops for it. An
// agent keeps no state, so a restart starts a new hold.
func (a *Agent) MeterAnswered(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.c == nil {
		return
	}
	now := a.cfg.Now()
	past := a.silence.Poll(now, err, SilentHold(a.c))
	a.answered = a.answered || err == nil
	switch {
	case err == nil && a.silent != "":
		a.silent = ""
		a.logLocked("meter", "the configured meter answers again")
	case err != nil && (past || a.silent != ""):
		cause := SilentCause(err)
		if cause == a.silent {
			return
		}
		a.silent = cause
		a.logLocked("meter_silent", "the configured meter has given no usable answer since %s (%s): %v. The gate is throttled until it does", fmtTime(a.silence.Since), cause, err)
	}
	a.holdLocked(now)
}

// Ingest feeds a reading from the agent's own meter adapter. Before the
// contract is known, and while the periods before it are not closed, a
// reading is held.
func (a *Agent) Ingest(r meter.Reading) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.m == nil || !a.waiting.empty() || a.waiting.ahead(r, a.m, a.c, a.cfg.Now()) {
		a.waiting.add(r)
		return nil
	}
	_, err := a.m.Ingest(r)
	return err
}

// reportedLocked takes the use of period n from the payee's signed summary.
// expected_period_spend is read from it, as the payee reads its own: the
// agent's meter may start late, or get its history at once.
func (a *Agent) reportedLocked(n uint64, env json.RawMessage) {
	if n <= a.reported {
		return
	}
	ms, err := storedSummary(env, nil)
	if err != nil {
		return
	}
	leaves, err := summaryLeaves(ms)
	if err != nil {
		return
	}
	a.reported, a.use[n] = n, meter.Deltas(leaves)
	if use, err := periodUse(a.c, n, leaves, a.sched); err == nil {
		a.spend.Add(use)
	}
}

// joinLocked joins the channel once this side has closed what the parties
// reconciled.
func (a *Agent) joinLocked() {
	last, closed := a.rec.Last(), a.m.Closed()
	if a.joined || closed < last {
		return
	}
	a.joined, a.forgiven.raise = true, true
	want, n := map[string]uint64{}, last
	if lat := a.rec.Latest(); last > 0 && lat != nil {
		want = lat.Units()
	}
	for ; n < closed && a.use[n+1] != nil; n++ {
		for d, u := range a.use[n+1] {
			want[d] = satAdd(want[d], u)
		}
	}
	has, lift := a.m.Through(n), map[string]uint64{}
	for d, w := range want {
		if h := has[d]; w > h && !derived(d) {
			lift[d] = w - h
		}
	}
	if len(lift) == 0 {
		return // it has the whole history
	}
	if a.m.Join(n) != nil {
		return
	}
	a.lift, a.joinSeg = lift, segmentOf(a.c, n)
	// What it takes from the parties has the price they gave it: what is
	// settled the floor, each period reported since its own.
	f := &a.forgiven
	f.Sat, f.Rem, f.sums = 0, 0, nil
	if err := f.start(a.c, a.sched, last, a.rec.Latest(), closed, a.ownLocked(a.m.ClosedUnits()), func(k uint64) map[string]uint64 { return a.use[k] }); err != nil {
		a.logLocked("error", "the meter joins at period %d: %v", last, err)
		return
	}
	f.floor = 0
	if last > 0 {
		f.floor, _ = a.rateLocked(a.rec.Latest())
	}
	prev := f.floor
	f.Prev = &prev
	a.logLocked("meter", "this agent's meter does not hold all the use reconciled through period %d: it goes on from there", last)
}

// ownLocked is units of this agent's meter with what it lacked when it joined
// the channel.
func (a *Agent) ownLocked(units map[string]uint64) map[string]uint64 {
	for d, l := range a.lift {
		units[d] = satAdd(units[d], l-min(a.early[d], l))
	}
	return units
}

// earlyLocked takes into account the readings from before the agent joined
// that have come since: they are no use of this period. What they add beyond
// the lift is a metering difference the payer has had, forgiven up to the
// tolerance of their use, at the highest of the contract's prices.
func (a *Agent) earlyLocked() {
	if a.lift == nil {
		return
	}
	now := a.m.Early()
	use, over := map[string]uint64{}, map[string]uint64{}
	for d, e := range now {
		if was := a.early[d]; e > was {
			use[d] = e - was
			over[d] = e - min(e, max(was, a.lift[d]))
		}
	}
	if len(use) == 0 {
		return
	}
	a.early = now
	var most uint64
	for i := 0; i <= len(a.c.Segments); i++ {
		if sc, err := segmentSchedule(a.c, i, a.sched); err == nil {
			if sat, err := summary.RateUnits(use, summary.SegmentBase{}, sc); err == nil {
				most = max(most, sat)
			}
		}
	}
	sc, err := segmentSchedule(a.c, a.joinSeg, a.sched)
	if err != nil {
		return
	}
	if more, err := summary.RateUnits(over, summary.SegmentBase{}, sc); err == nil {
		a.forgiven.shift(a.joinSeg, more, over)
		a.forgiven.allow(most, a.c.Settlement.ReconciliationToleranceBp)
		a.forgiven.clamp()
	}
}

// ownCloseLocked records this agent's own cumulative at the close of n.
func (a *Agent) ownCloseLocked(n uint64) {
	a.earlyLocked()
	if err := a.forgiven.close(n, a.ownLocked(a.m.ClosedUnits()), a.c, a.sched); err != nil {
		a.logLocked("error", "period %d: %v", n, err)
		return
	}
	a.settleLocked()
}

// settleLocked works through the reconciled periods this agent has closed.
// What they settle beyond its own meter is use the payer reported late, from
// before the agent started: it was missing when it joined.
func (a *Agent) settleLocked() {
	f := &a.forgiven
	f.settle(a.m.Closed(), a.c, a.sched)
	if len(f.lacked) == 0 {
		return
	}
	if a.lift == nil && a.m.Join(a.m.Closed()) != nil {
		return
	}
	if a.lift == nil {
		a.joinSeg = segmentOf(a.c, a.m.Closed())
	}
	a.lift, f.lacked = plus(a.lift, f.lacked), nil
}

// owedLocked is owed(c) on this agent's meter, as Station.owedLocked.
func (a *Agent) owedLocked() (uint64, error) {
	if a.m == nil {
		return 0, fmt.Errorf("%w: no contract", ErrState)
	}
	a.earlyLocked()
	return a.forgiven.Rate.sat(a.ownLocked(a.m.Units()), a.c, a.sched)
}
