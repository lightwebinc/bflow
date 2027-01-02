package station

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lightwebinc/bflow/internal/enforce"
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
	// earlyTo is the period through which that is, or the one it joined at.
	// reports is what the payee reported of the last periods.
	earlyTo uint64
	reports map[uint64]map[string]uint64
	// silence is the meter's, silent the cause once it has passed the hold.
	silence  Silence
	silent   string
	answered bool
	// joinSeg is the price segment of the period it joined at.
	joinSeg int
	// meterAt is how far the meter has read, wait how long the agent has
	// waited for it (downtime.go), failing that its last poll gave no usable
	// answer. None is kept over a restart: meanwhile the agent acts on what
	// the payee reported.
	meterAt meterAt
	wait    *ownWait
	failing bool
	// lateUse is the use of earlier periods its closed ones counted.
	lateUse map[string]uint64
}

func (a *Agent) now() time.Time { return a.cfg.Now() }

func (a *Agent) take(r meter.Reading) error { return a.Ingest(r) }

// takes reports whether the agent's meter takes r now, as Station.takes.
func (a *Agent) takes(r meter.Reading) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.m == nil || takesNow(r, a.m, a.c, a.cfg.Now())
}

// meterRead is Station.meterRead for the agent's meter.
func (a *Agent) meterRead(answered bool, asked time.Time, pos meter.Position) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.c != nil {
		a.wait = a.meterAt.took(a.wait, pollOf(a.c, a.cfg.Now(), answered, asked, pos))
	}
}

// errBehind: the meter answers, and did not catch up in the time a payee waits
// for its own (ownWait.over).
var errBehind = errors.New("it has not read up to the present")

// behindLocked reports whether the meter still reads what there was when the
// agent asked. One that has read all but the last period that ended is not:
// its answer may be out at every step. Once the wait for it is over the payee closes its periods short
// and bills what it has. The agent does not: it goes by the payee's account
// (reportedOwedLocked), throttled as with a silent meter (MeterAnswered),
// until it has read them.
func (a *Agent) behindLocked() bool {
	if a.wait == nil {
		return false
	}
	n := endedAt(a.c, a.cfg.Now())
	if n < 2 {
		return false
	}
	_, end, err := summary.PeriodBounds(a.c, n-1)
	if err != nil {
		return true
	}
	ok, gaveUp := a.meterAt.past(end, end, false)
	return !ok || gaveUp
}

// meterPastLocked is Station.meterPastLocked for the agent's meter.
func (a *Agent) meterPastLocked(n uint64, end time.Time) bool {
	due := end.Add(a.cfg.Grace)
	if !a.meterAt.can {
		return a.silence.Covers(due)
	}
	ok, gaveUp := a.meterAt.past(end, due, a.m.Reached(n))
	return ok && !gaveUp
}

// spentBy is the use of the recent periods for the expected spend: what the
// payee's signed summaries report, and what the agent's own meter counted.
type spentBy struct {
	last           uint64 // the last period reported
	reported, mine map[uint64]uint64
}

func (s *spentBy) put(m *map[uint64]uint64, n, sat uint64) {
	if *m == nil {
		*m = map[uint64]uint64{}
	}
	(*m)[n] = sat
	for q := range *m {
		if q+enforce.DefaultSpendPeriods <= n {
			delete(*m, q)
		}
	}
}

func (s *spentBy) report(n, sat uint64) {
	s.last = max(s.last, n)
	s.put(&s.reported, n, sat)
}

func (s *spentBy) own(n, sat uint64) { s.put(&s.mine, n, sat) }

// Expected is the largest use of a recent period the payee reported. A period
// in which the payee counted use of earlier ones shows more than it used, and
// its summary does not say so: the agent's own count is taken when it is
// less. One that counted nothing (it was not there yet) says nothing. Of the
// periods after through its own count is still to come: they wait for it.
func (s *spentBy) Expected(through uint64) uint64 {
	var most uint64
	for n, sat := range s.reported {
		if n+enforce.DefaultSpendPeriods <= s.last || n > through {
			continue
		}
		if own := s.mine[n]; own > 0 {
			sat = min(sat, own)
		}
		most = max(most, sat)
	}
	return most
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
	past := a.silence.Poll(now, err, SilentHold(a.c)) || a.meterAt.over
	a.failing = err != nil
	if err == nil && a.meterAt.over {
		err = errBehind
	}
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
	if a.reports == nil {
		a.reports = map[uint64]map[string]uint64{}
	}
	a.reports[n] = a.use[n]
	delete(a.reports, n-min(n, keptReports))
	if sat, err := unitsUse(a.c, n, a.use[n], a.sched); err == nil {
		a.spend.report(n, sat)
	}
}

// keptReports is how many of the payee's reports an agent keeps.
const keptReports = 64

// joinLocked joins the channel once this side has closed what the parties
// reconciled, but for the last period: a meter that has something new at every
// poll is past a period only once it reads records of the next. What it lacks
// of that one is part of the lift, and its record takes the place when it
// comes.
func (a *Agent) joinLocked() {
	last, closed := a.rec.Last(), a.m.Closed()
	if a.joined || closed+1 < last {
		return
	}
	a.joined = true
	a.earlyLocked()
	want, n := map[string]uint64{}, last
	if lat := a.rec.Latest(); last > 0 && lat != nil {
		want = lat.Units()
	}
	f := &a.forgiven
	said := map[string]uint64{} // since the last period worked through
	for _, p := range f.sums {
		said = plus(said, p.use)
	}
	for ; n <= closed && a.use[n+1] != nil; n++ {
		want, said = plus(want, a.use[n+1]), plus(said, a.use[n+1])
	}
	known := len(f.past) > 0
	if known { // and what this side counted beyond it
		for d := range f.past[len(f.past)-1].own {
			want[d] = max(want[d], f.expected(d, said[d]))
		}
	}
	if !allZero(a.lift) {
		a.logLocked("meter", "this agent's meter does not hold all the use reconciled through period %d: it goes on from there", last)
	}
	has, lift := a.ownLocked(a.m.Used(n)), map[string]uint64{}
	for d, w := range want {
		if h := has[d]; w > h && !derived(d) && priced(d, a.sched) {
			lift[d] = w - h
		}
	}
	if len(lift) == 0 {
		return // it has the whole history, or what it lacks is settled
	}
	if a.m.Join(n) != nil {
		return
	}
	a.liftLocked(n, lift)
	if known {
		if err := f.fill(last, closed, lift, a.use, a.c, a.sched); err != nil {
			a.logLocked("error", "the meter joins at period %d: %v", last, err)
		}
		return
	}
	// What it takes from the parties has the price they gave it: what is
	// settled the floor, each period reported since its own.
	f.Sat, f.Rem, f.sums, f.past = 0, 0, nil, nil
	own, held := a.ownLocked(a.m.Through(n)), map[string]uint64{}
	for d, w := range want {
		if !derived(d) && priced(d, a.sched) {
			held[d] = w - min(own[d], w)
		}
	}
	if err := f.start(a.c, a.sched, last, a.rec.Latest(), max(closed, n), plus(own, held), func(k uint64) map[string]uint64 { return a.use[k] }); err != nil {
		a.logLocked("error", "the meter joins at period %d: %v", last, err)
		return
	}
	f.hold(held, a.lateUse)
	at := plus(own, held)
	for k := last + 1; k <= n; k++ {
		at = less(at, a.use[k])
	}
	f.note(at, nil)
	f.floor = 0
	if last > 0 {
		f.floor, _ = a.rateLocked(a.rec.Latest())
	}
	prev := f.floor
	f.Prev = &prev
}

// reportedOwedLocked is what is owed by the payee's account alone: the settled
// floor and the use it reported since, each period's at its own price.
func (a *Agent) reportedOwedLocked() (uint64, error) {
	var owed uint64
	n := a.rec.Last()
	if lat := a.rec.Latest(); n > 0 && lat != nil {
		floor, err := a.rateLocked(lat)
		if err != nil {
			return 0, err
		}
		owed = floor
	}
	for n++; a.use[n] != nil; n++ {
		sat, err := unitsUse(a.c, n, a.use[n], a.sched)
		if err != nil {
			return 0, err
		}
		owed = satAdd(owed, sat)
	}
	return owed, nil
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
	now, through := a.m.Early()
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
	// What one cumulative made up for may also be of periods after: as much as
	// the payee reported of them.
	for n := a.earlyTo + 1; n <= through; n++ {
		if a.reports[n] == nil {
			over = nil
		}
		over = less(over, a.reports[n])
	}
	a.early, a.earlyTo = now, through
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
// late is the use of earlier periods that n counted.
func (a *Agent) ownCloseLocked(n uint64, late map[string]uint64) {
	a.earlyLocked()
	a.lateUse = plus(a.lateUse, late)
	if err := a.forgiven.closeLate(n, a.ownLocked(a.m.ClosedUnits()), a.lateUse, a.c, a.sched); err != nil {
		a.logLocked("error", "period %d: %v", n, err)
		return
	}
	a.settleLocked()
}

// settleLocked works through the reconciled periods this agent has closed.
// What they settle beyond its own meter is use the payer reported late, from
// before the agent started, or of which its own record is still to come: it is
// missing, and a record of it that comes later takes its place.
func (a *Agent) settleLocked() {
	a.earlyLocked()
	f := &a.forgiven
	closed := a.m.Closed()
	f.lateUse = func(n uint64) map[string]uint64 {
		return plus(a.lateUse, less(a.m.Used(n), a.m.Through(n)))
	}
	f.settle(closed, a.c, a.sched)
	if allZero(f.lacked) || a.m.Join(closed) != nil {
		return
	}
	a.liftLocked(closed, f.lacked)
	f.lacked = nil
}

// liftLocked adds to the lift what the meter lacks of the periods through n,
// where it has just joined. What came early has filled the lift so far, and
// fills no more of it.
func (a *Agent) liftLocked(n uint64, lacked map[string]uint64) {
	a.lift, a.joinSeg, a.earlyTo = plus(plus(a.lift, less(a.early, a.lift)), lacked), segmentOf(a.c, n), max(a.earlyTo, n)
}

// owedLocked is owed(c) on this agent's meter, as Station.owedLocked.
func (a *Agent) owedLocked() (uint64, error) {
	if a.m == nil {
		return 0, fmt.Errorf("%w: no contract", ErrState)
	}
	a.earlyLocked()
	return a.forgiven.Rate.sat(a.ownLocked(a.m.Units()), a.c, a.sched)
}
