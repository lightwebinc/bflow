package station

import (
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// A station that was down, or whose meter was, comes back to periods that
// ended meanwhile. Three rules keep that from costing the payer:
//
//   - A period that ended stays open until the meter has read its source past
//     the period's end (meterPastLocked), for SilentHold at most while the
//     meter gets no further (ownWait).
//   - What the payer could not see reconciled because of it is not held
//     against the payer, for SilentHold at most (backlogLocked).
//   - Use that is counted in a later period than its own counts as that of
//     the periods it is of in the expected spend (spendLocked).

// meterAt is how far the channel's meter has read, in memory: a new process
// knows nothing until its first answer.
type meterAt struct {
	can     bool      // the meter can say
	all     time.Time // everything its source had at this time is read
	through time.Time // the latest end of a record read
	asked   time.Time // the last poll
	lag     bool      // an answer has been compared with ownWait.Lag
	over    bool      // the wait for it is (ownWait.over)
}

// ownWait is the time a station has waited for its own meter since that
// last had read everything there was. It is in the state file, so that
// restarts do not begin it again. It counts while the station runs, and each
// further start counts a share of the hold (startCharge).
type ownWait struct {
	// Used is the time since the meter last got further, Total all of it.
	Used  time.Duration `json:"used"`
	Total time.Duration `json:"total"`
	// Lag is the least the newest record read was behind the clock; 0 for none
	// yet. At is when it was last compared: the time down since is added, as
	// nothing could be read in it.
	Lag time.Duration `json:"lag,omitempty"`
	At  time.Time     `json:"at"`
}

// maxWaitHolds caps the wait, in holds, for a meter that does get further.
const maxWaitHolds = 8

func (w *ownWait) over(hold time.Duration) bool {
	return w != nil && (w.Used > hold || w.Total > maxWaitHolds*hold)
}

// positioned reports whether a knows its position.
func positioned(a meter.Adapter) bool {
	p, ok := a.(meter.Positioned)
	if ok {
		_, ok = p.Position()
	}
	return ok
}

// pollAt is one poll of a meter and its outcome: pos came with the answer,
// whose readings were taken.
type pollAt struct {
	answered   bool
	asked, now time.Time
	pos        meter.Position
	ended      time.Time     // the end of the last period that has ended
	hold       time.Duration // the wait for a meter that gets no further
	period     time.Duration
}

// took notes a poll, and returns w, the wait until then (nil: none), after it.
//
// The wait ends when the meter has read everything, or through the last
// period that has ended. Until then it gets further when it comes nearer to
// now than it was. One that creeps on more slowly than the clock does not,
// nor one that goes back, or to and fro, or one that reads again after each
// start what it had read before. So a period is past at the latest at its end
// plus one hold, plus, for a meter that does get further, the lag at the
// first answer, or maxWaitHolds holds if that is longer.
func (m *meterAt) took(w *ownWait, p pollAt) *ownWait {
	first := !m.can
	gap := min(max(p.now.Sub(m.asked), 0), p.hold/4) // as Silence counts
	m.can, m.asked = true, p.now
	newest := p.pos.Newest(p.now.Add(p.period))
	if p.answered {
		if p.pos.All && p.asked.After(m.all) {
			m.all = p.asked
		}
		if newest.After(m.through) {
			m.through = newest
		}
		// Any flow's record through the last ended period will do. A busy
		// meter never says that it has read everything, and while this channel
		// is idle none of the records is its own: the time each period's
		// records take to come would add up to the whole wait.
		if p.pos.All || !newest.Before(p.ended) {
			m.over = false
			return nil
		}
	}
	switch {
	case w == nil:
		w, gap = &ownWait{}, 1 // it begins
	case first:
		c := *w
		w, gap = &c, p.hold/startCharge
		if w.Lag > 0 {
			w.Lag += max(p.now.Sub(w.At), 0)
		}
	default:
		c := *w
		w = &c
	}
	w.Used += gap
	w.Total += gap
	if p.answered && !newest.IsZero() {
		lag := max(p.now.Sub(newest), 1)
		if m.lag && lag < w.Lag {
			w.Used = 0 // not for the first answer: the time down is a guess
		}
		m.lag = true
		if w.Lag == 0 || lag < w.Lag {
			w.Lag = lag
		}
	}
	w.At = p.now
	m.over = w.over(p.hold)
	return w
}

// past reports whether the meter has read what it will get of a period that
// ended at end and closes at due; reached is whether it holds a record
// through the end. A meter that cannot say where it is has. One that the wait
// is over for has too, and gaveUp says that this is why.
func (m *meterAt) past(end, due time.Time, reached bool) (ok, gaveUp bool) {
	switch {
	case !m.can, !m.all.Before(due), reached && !m.all.Before(end):
		return true, false
	case m.through.After(end) && !m.through.Before(due):
		return true, false // it has read records of a later period already
	}
	return m.over, m.over
}

// read reports whether period n, which ended at end, is closed, as the
// periods through closed are, or the meter has read past its end (past).
func (m *meterAt) read(n uint64, end time.Time, closed uint64) bool {
	ok, _ := m.past(end, end, false)
	return ok || n <= closed
}

// meterRead tells the station how the last poll of a meter that knows its
// position went: answered or not, asked at the time asked, and how far it has
// read.
func (s *Station) meterRead(answered bool, asked time.Time, pos meter.Position) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap.MeterWait = s.meterAt.took(s.snap.MeterWait, pollOf(s.c, s.now(), answered, asked, pos))
	if !s.meterAt.over {
		s.forgetLocked("meter behind")
	}
}

// pollOf is a poll, asked at the time asked, of a meter of c.
func pollOf(c *contract.Contract, now time.Time, answered bool, asked time.Time, pos meter.Position) pollAt {
	ended := c.Start() // none has
	if _, end, err := summary.PeriodBounds(c, min(endedAt(c, now), lastPeriod(c))); err == nil {
		ended = end
	}
	return pollAt{answered: answered, asked: asked, now: now, pos: pos, ended: ended, hold: SilentHold(c), period: c.Period()}
}

// meterPastLocked reports whether the meter holds what it will get of period
// n, which ended at end and closes delay after it (meterAt.past).
func (s *Station) meterPastLocked(n uint64, end time.Time, delay time.Duration) bool {
	ok, gaveUp := s.meterAt.past(end, end.Add(delay), s.m.Reached(n))
	if gaveUp {
		s.logOnceLocked("meter behind", "meter_behind", "period %d closes with what the meter has read: it did not catch up in %s", n, s.snap.MeterWait.Total.Round(time.Second))
	}
	return ok
}

// takes reports whether the meter takes r now. A record of a period that has
// ended, further ahead than the meter holds, is taken once the periods
// before it are closed; anything else is for Ingest to judge.
func (s *Station) takes(r meter.Reading) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snap.Closed || takesNow(r, s.m, s.c, s.now())
}

// takesNow is takes for meter m of a channel that is open.
func takesNow(r meter.Reading, m *meter.Meter, c *contract.Contract, now time.Time) bool {
	n, ok := summary.PeriodOf(c, r.PeriodEnd)
	cur, _ := summary.PeriodOf(c, now)
	return !ok || n <= m.Closed()+1+m.MaxAhead() || n > cur+1 || r.PeriodEnd.After(c.End())
}

// endedLocked is the last period that has ended.
func (s *Station) endedLocked() uint64 { return endedAt(s.c, s.now()) }

// endedAt is the last period of c that has ended at now.
func endedAt(c *contract.Contract, now time.Time) uint64 {
	n, ok := summary.PeriodOf(c, now)
	if !ok {
		return 0
	}
	if _, end, err := summary.PeriodBounds(c, n); err != nil || now.Before(end) {
		n--
	}
	return n
}

// paidMark is the settled floor that the last commitment accepted was signed
// over, and its period.
type paidMark struct {
	Period uint64 `json:"period"`
	Floor  uint64 `json:"floor"`
}

// reportedLateLocked notes that the payer could not see period n and those before it
// reconciled in time, and that this was not its doing. A payer whose gate had
// lapsed already gains nothing by it.
func (s *Station) reportedLateLocked(n uint64) {
	n = min(n, lastPeriod(s.c))
	if s.gate != nil && n > s.lateThrough && s.gate.Status().State == enforce.StateFunded {
		s.lateThrough = n
	}
}

// backlogLocked is the part of owed, less forgiven, that is not held against
// the payer: the use of the periods through lateThrough above the floor its
// last commitment was signed over. It ends when a commitment over
// lateThrough comes, or SilentHold after it began and this station has closed
// what it can: a payer that does not sign is served no longer than that.
//
// The time used of the hold is in the state file, so that restarts do not
// give it again (LateUsed), and only a commitment clears it (signedLocked).
// It counts while the station runs: its time down is not the payer's. A new
// process counts startCharge at once, or one that always ends before its
// second evaluation would count nothing.
func (s *Station) backlogLocked(now time.Time, forgiven uint64) uint64 {
	paid := s.snap.Paid
	if paid == nil { // a state file from before this was kept
		paid = &paidMark{}
		if lat := s.rec.Latest(); lat != nil {
			if floor, err := s.rateLocked(lat); err == nil {
				paid = &paidMark{s.rec.Last(), floor}
			}
		}
	}
	if s.lateThrough <= paid.Period {
		s.lateFrom = time.Time{}
		return 0
	}
	owed, err := s.ownSatLocked(s.m.Through(s.lateThrough))
	if err != nil {
		return 0
	}
	owed -= min(forgiven, owed)
	if owed <= paid.Floor {
		return 0
	}
	hold, used := SilentHold(s.c), &s.snap.LateUsed
	switch {
	case *used == 0:
		*used = 1 // it begins
	case s.lateFrom.IsZero():
		*used += hold / startCharge
	case s.dueLeft != dueNow:
		*used += min(max(now.Sub(s.lateFrom), 0), hold/4) // as Silence counts
	}
	s.lateFrom = now
	if *used > hold {
		*used = hold + 1
		best := s.payee.Enforceable()
		best -= min(best, s.creditOutSatLocked())
		if owed > best && s.saidLate != s.lateThrough { // else what it signed covers it
			s.saidLate = s.lateThrough
			s.logLocked("backlog", "%d sat used through period %d are not signed for %s after this side reported late: held against the payer from now on", owed-best, max(s.lateThrough, s.m.Closed()), hold)
		}
		return 0
	}
	return owed - paid.Floor
}

// startCharge is the share of the hold that each start of the process uses.
const startCharge = 16

// signedLocked notes that the payer signed over the floor of period n.
func (s *Station) signedLocked(n, floor uint64) {
	s.snap.Paid = &paidMark{n, floor}
	if n >= s.lateThrough {
		s.snap.LateUsed, s.lateFrom = 0, time.Time{}
	}
}

// spendLocked prepares what the close of period n, which the caller makes
// before it calls the result, adds to the expected spend: the use of n on
// this side's own meter (closeSpend).
func (s *Station) spendLocked(n uint64) (observe func()) {
	if s.role != contract.RolePayee {
		return func() {}
	}
	if !s.netSettleLocked() {
		s.forgivenLocked() // as of the last close
	}
	use := closeSpend(s.c, s.m, n, s.sched)
	return func() {
		if sat, _, err := use(); err == nil {
			s.snap.Spend.Add(sat)
		}
	}
}

// closeSpend prepares what period n of m counts as in the expected spend, at
// the price in force in n, and the use of earlier periods counted in it. The
// caller closes n before it calls the result.
func closeSpend(c *contract.Contract, m *meter.Meter, n uint64, sched map[string]*summary.Schedule) func() (sat uint64, late map[string]uint64, err error) {
	before := m.ClosedUnits()
	timely, over := m.Timely(n)
	return func() (uint64, map[string]uint64, error) {
		all := m.ClosedUnits()
		late := less(all, timely)
		if over == 0 {
			sat, err := unitsUse(c, n, less(all, before), sched)
			return sat, late, err
		}
		own, err := unitsUse(c, n, less(timely, before), sched)
		if err != nil {
			return 0, late, err
		}
		of, err := unitsUse(c, n, late, sched)
		return lateSpend(own, of, over), late, err
	}
}

// lateSpend is the use of a period that used own and had late, the use of
// over earlier periods, counted in it: late adds its average of those
// periods, if it is more than the period's own use.
func lateSpend(own, late, over uint64) uint64 { return max(own, late/over+min(late%over, 1)) }

// less is a - b.
func less(a, b map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(a))
	for d, u := range a {
		out[d] = u - min(b[d], u)
	}
	return out
}
