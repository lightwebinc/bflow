package station

import (
	"fmt"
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
//     meter gets no further.
//   - What the payer could not see reconciled because of it is not held
//     against the payer, for SilentHold at most (backlogLocked).
//   - Use that is counted in a later period than its own counts as that of
//     the periods it is of in the expected spend (spendLocked).

// meterAt is how far the channel's meter has read, in memory: a new process
// knows nothing until its first answer.
type meterAt struct {
	can     bool      // the meter can say
	all     time.Time // everything its source had at this time is read
	through time.Time // the end of the newest record read
	behind  Silence   // how long it has got no further
	stuck   bool      // that is longer than SilentHold
}

// positioned reports whether a knows its position.
func positioned(a meter.Adapter) bool {
	p, ok := a.(meter.Positioned)
	if ok {
		_, ok = p.Position()
	}
	return ok
}

// meterRead tells the station how the last poll of a meter that knows its
// position went: answered or not, asked at the time asked, and how far it has
// read.
func (s *Station) meterRead(answered bool, asked time.Time, pos meter.Position) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := &s.meterAt
	m.can = true
	further := answered && (pos.All || (!pos.Through.IsZero() && !pos.Through.Equal(m.through)))
	if answered {
		if pos.All && asked.After(m.all) {
			m.all = asked
		}
		if !pos.Through.IsZero() {
			m.through = pos.Through
		}
	}
	var err error
	if !further {
		err = errNoAnswer
	}
	if m.stuck = m.behind.Poll(s.now(), err, SilentHold(s.c)); !m.stuck {
		s.forgetLocked("meter behind")
	}
}

// meterPastLocked reports whether the meter holds what it will get of period
// n, which ended at end and closes delay after it. A meter that cannot say
// where it is, or that got no further for SilentHold, does not hold a period
// open.
func (s *Station) meterPastLocked(n uint64, end time.Time, delay time.Duration) bool {
	m := &s.meterAt
	due := end.Add(delay)
	switch {
	case !m.can, !m.all.Before(due), s.m.Reached(n) && !m.all.Before(end):
		return true
	case m.through.After(end) && !m.through.Before(due):
		return true // it has read records of a later period already
	case m.stuck:
		s.logOnceLocked("meter behind", "meter_behind", "period %d closes with what the meter has read: it got no further for %s", n, SilentHold(s.c))
		return true
	}
	return false
}

// takes reports whether the meter takes r now. A record of a period that has
// ended, further ahead than the meter holds, is taken once the periods
// before it are closed; anything else is for Ingest to judge.
func (s *Station) takes(r meter.Reading) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := summary.PeriodOf(s.c, r.PeriodEnd)
	cur, _ := summary.PeriodOf(s.c, s.now())
	return !ok || s.snap.Closed || n <= s.m.Closed()+1+s.m.MaxAhead() || n > cur+1 || r.PeriodEnd.After(s.c.End())
}

// endedLocked is the last period that has ended.
func (s *Station) endedLocked() uint64 {
	now := s.now()
	n, ok := summary.PeriodOf(s.c, now)
	if !ok {
		return 0
	}
	if _, end, err := summary.PeriodBounds(s.c, n); err != nil || now.Before(end) {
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
	if s.gate != nil && n > s.lateThrough && s.gate.Status().State == enforce.StateFunded {
		s.lateThrough = n
	}
}

// backlogLocked is the part of owed, less forgiven, that is not held against
// the payer: the use of the periods through lateThrough above the floor its
// last commitment was signed over. It ends when a commitment over
// lateThrough comes, or SilentHold after it began and this station has closed
// what it can: a payer that does not sign is served no longer than that.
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
	owed, err := s.owedOfLocked(s.m.Through(s.lateThrough))
	if err != nil {
		return 0
	}
	owed -= min(forgiven, owed)
	if owed <= paid.Floor {
		return 0
	}
	if s.lateFrom.IsZero() || s.dueLeft == dueNow {
		s.lateFrom = now
	}
	if now.Sub(s.lateFrom) > SilentHold(s.c) {
		s.logOnceLocked(fmt.Sprintf("backlog %d", s.lateThrough), "backlog", "%d sat used through period %d, which this side reported late, are not signed for %s after it did: held against the payer from now on", owed-paid.Floor, s.lateThrough, SilentHold(s.c))
		return 0
	}
	return owed - paid.Floor
}

// spendLocked prepares what the close of period n, which the caller makes
// before it calls the result, adds to the expected spend: owed at the
// period's end, from this side's own meter. Use of earlier periods that was
// counted in n adds its share of one of those periods, not all of it.
func (s *Station) spendLocked(n uint64) (observe func()) {
	if s.role != contract.RolePayee {
		return func() {}
	}
	units, over := s.m.Timely(n)
	before, err := s.owedOfLocked(s.m.ClosedUnits())
	timely, err2 := s.owedOfLocked(units)
	return func() {
		owed, err3 := s.owedOfLocked(s.m.ClosedUnits())
		if err != nil || err2 != nil || err3 != nil {
			return
		}
		if over > 0 && owed > timely {
			own, late := timely-min(before, timely), owed-timely
			s.snap.SpendLate = satAdd(s.snap.SpendLate, own+late-max(own, (late+over-1)/over))
		}
		s.snap.Spend.Observe(owed - min(s.snap.SpendLate, owed))
	}
}
