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
	through time.Time // the latest end of a record read
	// lag is the least the newest record was behind the clock since the meter
	// last had read everything; 0 for no record since.
	lag    time.Duration
	behind Silence // how long it has gained nothing on that
	stuck  bool    // that is longer than SilentHold
}

// positioned reports whether a knows its position.
func positioned(a meter.Adapter) bool {
	p, ok := a.(meter.Positioned)
	if ok {
		_, ok = p.Position()
	}
	return ok
}

// took notes an answer whose readings were taken: pos came with it, and it
// was asked for at the time asked. Not answered, it notes only that. now is
// the time, and hold how long a meter that gets no further is waited for.
//
// It gets further when it has read everything, or comes nearer to now than it
// was. One that creeps on more slowly than the clock does not, nor one that
// goes back, or to and fro. So a period is
// past at the latest its end, plus the lag at the first answer, plus one hold.
func (m *meterAt) took(answered bool, asked time.Time, pos meter.Position, now time.Time, hold time.Duration) {
	m.can = true
	further := answered && pos.All
	if further {
		m.lag = 0
		if asked.After(m.all) {
			m.all = asked
		}
	}
	if answered && !pos.Through.IsZero() {
		if pos.Through.After(m.through) {
			m.through = pos.Through
		}
		if lag := max(now.Sub(pos.Through), 1); !pos.All && (m.lag == 0 || lag < m.lag) {
			m.lag, further = lag, true
		}
	}
	var err error
	if !further {
		err = errNoAnswer
	}
	m.stuck = m.behind.Poll(now, err, hold)
}

// past reports whether the meter has read what it will get of a period that
// ended at end and closes at due; reached is whether it holds a record
// through the end. A meter that cannot say where it is has. One that got no
// further for the hold has too, and gaveUp says that this is why.
func (m *meterAt) past(end, due time.Time, reached bool) (ok, gaveUp bool) {
	switch {
	case !m.can, !m.all.Before(due), reached && !m.all.Before(end):
		return true, false
	case m.through.After(end) && !m.through.Before(due):
		return true, false // it has read records of a later period already
	}
	return m.stuck, m.stuck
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
	if s.meterAt.took(answered, asked, pos, s.now(), SilentHold(s.c)); !s.meterAt.stuck {
		s.forgetLocked("meter behind")
	}
}

// meterPastLocked reports whether the meter holds what it will get of period
// n, which ended at end and closes delay after it (meterAt.past).
func (s *Station) meterPastLocked(n uint64, end time.Time, delay time.Duration) bool {
	ok, gaveUp := s.meterAt.past(end, end.Add(delay), s.m.Reached(n))
	if gaveUp {
		s.logOnceLocked("meter behind", "meter_behind", "period %d closes with what the meter has read: it got no further for %s", n, SilentHold(s.c))
	}
	return ok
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
	owed, err := s.owedOfLocked(s.m.Through(s.lateThrough))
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
		s.logOnceLocked(fmt.Sprintf("backlog %d", s.lateThrough), "backlog", "%d sat used through period %d, which this side reported late, are not signed for %s after it did: held against the payer from now on", owed-paid.Floor, s.lateThrough, hold)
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
		s.snap.SpendLate = satAdd(s.snap.SpendLate, lateSpend(before, timely, owed, over))
		s.snap.Spend.Observe(owed - min(s.snap.SpendLate, owed))
	}
}

// lateSpend is what the expected spend leaves out of a period that closed
// with owed, from before: owed would be timely without the use of over
// earlier periods that was counted in it. That use adds its average of those
// periods, if it is more than the period's own use.
func lateSpend(before, timely, owed, over uint64) uint64 {
	if over == 0 || owed <= timely {
		return 0
	}
	own, late := timely-min(before, timely), owed-timely
	return own + late - max(own, (late+over-1)/over)
}
