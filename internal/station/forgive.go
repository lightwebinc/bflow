package station

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// forgiveness is the metering difference a prepay gate does not hold against
// the payer. The two meters of a path with ordinary loss differ a little
// every period, the lower one settles, and the gate reads the payee's own:
// without this the difference adds up until an honest payer's gate lapses.
//
//	gap(n)      = max(0, own sat(n) - settled floor(n))
//	forgiven(n) = min(forgiven(n-1) + own delta sat(n) * reconciliation_tolerance_bp / 10000, gap(n))
//
// own sat(n) is this side's own meter at the close of n, each period's use
// rated at that period's price (ownRate). Use the payer reports late settles,
// and is billed, at the price in force then, whatever it was when it flowed:
// so once the contract has had a price change, own sat(n) is the settled
// floor and what is still missing from it, at the prices it was metered at
// (missing). It moves only when a period reconciles, so nothing is forgiven
// ahead, and a payer that stops reporting gets no more. Held to the gap, it
// banks nothing over periods with no difference. It changes the gate only,
// never what is settled. The payee's station and the agent both use it, each
// on its own meter.
type forgiveness struct {
	Sat uint64 `json:"sat,omitempty"` // forgiven(n)
	Rem uint64 `json:"rem,omitempty"` // of the allowance, under 1 sat: 1/10000 sat
	// Own is this side's own cumulative at the close of each period not
	// reconciled yet; Prev own sat at the last one reconciled, nil when it is
	// not known (a state file from before this was kept).
	Own     map[uint64]ownAt `json:"own_at,omitempty"`
	Prev    *uint64          `json:"prev_sat,omitempty"`
	Rate    ownRate          `json:"rate,omitzero"`
	Missing missing          `json:"missing,omitempty"`
	// floor is the settled floor of the last period worked through; sums are
	// the reconciled periods that wait for this side's own close: an agent
	// reads the payee's tee before it closes its meter.
	floor uint64
	sums  []settledAt
	// The rest is an agent's only. lacked is use its meter does not have, and
	// will not have from a later reading as far as is known: it adds that to
	// what it meters (Agent.settleLocked). held and lateAt are ownAt.held and
	// late at the last period worked through, past own and the payee's count
	// there and in the periods before.
	lacked map[string]uint64
	held   map[string]uint64
	lateAt map[string]uint64
	past   []counts
	// lateUse is the late use, counted or to be counted, that may be of the
	// periods through n, as ownAt.late. Nil at a payee.
	lateUse func(n uint64) map[string]uint64
}

// counts is an agent's own cumulative at the close of a period, and the use
// the payee has reported by then, counted from where past starts.
type counts struct{ own, said map[string]uint64 }

// ownAt is a side's own cumulative at the close of a period.
type ownAt struct {
	Sat   uint64            `json:"sat"`
	Units map[string]uint64 `json:"units"`
	// late is, at an agent, the part of Units that is of periods before the
	// one it was counted in.
	late map[string]uint64
	// held is, at an agent, the part of Units that its meter has not counted
	// by then: late use fills it, or it is lacked.
	held map[string]uint64
}

// settledAt is what is settled through period n, and at an agent the use the
// payee reported of it.
type settledAt struct {
	n, floor   uint64
	units, use map[string]uint64
}

// missing is the use this side metered and the parties have not settled, per
// rating dimension, oldest first by the price segment it came in.
type missing map[string][]missingLot

type missingLot struct {
	Seg   int    `json:"seg"`
	Units uint64 `json:"units"`
}

// update takes own and settled units at the close of a period of segment seg.
// What is new is of that segment; what settled late is the newest missing.
func (m missing) update(seg int, own, settled map[string]uint64) {
	for d, u := range own {
		now, lots, was := u-min(settled[d], u), m[d], uint64(0)
		for _, l := range lots {
			was = satAdd(was, l.Units)
		}
		if now > was {
			m.add(seg, map[string]uint64{d: now - was})
			continue
		}
		for less := was - now; less > 0; {
			l := &lots[len(lots)-1]
			took := min(less, l.Units)
			l.Units, less = l.Units-took, less-took
			if l.Units == 0 {
				lots = lots[:len(lots)-1]
			}
		}
		if len(lots) == 0 {
			delete(m, d)
		} else {
			m[d] = lots
		}
	}
}

// add adds units of segment seg.
func (m missing) add(seg int, units map[string]uint64) {
	for d, u := range units {
		if u == 0 {
			continue
		}
		lots := m[d]
		i, ok := slices.BinarySearchFunc(lots, seg, func(l missingLot, s int) int { return l.Seg - s })
		if ok {
			lots[i].Units += u
		} else {
			m[d] = slices.Insert(lots, i, missingLot{seg, u})
		}
	}
}

// sat rates what is missing, each part at the price of its segment.
func (m missing) sat(c *contract.Contract, sched map[string]*summary.Schedule) (uint64, error) {
	bySeg := map[int]map[string]uint64{}
	for d, lots := range m {
		for _, l := range lots {
			if bySeg[l.Seg] == nil {
				bySeg[l.Seg] = map[string]uint64{}
			}
			bySeg[l.Seg][d] = l.Units
		}
	}
	var total uint64
	for seg, units := range bySeg {
		sc, err := segmentSchedule(c, seg, sched)
		if err != nil {
			return 0, err
		}
		v, err := summary.RateUnits(units, summary.SegmentBase{}, sc)
		if err != nil {
			return 0, err
		}
		total = satAdd(total, v)
	}
	return total, nil
}

// ownRate rates this side's own meter over a contract's price segments: use
// metered before a price change keeps the price it had, so neither owed nor
// the gap moves by the change itself.
type ownRate struct {
	// Base is own units and sat where segment Seg starts on this side's
	// meter. Nil before the first use.
	Base *summary.SegmentBase `json:"base,omitempty"`
	Seg  int                  `json:"seg,omitempty"`
}

// segmentOf is the price segment period n is in.
func segmentOf(c *contract.Contract, n uint64) int {
	start, _, err := summary.PeriodBounds(c, n)
	if err != nil {
		return 0
	}
	_, _, i := c.ActiveSegment(start)
	return i
}

// segmentSchedule is the rate schedule of price segment i.
func segmentSchedule(c *contract.Contract, i int, sched map[string]*summary.Schedule) (*summary.Schedule, error) {
	ref := c.Pricing.RateScheduleRef
	if i > 0 && i <= len(c.Segments) {
		ref = c.Segments[i-1].RateScheduleRef
	}
	sc, ok := sched[ref]
	if !ok {
		return nil, fmt.Errorf("%w: schedule %s", ErrPolicy, ref)
	}
	return sc, nil
}

// from starts the rating at the latest reconciled period last, whose summary
// is lat: what is known of a meter that was not rated from the start.
func (o *ownRate) from(c *contract.Contract, last uint64, lat *summary.Summary) {
	o.Base, o.Seg = &summary.SegmentBase{Units: map[string]uint64{}}, 0
	if last > 0 && lat != nil {
		b := lat.SegmentBase
		o.Base, o.Seg = &b, segmentOf(c, last)
	}
}

// sat rates own cumulative units. A meter below the base is at it.
func (o *ownRate) sat(units map[string]uint64, c *contract.Contract, sched map[string]*summary.Schedule) (uint64, error) {
	sc, err := segmentSchedule(c, o.Seg, sched)
	if err != nil {
		return 0, err
	}
	at := make(map[string]uint64, len(units))
	for d, u := range units {
		at[d] = u
	}
	base := summary.SegmentBase{}
	if o.Base != nil {
		base = *o.Base
	}
	for d, b := range base.Units {
		at[d] = max(at[d], b)
	}
	return summary.RateUnits(at, base, sc)
}

// close rates own units at the close of n and, when n is the last period of
// its segment, starts the next one from there.
func (o *ownRate) close(n uint64, units map[string]uint64, c *contract.Contract, sched map[string]*summary.Schedule) (uint64, error) {
	sat, err := o.sat(units, c, sched)
	if err != nil {
		return 0, err
	}
	if i := segmentOf(c, n+1); i != o.Seg {
		o.Base, o.Seg = &summary.SegmentBase{Sat: sat, Units: units}, i
	}
	return sat, nil
}

// close records own units at the close of n, and rates them.
func (f *forgiveness) close(n uint64, units map[string]uint64, c *contract.Contract, sched map[string]*summary.Schedule) error {
	sat, err := f.Rate.close(n, units, c, sched)
	if err != nil {
		return err
	}
	if f.Own == nil {
		f.Own = map[uint64]ownAt{}
	}
	o := f.Own[n]
	o.Sat, o.Units = sat, units
	f.Own[n] = o
	return nil
}

// closeLate is close for an agent, whose meter has counted units by then, late
// of them in a later period than their own.
func (f *forgiveness) closeLate(n uint64, units, late map[string]uint64, c *contract.Contract, sched map[string]*summary.Schedule) error {
	held := less(f.held, less(late, f.lateAt))
	if err := f.close(n, plus(units, held), c, sched); err != nil {
		return err
	}
	o := f.Own[n]
	o.late, o.held = late, held
	f.Own[n] = o
	return nil
}

// start starts the rating at the latest reconciled period last, whose summary
// is lat, for a side that closed periods without it: units are its own at the
// close of closed, use what each period since last used (nil: not known).
// Each of them is rated at its own price.
func (f *forgiveness) start(c *contract.Contract, sched map[string]*summary.Schedule, last uint64, lat *summary.Summary, closed uint64, units map[string]uint64, use func(uint64) map[string]uint64) error {
	f.Rate.from(c, last, lat)
	f.Own, f.Missing = nil, nil
	at := make([]map[string]uint64, closed-min(last, closed)) // at the close of last+1+i
	for i := len(at) - 1; i >= 0; i-- {
		at[i] = units
		of := use(last + 1 + uint64(i))
		before := make(map[string]uint64, len(units))
		for d, u := range units {
			before[d] = u - min(of[d], u)
		}
		units = before
	}
	if last > 0 {
		if _, err := f.Rate.close(last, units, c, sched); err != nil {
			return err
		}
	}
	for i, u := range at {
		if err := f.close(last+1+uint64(i), u, c, sched); err != nil {
			return err
		}
	}
	return nil
}

// fill raises the own cumulatives of the periods after the last one worked
// through, of which use is what the payee reported, by what an agent's meter
// lacks of them, lift in all.
func (f *forgiveness) fill(last, closed uint64, lift map[string]uint64, use map[uint64]map[string]uint64, c *contract.Contract, sched map[string]*summary.Schedule) error {
	if len(f.past) == 0 || f.Prev == nil || len(f.sums) > 0 {
		return nil
	}
	at, by := f.past[len(f.past)-1].own, map[string]uint64{}
	f.Rate.Base, f.Rate.Seg = &summary.SegmentBase{Sat: *f.Prev, Units: at}, segmentOf(c, last+1)
	for n := last + 1; n <= closed; n++ {
		o, ok := f.Own[n]
		if !ok {
			continue
		}
		if at = plus(at, use[n]); use[n] == nil {
			by = lift
		} else {
			by = less(lift, less(lift, plus(by, less(less(at, o.Units), by))))
		}
		if err := f.close(n, plus(o.Units, by), c, sched); err != nil {
			return err
		}
	}
	return nil
}

// reconciled takes what is settled through period n.
func (f *forgiveness) reconciled(n, floor uint64, units, use map[string]uint64) {
	f.sums = append(f.sums, settledAt{n, floor, units, use})
}

// settle works through the reconciled periods this side has closed.
func (f *forgiveness) settle(closed uint64, c *contract.Contract, sched map[string]*summary.Schedule) {
	for len(f.sums) > 0 && f.sums[0].n <= closed {
		p := f.sums[0]
		f.sums = f.sums[1:]
		if p.n == 1 && f.Prev == nil {
			f.Prev = new(uint64)
			f.past = []counts{{}}
		}
		f.floor = p.floor
		own, ok := f.Own[p.n]
		for n := range f.Own {
			if n <= p.n {
				delete(f.Own, n)
			}
		}
		if !ok {
			f.Prev, f.past = nil, nil
			continue
		}
		raised := f.lateUse != nil && f.lack(p, &own, c, sched)
		if f.Prev != nil {
			f.allow(own.Sat-min(*f.Prev, own.Sat), c.Settlement.ReconciliationToleranceBp)
		}
		f.Prev = &own.Sat
		f.reprice(p, &own, raised, closed, c, sched)
		f.clamp()
	}
}

// hold notes that held of every own cumulative is not counted yet, with late
// counted so far.
func (f *forgiveness) hold(held, late map[string]uint64) {
	f.held, f.lateAt = held, late
	for n, o := range f.Own {
		o.held, o.late = held, late
		f.Own[n] = o
	}
}

// lack raises own, and what came after with it, by the use of p that the
// agent's meter has not counted in time, and reports whether it did. It is
// short of use when less than what is settled, or nothing at all, is counted,
// and then the payee's report says how much. A later cumulative that made up
// for lost records says there is some, but not of which period. What own is
// raised by is held, and what more is held than there is late use to fill it,
// is lacked. That is worked out again at each period, from all that is held.
func (f *forgiveness) lack(p settledAt, own *ownAt, c *contract.Contract, sched map[string]*summary.Schedule) bool {
	late, more := less(f.lateUse(p.n), own.late), map[string]uint64{}
	for d, u := range plus(p.units, p.use) {
		if u == 0 || derived(d) || !priced(d, sched) {
			continue
		}
		has, settled, said := own.Units[d], p.units[d], f.expected(d, p.use[d])
		var want uint64
		switch {
		case settled > has, f.stands(d, has) && p.use[d] > 0:
			want = max(settled, said)
		default:
			want = min(said, satAdd(has, late[d]-min(own.held[d], late[d])))
		}
		if want > has {
			more[d] = want - has
		}
	}
	f.note(plus(own.Units, more), p.use)
	own.Units, own.held = plus(own.Units, more), plus(own.held, more)
	lacked := less(own.held, late)
	own.held = less(own.held, lacked)
	if sc, err := segmentSchedule(c, segmentOf(c, p.n), sched); err == nil {
		if sat, err := summary.RateUnits(more, summary.SegmentBase{}, sc); err == nil {
			own.Sat = satAdd(own.Sat, sat)
		}
	}
	f.held, f.lateAt, f.lacked = own.held, own.late, plus(f.lacked, lacked)
	for n, o := range f.Own {
		held := less(own.held, less(o.late, own.late))
		o.Units = plus(plus(less(o.Units, o.held), lacked), held)
		o.held = held
		f.Own[n] = o
	}
	return !allZero(more) || !allZero(lacked)
}

// pastPeriods is how many periods past holds: longer than a payee's meter is
// expected to be out, whose use of them comes in one period after.
const pastPeriods = keptReports

// note adds own, the cumulative at the close of a period of which the payee
// reported use, to past.
func (f *forgiveness) note(own, use map[string]uint64) {
	said := use
	if len(f.past) > 0 {
		said = plus(f.past[len(f.past)-1].said, use)
	}
	f.past = append(f.past, counts{own, said})
	f.past = f.past[max(0, len(f.past)-pastPeriods):]
}

// stands reports whether own units has of dimension d are what they were at
// the last period.
func (f *forgiveness) stands(d string, has uint64) bool {
	return len(f.past) > 0 && f.past[len(f.past)-1].own[d] == has
}

// expected is the own cumulative of dimension d at the close of a period with
// use, as the payee reported it. The payee may have counted in it what own had
// before, so the least that the last periods say holds. It is 0 without any.
func (f *forgiveness) expected(d string, use uint64) uint64 {
	if len(f.past) == 0 {
		return 0
	}
	said, least := satAdd(f.past[len(f.past)-1].said[d], use), uint64(math.MaxUint64)
	for _, p := range f.past {
		least = min(least, satAdd(p.own[d], said-p.said[d]))
	}
	return least
}

// allZero reports whether units holds no use.
func allZero(units map[string]uint64) bool {
	for _, u := range units {
		if u > 0 {
			return false
		}
	}
	return true
}

// derived reports whether rating dimension d is worked out when a period
// settles, and never metered.
func derived(d string) bool { return strings.HasSuffix(d, "."+leaf.ClassUnattributed) }

// priced reports whether use of dimension d costs anything.
func priced(d string, sched map[string]*summary.Schedule) bool {
	for _, sc := range sched {
		if sc.Prices[d].Sat > 0 {
			return true
		}
	}
	return false
}

// plus is a + b.
func plus(a, b map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(a))
	for d, u := range a {
		out[d] = u
	}
	for d, u := range b {
		out[d] = satAdd(out[d], u)
	}
	return out
}

// reprice sets own, this side's cumulative at the close of the reconciled
// period p, to what is settled and what is missing, and rates what came after
// from there. Without a price change, and unless own was raised, that is what
// own is already.
func (f *forgiveness) reprice(p settledAt, own *ownAt, raised bool, closed uint64, c *contract.Contract, sched map[string]*summary.Schedule) {
	if f.Missing == nil {
		f.Missing = missing{}
	}
	seg := segmentOf(c, p.n)
	f.Missing.update(seg, own.Units, p.units)
	if seg == 0 && !raised {
		return
	}
	gap, err := f.Missing.sat(c, sched)
	if err != nil {
		return
	}
	own.Sat = satAdd(p.floor, gap)
	f.Rate.Base, f.Rate.Seg = &summary.SegmentBase{Sat: own.Sat, Units: own.Units}, segmentOf(c, p.n+1)
	for n := p.n + 1; n <= closed; n++ {
		if o, ok := f.Own[n]; ok {
			_ = f.close(n, o.Units, c, sched)
		}
	}
}

// allow adds the tolerance of use sat.
func (f *forgiveness) allow(use, bp uint64) {
	add := satAdd(f.Rem, satMul(use, bp))
	f.Sat, f.Rem = satAdd(f.Sat, add/10_000), add%10_000
}

// clamp holds what is forgiven to the gap of the last period.
func (f *forgiveness) clamp() {
	if f.Prev == nil {
		return
	}
	if gap := *f.Prev - min(f.floor, *f.Prev); f.Sat >= gap {
		f.Sat, f.Rem = gap, 0
	}
}

// shift moves every own cumulative up by units, worth sat at the price of
// segment seg: use of the periods before them that this side's meter did not
// have, and the parties have not settled.
func (f *forgiveness) shift(seg int, sat uint64, units map[string]uint64) {
	if f.Missing == nil {
		f.Missing = missing{}
	}
	f.Missing.add(seg, units)
	if b := f.Rate.Base; b != nil {
		f.Rate.Base = &summary.SegmentBase{Sat: satAdd(b.Sat, sat), Units: plus(b.Units, units)}
	}
	for n, o := range f.Own {
		o.Sat, o.Units = satAdd(o.Sat, sat), plus(o.Units, units)
		f.Own[n] = o
	}
	for i := range f.past {
		f.past[i].own = plus(f.past[i].own, units)
	}
	if f.Prev != nil {
		p := satAdd(*f.Prev, sat)
		f.Prev = &p
	}
}
