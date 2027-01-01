package station

import (
	"fmt"

	"github.com/lightwebinc/bflow/core/contract"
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
// rated at that period's price (ownRate). It moves only when a period
// reconciles, so nothing is forgiven ahead, and a payer that stops reporting
// gets no more. Held to the gap, it banks nothing over periods with no
// difference. It changes the gate only, never what is settled. The payee's
// station and the agent both use it, each on its own meter.
type forgiveness struct {
	Sat uint64 `json:"sat,omitempty"` // forgiven(n)
	Rem uint64 `json:"rem,omitempty"` // of the allowance, under 1 sat: 1/10000 sat
	// Own is own sat at the close of each period not reconciled yet; Prev at
	// the last one reconciled, nil when it is not known (a state file from
	// before this was kept).
	Own  map[uint64]uint64 `json:"own_sat,omitempty"`
	Prev *uint64           `json:"prev_sat,omitempty"`
	Rate ownRate           `json:"rate,omitzero"`
	// floor is the settled floor of the last period worked through; sums are
	// the reconciled periods that wait for this side's own close: an agent
	// reads the payee's tee before it closes its meter.
	floor uint64
	sums  []periodFloor
}

type periodFloor struct{ n, sat uint64 }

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

// close records own sat at the close of n.
func (f *forgiveness) close(n, own uint64) {
	if f.Own == nil {
		f.Own = map[uint64]uint64{}
	}
	f.Own[n] = own
}

// reconciled takes period n's settled floor.
func (f *forgiveness) reconciled(n, floor uint64) {
	f.sums = append(f.sums, periodFloor{n, floor})
}

// settle works through the reconciled periods this side has closed.
func (f *forgiveness) settle(closed, bp uint64) {
	for len(f.sums) > 0 && f.sums[0].n <= closed {
		p := f.sums[0]
		f.sums = f.sums[1:]
		if p.n == 1 && f.Prev == nil {
			f.Prev = new(uint64)
		}
		f.floor = p.sat
		if own, ok := f.Own[p.n]; ok {
			if f.Prev != nil {
				f.allow(own-min(*f.Prev, own), bp)
			}
			f.Prev = &own
			f.clamp()
		} else {
			f.Prev = nil
		}
		for n := range f.Own {
			if n <= p.n {
				delete(f.Own, n)
			}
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

// shift moves every own cumulative up by sat: use of the periods before them
// that this side's meter did not have.
func (f *forgiveness) shift(sat uint64) {
	for n := range f.Own {
		f.Own[n] = satAdd(f.Own[n], sat)
	}
	if f.Prev != nil {
		p := satAdd(*f.Prev, sat)
		f.Prev = &p
	}
}
