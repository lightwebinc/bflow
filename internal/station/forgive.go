package station

import (
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/summary"
)

// forgiveness is the metering difference a prepay gate does not hold against
// the payer. The two meters of a path with ordinary loss differ a little
// every period, the lower one settles, and the gate reads the payee's own:
// without this the difference adds up until an honest payer's gate lapses.
//
//	gap(n)      = max(0, rate(own cumulative at the close of n) - settled floor(n))
//	forgiven(n) = min(forgiven(n-1) + own delta(n) * reconciliation_tolerance_bp / 10000, gap(n))
//
// It moves only when a period reconciles, so nothing is forgiven ahead, and a
// payer that stops reporting gets no more. Held to the gap, it banks nothing
// over periods with no difference. It changes the gate only, never what is
// settled. The payee's station and the agent both use it, each on its own
// meter.
type forgiveness struct {
	Sat uint64 `json:"sat,omitempty"` // forgiven(n)
	Rem uint64 `json:"rem,omitempty"` // of the allowance, under 1 sat: 1/10000 sat
	// Own is this side's own cumulative units at the close of each period not
	// reconciled yet; Prev those of the last one reconciled, nil when they
	// are not known (a state file from before this was kept).
	Own  map[uint64]map[string]uint64 `json:"own,omitempty"`
	Prev map[string]uint64            `json:"prev,omitempty"`
	// sums are the reconciled summaries that wait for this side's own close:
	// an agent reads the payee's tee before it closes its meter.
	sums []periodSum
}

type periodSum struct {
	n  uint64
	sm *summary.Summary
}

// close records this side's own cumulative units at the close of n.
func (f *forgiveness) close(n uint64, own map[string]uint64) {
	if f.Own == nil {
		f.Own = map[uint64]map[string]uint64{}
	}
	f.Own[n] = own
}

// reconciled takes period n's reconciled summary.
func (f *forgiveness) reconciled(n uint64, sm *summary.Summary) {
	f.sums = append(f.sums, periodSum{n, sm})
}

// settle works through the reconciled periods this side has closed.
func (f *forgiveness) settle(closed uint64, c *contract.Contract, sched map[string]*summary.Schedule) {
	for len(f.sums) > 0 && f.sums[0].n <= closed {
		p := f.sums[0]
		f.sums = f.sums[1:]
		own := f.Own[p.n]
		if p.n == 1 && f.Prev == nil {
			f.Prev = map[string]uint64{}
		}
		f.period(own, p.sm, c.Settlement.ReconciliationToleranceBp, sched[p.sm.RateScheduleRef])
		f.Prev = own
		for n := range f.Own {
			if n <= p.n {
				delete(f.Own, n)
			}
		}
	}
}

func (f *forgiveness) period(own map[string]uint64, sm *summary.Summary, bp uint64, sc *summary.Schedule) {
	if own == nil || sc == nil {
		return
	}
	floor, err := summary.Rate(sm, sc)
	if err != nil {
		return
	}
	now, err := rateFrom(own, sm.SegmentBase, sc)
	if err != nil {
		return
	}
	if f.Prev != nil {
		// Both ends are rated under n's schedule: a new price is no use.
		before, err := rateFrom(f.Prev, sm.SegmentBase, sc)
		if err != nil {
			return
		}
		add := satAdd(f.Rem, satMul(now-min(before, now), bp))
		f.Sat, f.Rem = satAdd(f.Sat, add/10_000), add%10_000
	}
	if gap := now - min(floor, now); f.Sat >= gap {
		f.Sat, f.Rem = gap, 0
	}
}

// rateFrom rates cumulative units over base. A meter below the base (an
// agent's that started later) is at it.
func rateFrom(units map[string]uint64, base summary.SegmentBase, sc *summary.Schedule) (uint64, error) {
	at := make(map[string]uint64, len(units))
	for d, u := range units {
		at[d] = u
	}
	for d, b := range base.Units {
		at[d] = max(at[d], b)
	}
	return summary.RateUnits(at, base, sc)
}
