package station

import (
	"fmt"
	"math"
	"math/bits"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// NetExposure is the most a net-settle neighbor can use without paying
// (docs/protocol.md "Worst debt"). The gate counts from the end of the first
// unpaid period: it leaves the neighbor at full rate for settle_blocks more
// blocks, throttles it for settle_blocks x stale_windows after that, and
// then applies lapse_action. So the debt is one period's use, plus the use
// of settle_blocks blocks, plus the throttled use of settle_blocks x
// stale_windows blocks. Blocks are counted at 10 minutes each; they vary.
type NetExposure struct {
	Full time.Duration // at full rate: the unpaid period and settle_blocks blocks
	Slow time.Duration // at the throttle's rate after that
	// Stops: the gate drops the neighbor after Slow. When false the
	// throttle's rate goes on without end.
	Stops bool
	// Sat is the worst debt. Known is false, with the reason in Why, when it
	// cannot be computed.
	Sat   uint64
	Known bool
	Why   string
}

// NetExposureOf is the worst debt under contract c, on which the neighbor
// pays this station, priced by sched. bytesPerSec is the most of the
// neighbor's traffic this station carries in each billed direction (0: not
// known), throttle the rate a throttled neighbor gets, and escalates whether
// a lasting lapse reaches the contract's delinquency_action.
func NetExposureOf(c *contract.Contract, sched *summary.Schedule, bytesPerSec uint64, throttle enforce.Throttle, escalates bool) NetExposure {
	blocks := func(n uint64) time.Duration { return time.Duration(n) * blockSec * time.Second }
	sb, sw := contract.SettleBlocksOf(c), contract.StaleWindowsOf(c)
	e := NetExposure{Full: c.Period() + blocks(sb), Slow: blocks(sb * sw), Stops: c.Enforcement.LapseAction == contract.LapseDrop}
	if !e.Stops && escalates && c.Enforcement.DelinquencyAction != "notify" {
		// Throttled on, until the lapse has lasted max_unsettled_periods.
		e.Slow += time.Duration(max(c.Settlement.MaxUnsettledPeriods, 1)) * c.Period()
		e.Stops = true
	}
	slow := min(throttle.BytesPerSecond, bytesPerSec)
	switch {
	case bytesPerSec == 0:
		e.Why = "the neighbor's max_bytes_per_second is not set"
	case sched == nil:
		e.Why = "the rate schedule is not held"
	case !e.Stops && slow > 0:
		e.Why = "a neighbor that does not pay is throttled and never stopped (lapse_action throttle with no delinquency action in force)"
	default:
		sat, err := priceBytes(sched, satAdd(satMul(bytesPerSec, uint64(e.Full/time.Second)), satMul(slow, uint64(e.Slow/time.Second))))
		if err != nil {
			e.Why = err.Error()
			break
		}
		// A change below the minimum may have been carried unpaid before.
		e.Sat, e.Known = satAdd(sat, max(c.Pricing.MinimumSettlementSat, 1)-1), true
	}
	return e
}

// priceBytes is the most n bytes in each priced direction can cost.
func priceBytes(sched *summary.Schedule, n uint64) (uint64, error) {
	byDir := map[string]uint64{}
	for name, p := range sched.Prices {
		if p.Sat == 0 {
			continue
		}
		dir, field, _, err := summary.ParseDim(name)
		if err != nil {
			return 0, err
		}
		if field != "bytes" {
			return 0, fmt.Errorf("the rate schedule prices %s, which a byte rate does not bound", name)
		}
		hi, lo := bits.Mul64(n, p.Sat)
		if hi >= p.Per {
			return math.MaxUint64, nil
		}
		q, r := bits.Div64(hi, lo, p.Per)
		if r > 0 {
			q = satAdd(q, 1)
		}
		byDir[dir] = max(byDir[dir], q) // the dearest class of the direction
	}
	total := uint64(0)
	for _, v := range byDir {
		total = satAdd(total, v)
	}
	return total, nil
}

// String is the exposure for a log line.
func (e NetExposure) String() string {
	after := fmt.Sprintf("then %s throttled, then stopped", e.Slow)
	if !e.Stops {
		after = "then throttled and not stopped"
	}
	if !e.Known {
		return fmt.Sprintf("worst unpaid debt not computed (%s): the neighbor can use %s unpaid at full rate, %s (10-minute blocks)", e.Why, e.Full, after)
	}
	return fmt.Sprintf("worst unpaid debt %d sat: %s of use at full rate, %s (10-minute blocks; slower blocks raise it)", e.Sat, e.Full, after)
}

// NetDebt is what a net-settle neighbor owes this station now and has not
// paid: every payment it has yet to prove, and the use both meters have
// counted since the last period on the ledger, net of this station's own. ok
// is false for a neighbor that does not net-settle or is not paired yet.
func (h *Host) NetDebt(name string) (sat uint64, ok bool) {
	pays, paid := h.netPair(name)
	if paid == nil {
		return 0, false
	}
	sv := Sovereign{Pays: pays, Paid: paid}
	paid.mu.Lock()
	in, err := paid.owedLocked()
	paid.mu.Unlock()
	if err != nil {
		return 0, false
	}
	selfA := sv.SideA()
	pays.mu.Lock()
	defer pays.mu.Unlock()
	out, err := pays.owedLocked()
	if err != nil {
		return 0, false
	}
	_, _, paidPos := pays.netNextLocked() // A over B, through the ledger
	if selfA {
		paidPos = -paidPos
	}
	// What the peer owes in all, less what the ledger has put into payments.
	debt := satInt(in) - satInt(out) - paidPos
	for _, r := range pays.snap.Net {
		if !r.Self && r.State == netAwait {
			debt += satInt(r.Sat)
		}
	}
	if debt < 0 {
		return 0, true
	}
	return uint64(debt), true
}

// satInt is v as a signed amount (amounts are far below its range).
func satInt(v uint64) int64 {
	if v > math.MaxInt64/4 {
		return math.MaxInt64 / 4
	}
	return int64(v)
}

// netPair is the two halves of a net-settle neighbor's link, or nils while
// they are not paired.
func (h *Host) netPair(name string) (pays, paid *Station) {
	h.mu.Lock()
	n := h.byName[name]
	if n == nil || n.Discipline() != contract.DisciplineNetSettle || n.pays == nil {
		h.mu.Unlock()
		return nil, nil
	}
	pays = n.pays
	h.mu.Unlock()
	pays.mu.Lock()
	id := pays.snap.NetPaid
	pays.mu.Unlock()
	if paid = h.sv.Station(id); paid == nil {
		return nil, nil
	}
	return pays, paid
}

// NetExposure is the worst debt of a net-settle neighbor under the contract
// it pays this station on (NetExposureOf), and that channel's id. ok is
// false until the link is paired.
func (h *Host) NetExposure(name string, bytesPerSec uint64, throttle enforce.Throttle, escalates bool) (e NetExposure, channel string, ok bool) {
	_, paid := h.netPair(name)
	if paid == nil {
		return NetExposure{}, "", false
	}
	paid.mu.Lock()
	defer paid.mu.Unlock()
	ref, _, _ := paid.c.ActiveSegment(paid.now())
	return NetExposureOf(paid.c, paid.sched[ref], bytesPerSec, throttle, escalates), paid.ch.String(), true
}
