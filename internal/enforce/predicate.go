package enforce

import (
	"math"
	"math/bits"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
)

// DefaultSpendPeriods is how many periods expected_period_spend looks back
// (policy parameter; the protocol leaves it open).
const DefaultSpendPeriods = 3

// Inputs are what the predicate reads.
type Inputs struct {
	BestSat      uint64 `json:"best_sat"`      // best verified commitment's cumulative_sat (0 before any)
	OwedSat      uint64 `json:"owed_sat"`      // owed(payee's own meter cumulative), the period in progress included
	LookaheadSat uint64 `json:"lookahead_sat"` // lookahead_periods * expected_period_spend
	// Summaries are the last reconciled summary hashes, carried as evidence
	// for an escalation.
	Summaries []string `json:"summaries,omitempty"`
}

// Need is owed + lookahead, saturating.
func (in Inputs) Need() uint64 {
	s, c := bits.Add64(in.OwedSat, in.LookaheadSat, 0)
	if c != 0 {
		return ^uint64(0)
	}
	return s
}

// Funded is the predicate: best >= owed + lookahead. An owed + lookahead
// that overflows is never funded.
func Funded(in Inputs) bool {
	s, c := bits.Add64(in.OwedSat, in.LookaheadSat, 0)
	return c == 0 && in.BestSat >= s
}

// Terms are the contract terms the gate reads.
type Terms struct {
	LapseAction         string
	DelinquencyAction   string
	Period              time.Duration
	LookaheadPeriods    uint64
	MaxUnsettledPeriods uint64
	// StaleWindows is enforcement.stale_windows (contract version 4; 1 for
	// version 3): the credit windows a stale control input is held.
	StaleWindows uint64
	// SettleBlocks is enforcement.settle_blocks (default 6) on a net-settle
	// contract, 0 on any other: the blocks a net payment's proof may take.
	SettleBlocks uint64
}

// TermsOf reads a validated contract's enforcement terms.
func TermsOf(c *contract.Contract) Terms {
	t := Terms{
		LapseAction: c.Enforcement.LapseAction, DelinquencyAction: c.Enforcement.DelinquencyAction,
		Period: c.Period(), LookaheadPeriods: c.Settlement.LookaheadPeriods, MaxUnsettledPeriods: c.Settlement.MaxUnsettledPeriods,
		StaleWindows: contract.StaleWindowsOf(c),
	}
	if c.NetSettle() {
		t.SettleBlocks = contract.SettleBlocksOf(c)
	}
	return t
}

// StaleHold is how long a stale control input holds the last known state
// before a funded subject is throttled: max(stale_windows, 1) credit
// windows (one window when the term is absent).
func (t Terms) StaleHold() time.Duration {
	return time.Duration(max(t.StaleWindows, 1)) * t.CreditWindow()
}

// CreditWindow is max(lookahead_periods, 1) * interval_sec.
func (t Terms) CreditWindow() time.Duration {
	return time.Duration(max(t.LookaheadPeriods, 1)) * t.Period
}

// DelinquentAfter is how long a lapse lasts before the durable path is
// asked: max_unsettled_periods periods (at least one period).
func (t Terms) DelinquentAfter() time.Duration {
	return time.Duration(max(t.MaxUnsettledPeriods, 1)) * t.Period
}

// Lookahead is lookahead_periods * expected, saturating.
func (t Terms) Lookahead(expected uint64) uint64 {
	hi, lo := bits.Mul64(t.LookaheadPeriods, expected)
	if hi != 0 {
		return ^uint64(0)
	}
	return lo
}

// lapseAction maps the contract's lapse_action to the gate's action.
func (t Terms) lapseAction() Action {
	if t.LapseAction == contract.LapseDrop {
		return ActionDropped
	}
	return ActionThrottled
}

// Spend tracks expected_period_spend: the largest owed delta over the last
// Periods closed periods. It is plain data so a station can persist it.
type Spend struct {
	Periods int      `json:"periods"`
	Cum     []uint64 `json:"cum"` // owed cumulative at the end of each recent period, oldest first
}

// NewSpend returns an empty tracker over n periods (DefaultSpendPeriods when
// n < 1).
func NewSpend(n int) *Spend {
	if n < 1 {
		n = DefaultSpendPeriods
	}
	return &Spend{Periods: n}
}

// Observe records owed cumulative at the end of a period.
func (s *Spend) Observe(cum uint64) {
	n := s.Periods
	if n < 1 {
		n = DefaultSpendPeriods
	}
	s.Cum = append(s.Cum, cum)
	if len(s.Cum) > n+1 {
		s.Cum = s.Cum[len(s.Cum)-n-1:]
	}
}

// Add records a period's use, in sat.
func (s *Spend) Add(use uint64) {
	var last uint64
	if n := len(s.Cum); n > 0 {
		last = s.Cum[n-1]
	}
	s.Observe(last + min(use, math.MaxUint64-last))
}

// Expected is the largest delta between consecutive observations (the first
// observation counts from zero until a second exists).
func (s *Spend) Expected() uint64 {
	var best, prev uint64
	for i, c := range s.Cum {
		if i > 0 || len(s.Cum) == 1 {
			if c > prev && c-prev > best {
				best = c - prev
			}
		}
		prev = c
	}
	return best
}
