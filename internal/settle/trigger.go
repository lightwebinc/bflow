package settle

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
)

// Rand is the jitter source. Production uses CryptoRand, fresh per leg
// (design 3.9); tests inject a seeded source so trigger timing is
// deterministic. math/rand/v2's *Rand satisfies it.
type Rand interface{ Uint64() uint64 }

type cryptoRand struct{}

func (cryptoRand) Uint64() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand does not fail on supported platforms (Go 1.24+).
		panic(err)
	}
	return binary.LittleEndian.Uint64(b[:])
}

// CryptoRand draws from crypto/rand.
func CryptoRand() Rand { return cryptoRand{} }

// Reason names the trigger that fired.
type Reason string

// Trigger reasons (design 3.9).
const (
	ReasonNone         Reason = ""
	ReasonElapsed      Reason = "elapsed"
	ReasonAmount       Reason = "amount"
	ReasonUnits        Reason = "units"
	ReasonRefundSafety Reason = "refund_safety"
	ReasonDeposit      Reason = "deposit"
)

// Params are one leg's trigger terms: the contract's, plus two PoC policy
// parameters (not terms, design section 7).
type Params struct {
	PeriodSec            uint64 // settlement.interval_sec
	MaxUnsettledPeriods  uint64 // settlement.max_unsettled_periods: the elapsed bound
	JitterPct            uint64 // settlement.interval_jitter_pct
	AmountThresholdSat   uint64 // settlement.amount_threshold_sat; 0 disables
	UnitsThreshold       uint64 // settlement.units_threshold; 0 disables
	MinimumSettlementSat uint64 // pricing.minimum_settlement_sat

	// SafetyBlocks: settle once tip + 1 + SafetyBlocks reaches
	// refund_locktime, before the payer's refund can mature (docs/treasury.md
	// "force settlement before a payer's refund window opens"). A refund with
	// nLockTime L is final for block L + 1, so the settlement broadcast at the
	// firing tip has SafetyBlocks blocks to be mined in before the refund can
	// race it. At least 1. Set it equal to the payee's
	// channel.PayeePolicy.SafetyBlocks, which stops accepting commitments on
	// the leg at the same height, and keep the payee's MinRefundBlocks at
	// least confirmation_depth + SafetyBlocks + 2 (the payee enforces that)
	// so a leg funded to depth has blocks left to serve in. PoC parameter.
	SafetyBlocks uint32
	// RollMarginSat: settle once the leg's remaining deposit falls below it.
	// PoC parameter (design: two periods of headroom).
	RollMarginSat uint64
}

// ParamsFrom takes the terms from a validated contract.
func ParamsFrom(c *contract.Contract, safetyBlocks uint32, rollMarginSat uint64) Params {
	return Params{
		PeriodSec:            c.Settlement.IntervalSec,
		MaxUnsettledPeriods:  c.Settlement.MaxUnsettledPeriods,
		JitterPct:            c.Settlement.IntervalJitterPct,
		AmountThresholdSat:   c.Settlement.AmountThresholdSat,
		UnitsThreshold:       c.Settlement.UnitsThreshold,
		MinimumSettlementSat: c.Pricing.MinimumSettlementSat,
		SafetyBlocks:         safetyBlocks,
		RollMarginSat:        rollMarginSat,
	}
}

// ErrParams refuses trigger parameters outside the contract bounds.
var ErrParams = errors.New("settle: invalid trigger parameters")

// Trigger is one leg's trigger set with its jitter drawn once, when the leg
// opens (design 3.9: J uniform in [-pct, +pct], fresh per leg, one draw per
// threshold).
type Trigger struct {
	p                      Params
	jElapsed, jAmt, jUnits int64 // basis points
	elapsed                time.Duration
	amount, units          uint64
}

// NewTrigger draws the leg's jitter from r and scales the thresholds.
func NewTrigger(p Params, r Rand) (*Trigger, error) {
	switch {
	case r == nil:
		return nil, fmt.Errorf("%w: nil jitter source", ErrParams)
	case p.PeriodSec < 1 || p.PeriodSec > contract.MaxIntervalSec:
		return nil, fmt.Errorf("%w: period %d", ErrParams, p.PeriodSec)
	case p.MaxUnsettledPeriods < 1 || p.MaxUnsettledPeriods > contract.MaxPeriods:
		return nil, fmt.Errorf("%w: max_unsettled_periods %d", ErrParams, p.MaxUnsettledPeriods)
	case p.JitterPct > contract.MaxJitterPct:
		return nil, fmt.Errorf("%w: jitter %d%%", ErrParams, p.JitterPct)
	case p.SafetyBlocks < 1:
		return nil, fmt.Errorf("%w: safety_blocks %d, want at least 1", ErrParams, p.SafetyBlocks)
	case p.AmountThresholdSat > contract.MaxMoneySat || p.MinimumSettlementSat > contract.MaxMoneySat || p.RollMarginSat > contract.MaxMoneySat:
		return nil, fmt.Errorf("%w: amount above the money supply", ErrParams)
	}
	t := &Trigger{p: p}
	t.jElapsed = drawBP(r, p.JitterPct)
	t.jAmt = drawBP(r, p.JitterPct)
	t.jUnits = drawBP(r, p.JitterPct)
	// periods * period <= 10,000 * 31.6e6 s: no uint64 overflow. A Duration
	// holds about 292 years, so a longer bound saturates (never fires).
	secs := scaleBP(p.MaxUnsettledPeriods*p.PeriodSec, t.jElapsed)
	if secs > uint64(math.MaxInt64/int64(time.Second)) {
		t.elapsed = time.Duration(math.MaxInt64)
	} else {
		t.elapsed = time.Duration(secs) * time.Second
	}
	t.amount = scaleBP(p.AmountThresholdSat, t.jAmt)
	t.units = scaleBP(p.UnitsThreshold, t.jUnits)
	return t, nil
}

// drawBP draws uniformly from [-pct*100, +pct*100] basis points, without
// modulo bias.
func drawBP(r Rand, pct uint64) int64 {
	if pct == 0 {
		return 0
	}
	span := 2*pct*100 + 1
	limit := math.MaxUint64 - math.MaxUint64%span
	for {
		v := r.Uint64()
		if v < limit {
			return int64(v%span) - int64(pct*100)
		}
	}
}

// scaleBP is x * (10000 + j) / 10000, rounded down, for j in (-10000,
// 10000). The product is taken in 128 bits, so any uint64 x is safe; a
// result above uint64 saturates.
func scaleBP(x uint64, j int64) uint64 {
	hi, lo := bits.Mul64(x, uint64(10_000+j))
	if hi >= 10_000 {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, 10_000)
	return q
}

// Thresholds reports the jittered thresholds: the elapsed bound, the amount
// and the units (0 for a disabled threshold).
func (t *Trigger) Thresholds() (elapsed time.Duration, amountSat, units uint64) {
	return t.elapsed, t.amount, t.units
}

// Progress is one leg's state as the payee's settler sees it.
type Progress struct {
	LegStart            time.Time // the leg's first accepted commitment
	Now                 time.Time
	OwedSinceSettleSat  uint64 // best out0 on the leg: cumulative - settled_base
	UnitsSinceSettle    uint64 // primary units since the last settlement
	Height              uint32 // lab chain tip
	RefundLockTime      uint32
	RemainingDepositSat uint64 // deposit - settle_fee - best out0
}

// Decision is what Evaluate concluded.
type Decision struct {
	Fire   bool
	Reason Reason // the trigger that fired, or that tripped and was carried
	// Carried: an amount or units trigger tripped below
	// minimum_settlement_sat and the balance carries forward. Commitments are
	// cumulative, so carrying needs no state beyond settled_base.
	Carried bool
}

// Evaluate checks the triggers in the order refund safety, deposit,
// elapsed, amount, units. The first three fire regardless of
// minimum_settlement_sat (they bound the carry, design 3.9); amount and units
// below the minimum are carried. Nothing fires with nothing owed on the leg:
// a commitment with a zero output 0 is never accepted, so there is nothing to
// broadcast (the payer's refund covers an idle leg).
func (t *Trigger) Evaluate(p Progress) Decision {
	if p.OwedSinceSettleSat == 0 {
		return Decision{}
	}
	// The refund is final for block RefundLockTime + 1, which can follow
	// tip RefundLockTime: fire while the settlement still has SafetyBlocks
	// blocks to be mined in first.
	if p.RefundLockTime > 0 && uint64(p.Height)+1+uint64(t.p.SafetyBlocks) >= uint64(p.RefundLockTime) {
		return Decision{Fire: true, Reason: ReasonRefundSafety}
	}
	if p.RemainingDepositSat < t.p.RollMarginSat {
		return Decision{Fire: true, Reason: ReasonDeposit}
	}
	if !p.LegStart.IsZero() && p.Now.Sub(p.LegStart) >= t.elapsed {
		return Decision{Fire: true, Reason: ReasonElapsed}
	}
	below := p.OwedSinceSettleSat < t.p.MinimumSettlementSat
	if t.p.AmountThresholdSat > 0 && p.OwedSinceSettleSat >= t.amount {
		return Decision{Fire: !below, Reason: ReasonAmount, Carried: below}
	}
	if t.p.UnitsThreshold > 0 && p.UnitsSinceSettle >= t.units {
		return Decision{Fire: !below, Reason: ReasonUnits, Carried: below}
	}
	return Decision{}
}
