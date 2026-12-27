package station

import (
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// R308 (R263): the payer's opening commitment was three quarters of
// prepay_cap_sat (InitialSpendSat defaulted to cap / (HeadroomPeriods+1)),
// so a consumer whose first period cost more than a third of the cap went
// over owed plus lookahead when the payee closed that period, and was
// throttled until the first reconciliation raised the commitment. The
// opening is now the whole cap, the credit every later commitment carries
// above its floor.
func TestOpeningCommitmentIsTheCap(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.qcfg.Policy.InitialSpendSat, r.pcfg.Policy.InitialSpendSat = 0, 0
	r.start()
	capSat := r.c.Settlement.PrepayCapSat
	if pi := r.payer.Info(); pi.BestCum != capSat || pi.Floor != 0 {
		t.Fatalf("opening commitment %d (floor %d), want the prepay cap %d", pi.BestCum, pi.Floor, capSat)
	}
	// Period 1 costs 40 % of the cap (example schedule: 1 sat per 1,000
	// bytes): owed plus one period of lookahead is 80 % of the cap, above
	// the old three-quarter opening.
	bytes := capSat * 4 / 10 * 1000
	r.ingestSide("payer", 1, bytes)
	r.ingestSide("payee", 1, bytes)
	_, pe, _ := summary.PeriodBounds(r.payer.Contract(), 1)
	r.clock.Set(pe.Add(3 * time.Second))
	// The payee closes period 1 before the payer has reconciled it or
	// signed anything on it: the gate is decided on the opening alone.
	r.sv.Step(r.ctx)
	r.quiesce()
	if qi := r.payee().Info(); qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("throttled on the opening commitment after period 1: %+v", qi.Gate)
	}
	r.step()
	if qi := r.payee().Info(); qi.Reconciled != 1 || qi.Gate.Action != enforce.ActionFunded || qi.Flagged != 0 {
		t.Fatalf("after period 1: %+v", qi)
	}
}
