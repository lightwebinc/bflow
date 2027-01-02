package station

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/internal/channel"
)

// A payee closed, and the refund of the credit an earlier roll carried is
// not out: a token could not be read, or the broadcaster refuses the refund.
// The audit of its file says so instead of "ok". Once the refund is mined
// both files are clean.
func TestAuditClosedCreditUnsent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, want string }{
		{"token not read", "is not built yet"},
		{"refund refused", "is not recorded as taken by the chain yet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			fl := &flakyBEEF{Chain: r.qcfg.Chain}
			re := &refuseReturns{Chain: fl}
			r.qcfg.Chain = re
			r.start()
			r.rolled(false)
			if tc.name == "token not read" {
				fl.txid.Store(r.payee().Info().Settlements[0].Txid)
				fl.on.Store(true)
			} else {
				re.scripts = r.returnScripts(2, true)
			}
			if err := r.payer.Close(r.ctx, "test"); err != nil {
				t.Fatal(err)
			}
			r.idle(2)
			if q := r.payee().Info(); !q.Closed || len(q.Settlements) != 1 || len(q.Credits) != 0 {
				t.Fatalf("the payee is not closed with its refund unsent: %+v", q)
			}
			rep := r.audit(r.payeeState())
			if rep.OK() || len(rep.Findings) != 1 || !strings.Contains(rep.Findings[0], tc.want) {
				t.Fatalf("paid %d, floor %d, findings %q, notes %q", rep.PaidSat, rep.FloorSat, rep.Findings, rep.Notes)
			}
			fl.on.Store(false)
			re.scripts = nil
			r.idle(3)
			r.auditBoth("")
		})
	}
}

// With nothing metered, a payee that settles alone pays the refund's fee out
// of the credit it returns. What stays with it is small, and each side's file
// says what it knows: below dust it is not sent back, above it the payee
// still owes it, and the payer's file cannot tell. After a close, the close
// token and the same credit on an earlier leg are not owed besides.
func TestAuditSmallRest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		perKB, rest uint64
		owed        bool
	}{{100, 16, false}, {200, 32, true}, {1000, 160, true}} {
		t.Run(fmt.Sprint(tc.perKB), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			r.qcfg.Policy.CreditFeePerKB = tc.perKB
			r.start()
			h, err := r.client.CurrentHeight(r.ctx)
			if err != nil {
				t.Fatal(err)
			}
			r.link.Close()
			r.mineN(int(r.payer.Info().Legs[0].RefundLockTime-h) - 2)
			for range 4 {
				r.payee().Step(r.ctx)
				r.mine()
			}
			r.restart()
			r.period(1, 0, 0)
			r.idle(4)
			check := func(when string, leg int, paid uint64) {
				t.Helper()
				q, p := r.audit(r.payeeState()), r.audit(r.pcfg.StatePath)
				if q.PaidSat != paid || p.PaidSat != paid || q.FloorSat != 0 {
					t.Fatalf("%s: payee paid %d, payer paid %d, want %d; floor %d", when, q.PaidSat, p.PaidSat, paid, q.FloorSat)
				}
				if !p.OK() || len(p.Notes) != 1 || !strings.Contains(p.Notes[0], fmt.Sprintf("leg %d: the payee kept %d sat above what was metered", leg, tc.rest)) {
					t.Errorf("%s: payer findings %q, notes %q", when, p.Findings, p.Notes)
				}
				if tc.owed {
					if len(q.Findings) != 1 || !strings.Contains(q.Findings[0], fmt.Sprintf("leg %d: %d sat of unused prepaid credit is still owed back", leg, tc.rest)) {
						t.Errorf("%s: payee findings %q, notes %q", when, q.Findings, q.Notes)
					}
				} else if !q.OK() || len(q.Notes) != 1 || !strings.Contains(q.Notes[0], fmt.Sprintf("leg %d: the payee kept %d sat of unused prepaid credit, too little to send back", leg, tc.rest)) {
					t.Errorf("%s: payee findings %q, notes %q", when, q.Findings, q.Notes)
				}
			}
			check("settled alone", 1, tc.rest)
			r.closeUntil(4)
			check("closed", 2, tc.rest+channel.CloseTokenSat)
		})
	}
}
