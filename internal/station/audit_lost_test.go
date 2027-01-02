package station

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/internal/settle"
)

// auditBoth audits both state files and checks for one finding that holds
// want, or for none when want is "".
func (r *rig) auditBoth(want string) {
	r.t.Helper()
	for _, path := range []string{r.payeeState(), r.pcfg.StatePath} {
		rep := r.audit(path)
		if want == "" && len(rep.Findings) == 0 {
			continue
		}
		if want == "" || len(rep.Findings) != 1 || !strings.Contains(rep.Findings[0], want) || rep.OK() || rep.Empty() {
			r.t.Fatalf("%s: paid %d, floor %d, empty %v, findings %q; want %q", rep.Role, rep.PaidSat, rep.FloorSat, rep.Empty(), rep.Findings, want)
		}
	}
}

// closeUntil asks for the close until both sides are closed, and goes on for
// n blocks more.
func (r *rig) closeUntil(n int) {
	r.t.Helper()
	for i := 0; i < 90 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		if !r.payer.Info().Closed {
			_ = r.payer.Close(r.ctx, "test")
		}
		r.idle(1)
	}
	if p, q := r.payer.Info(), r.payee().Info(); !p.Closed || !q.Closed {
		r.t.Fatalf("not closed: payer %+v\npayee %+v", p, q)
	}
	r.idle(n)
}

// The close's settlement never reaches a block and the payer's refund takes
// the deposit. The audit of either side says what was metered and not paid,
// also when the broadcaster refused every send and no settlement is on file.
// A close that is mined leaves no finding.
func TestAuditCloseLost(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		lose, say bool
	}{{"taken and dropped", true, true}, {"refused", true, false}, {"mined", false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			r.start()
			if tc.lose {
				r.loses(1, tc.say)
				r.restart()
			}
			r.period(1, 2_000_000, 10_000)
			r.closeUntil(25)
			floor := r.payee().Info().Floor
			if floor == 0 {
				t.Fatal("nothing metered")
			}
			if !tc.lose {
				r.auditBoth("")
				return
			}
			if !hasEvent(r.payee().Events(), "settlement_lost", "") {
				t.Fatalf("no settlement lost: %v", r.payee().Events())
			}
			r.auditBoth(fmt.Sprintf("the channel is closed with 0 sat paid of the %d sat metered", floor))
		})
	}
}

// owesOnLeg2 meters periods from n on until the floor is above what leg 1
// settled. Leg 2 does not roll meanwhile.
func (r *rig) owesOnLeg2(n uint64) {
	r.t.Helper()
	q := r.payee()
	tr, err := settle.NewTrigger(settle.Params{PeriodSec: 60, MaxUnsettledPeriods: 10_000, SafetyBlocks: 1}, rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		r.t.Fatal(err)
	}
	q.mu.Lock()
	q.trig[2] = tr
	base := q.snap.Legs[2].Base
	q.mu.Unlock()
	for i := n; i < n+12 && q.Info().Floor <= base; i++ {
		r.period(i, 2_000_000, 10_000)
	}
	if in := q.Info(); in.Floor <= base || len(r.payer.Info().Legs) != 2 {
		r.t.Fatalf("leg 2 has nothing to pay: floor %d, base %d, legs %+v", in.Floor, base, r.payer.Info().Legs)
	}
}

// The same after an earlier leg: what that leg paid counts. With that leg's
// settlement lost as well, the close's loss is found besides it.
func TestAuditLaterCloseLost(t *testing.T) {
	t.Parallel()
	t.Run("first leg paid", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		r.payeeWallet()
		r.start()
		n := r.rolled(false)
		r.loses(2, true)
		r.restart()
		r.owesOnLeg2(n)
		paid := r.payee().snap.Settlements[0].Out0Sat
		r.closeUntil(80)
		r.auditBoth(fmt.Sprintf("closed with %d sat paid of the %d sat metered", paid, r.payee().Info().Floor))
	})
	t.Run("first leg lost", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		n := r.rollLost(60)
		r.payerAlone(1)
		r.restart()
		r.idle(4)
		r.period(n, 2_000_000, 10_000)
		if r.payee().snap.LostSat == 0 {
			t.Fatalf("leg 1 not lost: %v", r.payee().Events())
		}
		r.loses(2, true)
		r.restart()
		r.owesOnLeg2(n + 1)
		r.closeUntil(80)
		for _, path := range []string{r.payeeState(), r.pcfg.StatePath} {
			rep := r.audit(path)
			all := strings.Join(rep.Findings, "\n")
			if len(rep.Findings) != 2 || !strings.Contains(all, "was never paid") || !strings.Contains(all, "the channel is closed with 0 sat paid") {
				t.Fatalf("%s: paid %d, floor %d, findings %q", rep.Role, rep.PaidSat, rep.FloorSat, rep.Findings)
			}
		}
	})
}

// A claim whose settlement is lost: the payer is gone, so the channel is not
// closed, and no leg is left to pay what was metered.
func TestAuditClaimLost(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.start()
	r.period(1, 2_000_000, 10_000)
	c := r.loses(1, true)
	r.link.Close()
	r.sv.Close()
	qcfg := r.qcfg
	qcfg.StatePath, qcfg.Chain = r.payeeState(), c
	q, err := Restore(r.ctx, qcfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Claim(r.ctx); err != nil && len(q.Info().Settlements) == 0 {
		t.Fatal(err)
	}
	r.payerAlone(1)
	_, _ = q.Claim(r.ctx) // finds the loss
	rep := r.audit(r.payeeState())
	if !hasEvent(q.Events(), "settlement_lost", "") || q.Info().Closed || len(rep.Findings) != 1 || !strings.Contains(rep.Findings[0], "no leg is open to pay") {
		t.Fatalf("closed %v, findings %q; events %v", q.Info().Closed, rep.Findings, q.Events())
	}
}

// A settlement the broadcaster took and the network dropped is said to be
// unmined once after a few blocks and once near the leg's refund lock time,
// also by a payee restarted at every block. One that is mined is not.
func TestSettlementUnminedWarned(t *testing.T) {
	t.Parallel()
	for _, lose := range []bool{true, false} {
		t.Run(fmt.Sprint("lost ", lose), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 20
			r.start()
			if lose {
				r.loses(1, true)
				r.restart()
			}
			r.period(1, 2_000_000, 10_000)
			if err := r.payer.Close(r.ctx, "test"); err != nil {
				t.Fatal(err)
			}
			r.step()
			lock := r.payer.Info().Legs[0].RefundLockTime
			at := map[string]uint32{} // the tip each warning came at
			for r.chain.Height()+2 < lock {
				r.mine()
				r.restart()
				r.step()
				for _, k := range []string{"keep this payee running until settlement_verified", "through another broadcaster"} {
					n := countEvents(r.payee(), "settlement_unmined", k)
					if n > 1 {
						t.Fatalf("%q logged %d times: %v", k, n, r.payee().Events())
					}
					if n == 1 && at[k] == 0 {
						at[k] = r.chain.Height()
					}
				}
			}
			n := countEvents(r.payee(), "settlement_unmined", "")
			if !lose {
				if n != 0 {
					t.Fatalf("a mined settlement is warned of: %v", r.payee().Events())
				}
				return
			}
			early, late := at["keep this payee running until settlement_verified"], at["through another broadcaster"]
			if n != 2 || early == 0 || early+5 > late || late+3 < lock || late > lock {
				t.Fatalf("%d warnings at %d and %d, lock time %d: %v", n, early, late, lock, r.payee().Events())
			}
		})
	}
}
