package station

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/script"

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

// noCoin is a wallet that has no coin while off is set.
type noCoin struct {
	Wallet
	off atomic.Bool
}

func (w *noCoin) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w.off.Load() {
		return nil, nil, errors.New("no coin")
	}
	return w.Wallet.Inputs(ctx, sats)
}

// Leg 1's claim is lost and the channel goes on. The payee's file says so
// while no leg is open to pay what it would have. Once leg 2 has paid for it
// nothing is said any more, also with new use and no leg 3 yet, nor while
// leg 2's claim was refused once and is still on its way.
func TestAuditLostThenRepaid(t *testing.T) {
	t.Parallel()
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprint("leg 2 refused once ", refused), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			r.payeeWallet()
			w := &noCoin{Wallet: r.pcfg.Wallet}
			r.pcfg.Wallet = w
			r.start()
			c := r.loses(1, true)
			r.restart()
			check := func(when string, paid, floor uint64, want string) {
				t.Helper()
				_ = r.chain.MineEmpty(1)
				rep := r.audit(r.payeeState())
				if rep.PaidSat != paid || rep.FloorSat != floor || r.payee().Info().Closed || (want == "") != rep.OK() || !strings.Contains(strings.Join(rep.Findings, "; "), want) {
					t.Fatalf("%s: paid %d of %d, want %d of %d; findings %q, want %q", when, rep.PaidSat, rep.FloorSat, paid, floor, rep.Findings, want)
				}
			}
			r.period(1, 2_000_000, 10_000)
			r.link.Close()
			_, _ = r.payee().Claim(r.ctx)
			r.payerAlone(1)
			w.off.Store(true)
			r.pcfg.Policy.RefundBlocks = 60
			r.restart()
			r.idle(3)
			check("leg 1 ended, no coin yet", 0, 2_000, "no leg is open to pay")
			w.off.Store(false)
			r.idle(6)
			r.period(2, 1_000_000, 10_000)
			check("leg 2 open", 0, 3_000, "")
			w.off.Store(true)
			if refused {
				c.say = false
				c.fund[r.payer.Info().Legs[1].FundingTxid] = true
			}
			r.link.Close()
			_, _ = r.payee().Claim(r.ctx)
			if refused {
				if len(r.payee().snap.Unbroadcast) != 1 {
					t.Fatal("leg 2's claim is not on its way: the test proves nothing")
				}
				check("leg 2's claim refused once", 0, 3_000, "")
				clear(c.fund)
				clear(c.lost)
				r.sv.Step(r.ctx)
				r.mine()
				r.sv.Step(r.ctx)
			}
			r.restart()
			r.idle(4)
			check("leg 2 settled", 3_000, 3_000, "")
			r.period(3, 500_000, 10_000)
			if n := len(r.payee().Info().Legs); n != 2 {
				t.Fatalf("%d legs: the test proves nothing", n)
			}
			check("more use, no leg 3 yet", 3_000, 3_500, "")
		})
	}
}

// A late return, an earlier loss and a lost close: each is counted once, so
// the first two do not hide the third.
func TestAuditLateAndLostCountedOnce(t *testing.T) {
	t.Parallel()
	a := &auditState{sf: &stateFile{Role: "payee"}, c: newRig(t, nil).c}
	a.sf.Snap.Closed = true
	a.sf.Snap.Legs = map[uint32]*legInfo{1: {Index: 1, State: "settled", SettledSeq: 2, BaseAfter: 3_000}, 2: {Index: 2, State: "settled"}}
	a.sf.Snap.Settlements = []Settlement{{Leg: 1, Seq: 2, Lost: "x"}}
	a.owed = []OwedReturn{{Leg: 2, RefundSat: 1_000, Late: true, Announced: true}}
	for _, tc := range []struct {
		floor uint64
		found bool
	}{{7_000, false}, {9_000, true}} { // paid 3,000, lost 3,000, late 1,000
		rep := &AuditReport{PaidSat: 3_000, FloorSat: tc.floor, Settlements: []AuditLine{{FloorSat: 7_000}}}
		late := a.lateNotTaken(rep)
		a.unpaidAtEnd(rep, satAdd(a.lostBefore(math.MaxUint32), late))
		if got := strings.Contains(strings.Join(rep.Findings, "; "), "the channel is closed with 3000 sat paid"); late != 1_000 || got != tc.found {
			t.Errorf("floor %d: late %d, findings %q", tc.floor, late, rep.Findings)
		}
	}
}

// A lost settlement the cumulative counts is a finding while the channel is
// short, and a note once all that was metered is paid even so.
func TestAuditLostMadeUp(t *testing.T) {
	t.Parallel()
	a := &auditState{sf: &stateFile{Role: "payee"}}
	a.sf.Snap.Legs = map[uint32]*legInfo{1: {Index: 1, State: "settled", SettledSeq: 2, BaseAfter: 3_000}}
	a.sf.Snap.Settlements = []Settlement{{Leg: 1, Seq: 2, Lost: "x"}}
	for _, tc := range []struct {
		paid   uint64
		unread bool
		note   bool
	}{{4_999, false, false}, {5_000, false, true}, {5_000, true, false}} {
		rep := &AuditReport{PaidSat: tc.paid, FloorSat: 5_000}
		if lost := a.lostCounted(rep, tc.unread); lost != 3_000 || rep.OK() != tc.note || (len(rep.Notes) == 1) != tc.note {
			t.Errorf("paid %d, unread %v: lost %d, findings %q, notes %q", tc.paid, tc.unread, lost, rep.Findings, rep.Notes)
		}
	}
}

// Credit on file as owed back is reported only as far as more is paid than
// was metered, over all legs together, from either side's file.
func TestAuditOwedNoMoreThanPaid(t *testing.T) {
	t.Parallel()
	for _, role := range []string{"payee", "payer"} {
		a := &auditState{sf: &stateFile{Role: role}}
		a.sf.Snap.Credits = []CreditRec{{Leg: 2, Seq: 3, OwedSat: 1_000}, {Leg: 3, Seq: 4, OwedSat: 4_076}}
		for _, tc := range []struct {
			paid uint64
			want []string
		}{
			{8_000, nil},
			{9_200, []string{"leg 3: 1200 sat"}},
			{20_000, []string{"leg 3: 4076 sat", "leg 2: 1000 sat"}},
		} {
			rep := &AuditReport{PaidSat: tc.paid, FloorSat: 8_000}
			a.creditOwed(rep, 0, false)
			ok := len(rep.Findings) == len(tc.want)
			for i := 0; ok && i < len(tc.want); i++ {
				ok = strings.HasPrefix(rep.Findings[i], tc.want[i])
			}
			if !ok {
				t.Errorf("%s, paid %d: findings %q, want %q", role, tc.paid, rep.Findings, tc.want)
			}
		}
		rep := &AuditReport{PaidSat: 0, FloorSat: 8_000}
		if a.creditOwed(rep, 0, true); len(rep.Findings) != 2 {
			t.Errorf("%s, a settlement not read: findings %q", role, rep.Findings)
		}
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
