package station

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

type moodyWallet struct {
	Wallet
	on bool
}

func (w *moodyWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w.on {
		return nil, nil, errors.New("no coin")
	}
	return w.Wallet.Inputs(ctx, sats)
}

// lastUse meters period n on both sides; the payer's summary reaches the
// payee, and the payer is gone before it has the payee's.
func (r *rig) lastUse(n, bytes uint64) {
	r.t.Helper()
	_, pe, _ := summary.PeriodBounds(r.payer.Contract(), n)
	for name, st := range map[string]*Station{"payee": r.payee(), "payer": r.payer} {
		r.cum[name] += bytes
		if _, err := st.Ingest(r.reading(name, n, bytes)); err != nil {
			r.t.Fatal(err)
		}
	}
	r.clock.Set(pe.Add(3e9))
	r.payer.Step(r.ctx)
	r.quiesce()
	r.link.Close()
	r.sv.Step(r.ctx)
}

// closesWithoutLeg closes the payer, whose wallet refuses, and checks that it
// needs no further leg, claims no credit, and has paid the floor exactly.
func (r *rig) closesWithoutLeg() {
	t := r.t
	t.Helper()
	legs := len(r.payer.Info().Legs)
	var err error
	for i := 0; i < 20 && !r.payer.Info().Closed; i++ {
		err = r.payer.Close(r.ctx, "test")
		r.step()
		r.mine()
	}
	p, q := r.payer.Info(), r.payee().Info()
	if !p.Closed || !q.Closed || len(p.Legs) != legs {
		t.Fatalf("closed %v and %v with %d legs, %d before: %v; %+v", p.Closed, q.Closed, len(p.Legs), legs, err, p.Legs)
	}
	if kept := p.Legs[legs-1].BaseAfter; kept != q.Floor || p.CreditDueSat != 0 {
		t.Fatalf("paid %d of %d metered, %d sat claimed back", kept, q.Floor, p.CreditDueSat)
	}
	if err := RefuseClosedState(r.pcfg.StatePath); !errors.Is(err, ErrChannelClosed) {
		t.Fatalf("the file still waits for something: %v", err)
	}
}

// TestHeadroomUsedBeforeSettlement: the payer is away, and the payee settles
// by an older commitment whose headroom covers a period reconciled since; it
// returns the rest. All is paid: the payer closes without another leg and
// claims nothing back. Service after the settlement still needs the leg.
func TestHeadroomUsedBeforeSettlement(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		used, after uint64
	}{{"little used", 100_000, 0}, {"most used", 1_500_000, 0}, {"used again after", 1_500_000, 400_000}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, func(c *contract.Contract) { c.Settlement.PrepayCapSat = 10_000 })
			w := &moodyWallet{Wallet: r.pcfg.Wallet}
			r.pcfg.Wallet = w
			r.pcfg.Policy.RefundBlocks = 20
			r.start()
			w.on = true // leg 1 is the only one
			for n := uint64(1); n <= 3; n++ {
				r.period(n, 2_000_000, 10_000)
			}
			r.lastUse(4, tc.used)
			r.toRefundSafety()
			r.sv.Step(r.ctx)
			q := r.payee().Info()
			if len(q.Settlements) != 1 || len(q.Credits) != 1 || q.Credits[0].RefundSat == 0 || q.Credits[0].OwedSat != 0 || q.Settlements[0].Cumulative-q.Credits[0].RefundSat != q.Floor {
				t.Fatalf("settlements %+v, credits %+v, floor %d", q.Settlements, q.Credits, q.Floor)
			}
			r.restart()
			if l := r.payer.snap.Legs[1]; l.State != "settled" || l.BaseAfter <= l.FloorSat+1_000 || !l.AllBack {
				t.Fatalf("leg 1: %+v", l)
			}
			r.restart() // what the payer knows of the leg is on file
			if tc.after == 0 {
				r.closesWithoutLeg()
				return
			}
			r.period(5, tc.after, 10_000)
			for range 10 {
				if err := r.payer.Close(r.ctx, "test"); err == nil || r.payer.Info().Closed {
					t.Fatal("closed with service not paid")
				}
				r.step()
				r.mine()
			}
			w.on = false
			r.closesAtTheFloor()
		})
	}
}

// TestHeadroomUsedAndReturnOwed: as above, but the payee cannot return all
// the credit with the settlement and owes the rest. Until that is back the
// payer cannot tell it from service, and does not close on it; then all is
// paid, and it closes without another leg.
func TestHeadroomUsedAndReturnOwed(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := &moodyWallet{Wallet: r.pcfg.Wallet}
	r.pcfg.Wallet = w
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	n := r.rolled(false)
	w.on = true
	fl.txid.Store(r.payee().Info().Settlements[0].Txid)
	fl.on.Store(true)
	r.lastUse(n+1, 500_000)
	r.mineUntil(2)
	r.sv.Step(r.ctx)
	q := r.payee().Info()
	if len(q.Credits) != 1 || q.Credits[0].OwedSat == 0 {
		t.Fatalf("nothing owed: %+v, settlements %+v", q.Credits, q.Settlements)
	}
	r.restart()
	last := r.payer.snap.Legs[uint32(len(r.payer.Info().Legs))]
	if last.State != "settled" || last.AllBack {
		t.Fatalf("last leg: %+v", last)
	}
	if err := r.payer.Close(r.ctx, "test"); err == nil || r.payer.Info().Closed {
		t.Fatal("closed while the payee owes a return the payer does not know of")
	}
	fl.on.Store(false)
	for i := 0; i < 20 && !last.AllBack; i++ {
		r.step()
		r.mine()
	}
	if !last.AllBack {
		t.Fatalf("not returned: %+v; events %v", r.payee().Info().OwedReturns, r.payee().Events())
	}
	r.closesWithoutLeg()
}

// toRefundSafety mines up to the payee's own settlement of leg 1.
func (r *rig) toRefundSafety() {
	r.t.Helper()
	h, err := r.client.CurrentHeight(r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	r.mineN(int(r.payer.Info().Legs[0].RefundLockTime-h) - 2)
}

// TestIdleCloseInRunningPeriod: all before is paid, and both meters count
// service in the running period. The payer's own close, which needs no leg
// otherwise, waits for that period, the payee there or gone; the next leg
// then pays.
func TestIdleCloseInRunningPeriod(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		gone bool
		end  string // the contract's: period 5 is its last
	}{{false, ""}, {true, ""}, {false, "2026-09-28T00:05:00Z"}} {
		gone := tc.gone
		t.Run(fmt.Sprintf("gone %v end %q", gone, tc.end), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, func(c *contract.Contract) {
				c.Settlement.PrepayCapSat = 10_000
				if tc.end != "" {
					c.ExpiresAt = tc.end
				}
			})
			w := &moodyWallet{Wallet: r.pcfg.Wallet}
			r.pcfg.Wallet = w
			r.pcfg.Policy.RefundBlocks = 20
			r.start()
			w.on = true
			for n := uint64(1); n <= 3; n++ {
				r.period(n, 2_000_000, 10_000)
			}
			r.lastUse(4, 1_500_000)
			r.toRefundSafety()
			r.sv.Step(r.ctx)
			r.restart()
			for name, st := range map[string]*Station{"payee": r.payee(), "payer": r.payer} {
				r.cum[name] += 800_000
				if _, err := st.Ingest(r.reading(name, 5, 800_000)); err != nil {
					t.Fatal(err)
				}
			}
			if gone {
				r.link.Close()
			}
			if err := r.payer.Close(r.ctx, "test"); !errors.Is(err, ErrNotYet) || r.payer.Info().Closed {
				t.Fatalf("closed inside the period: %v", err)
			}
			_, pe, _ := summary.PeriodBounds(r.payer.Contract(), 5)
			r.clock.Set(pe.Add(3e9))
			if gone {
				r.payer.Step(r.ctx)
				r.sv.Step(r.ctx) // what it metered is on file
				if err := r.payer.Close(r.ctx, "test"); !errors.Is(err, ErrNotYet) || r.payer.Info().Closed {
					t.Fatalf("closed without the payee's summary: %v", err)
				}
				r.restart()
			}
			r.step()
			w.on = false
			r.closesAtTheFloor()
			if f := r.payee().Info().Floor; f != r.cum["payee"]/1000 {
				t.Fatalf("paid to %d of %d metered", f, r.cum["payee"]/1000)
			}
		})
	}
}

// TestHeadroomAfterLostSettlement: the channel's cumulative counts a
// settlement that was never mined (the payer's refund took its leg), and the
// payee then settles the last leg by headroom and returns the rest. The payer
// closes without another leg and claims nothing back; what was lost is not
// counted as paid for service.
func TestHeadroomAfterLostSettlement(t *testing.T) {
	t.Parallel()
	for _, after := range []uint64{0, 3_000_000} {
		t.Run(fmt.Sprint("used after ", after), func(t *testing.T) {
			t.Parallel()
			headroomAfterLost(t, after)
		})
	}
}

// headroomAfterLost: service of after bytes more, still below what the leg
// kept, is no reason for a leg either: none could be charged for it.
func headroomAfterLost(t *testing.T, after uint64) {
	r := newRig(t, func(c *contract.Contract) { c.Settlement.PrepayCapSat = 40_000 })
	n := r.rollLost(60)
	r.payerAlone(1)
	r.pcfg.Policy.RefundBlocks, r.pcfg.Policy.HeadroomPeriods = 60, 12
	w := &moodyWallet{Wallet: r.pcfg.Wallet}
	r.pcfg.Wallet = w
	r.restart()
	r.idle(4)
	for range 5 {
		r.period(n, 2_000_000, 10_000)
		r.mine()
		n++
	}
	w.on = true
	r.headroomLast(r.payer.Info().Reconciled+1, func() bool { return r.payer.snap.TakenSat > 0 })
	if p, q := r.payer.snap, r.payee().snap; p.TakenSat != q.LostSat {
		t.Fatalf("taken %d, lost %d", p.TakenSat, q.LostSat)
	}
	if after > 0 {
		r.period(r.payer.Info().Reconciled+1, after, 10_000)
		last := r.payer.snap.Legs[uint32(len(r.payer.Info().Legs))]
		if f := r.payee().Info().Floor; f <= last.BaseAfter-r.payer.snap.TakenSat || f > last.BaseAfter {
			t.Fatalf("floor %d is not in what was lost: kept %d, taken %d", f, last.BaseAfter, r.payer.snap.TakenSat)
		}
	}
	r.closesOnHeadroom()
}

// TestHeadroomAfterLateReturn: as above with a return of credit that came
// back late, which the cumulative still counts.
func TestHeadroomAfterLateReturn(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, before, _, hold := r.stuckReturn()
	r.pcfg.Policy.RefundBlocks = 60
	r.restart()
	r.leg3OnOldBase(hold)
	for range 3 {
		r.step()
		hold()
		r.mine()
	}
	// leg 3 is the last
	w := &moodyWallet{Wallet: r.pcfg.Wallet, on: true}
	r.pcfg.Wallet = w
	r.payer.mu.Lock()
	r.payer.cfg.Wallet = w
	r.payer.mu.Unlock()
	for k := n + 1; k < n+4; k++ {
		r.period(k, 500_000, 10_000)
	}
	r.idle(2) // the return is mined at last
	if l := r.payer.Info().Legs; len(l) != 3 || l[2].Base != before {
		t.Fatalf("leg 3 is not on the old base %d: %+v", before, l)
	}
	r.headroomLast(r.payer.Info().Reconciled+1, func() bool { return r.payer.snap.LateSat > 0 })
	if p, q := r.payer.snap, r.payee().snap; p.LateSat == 0 || p.LateSat != q.LateSat {
		t.Fatalf("late %d and %d", p.LateSat, q.LateSat)
	}
	r.closesOnHeadroom()
}

// headroomLast has the payee settle the last leg, the payer gone, by headroom
// that covers a last period n, with the payer back after.
func (r *rig) headroomLast(n uint64, ready func() bool) {
	r.t.Helper()
	if !ready() {
		r.t.Fatalf("not set up: %+v", r.payer.Info())
	}
	r.lastUse(n, 400_000)
	legs := r.payer.Info().Legs
	h, err := r.client.CurrentHeight(r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	r.mineN(int(legs[len(legs)-1].RefundLockTime-h) - 2)
	r.sv.Step(r.ctx)
	r.restart()
	r.idle(2)
	last := r.payer.snap.Legs[uint32(len(legs))]
	if last.State != "settled" || !last.AllBack {
		r.t.Fatalf("last leg %+v; payee credits %+v", last, r.payee().Info().Credits)
	}
}

// closesOnHeadroom closes the payer, whose wallet refuses, with no further
// leg, and checks its figures of the last leg against each other.
func (r *rig) closesOnHeadroom() {
	t := r.t
	t.Helper()
	legs := len(r.payer.Info().Legs)
	var err error
	for i := 0; i < 20 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		err = r.payer.Close(r.ctx, "test")
		r.idle(1)
	}
	p, q, sn := r.payer.Info(), r.payee().Info(), &r.payer.snap
	last := sn.Legs[uint32(legs)]
	if !p.Closed || !q.Closed || len(p.Legs) != legs || p.CreditDueSat != 0 {
		t.Fatalf("closed %v and %v, legs %d of %d, credit due %d: %v", p.Closed, q.Closed, len(p.Legs), legs, p.CreditDueSat, err)
	}
	if paid := last.BaseAfter - sn.TakenSat - sn.LateSat; last.FloorSat != min(q.Floor, paid) {
		t.Fatalf("counts %d as paid for service; kept %d, taken %d, late %d, floor %d", last.FloorSat, last.BaseAfter, sn.TakenSat, sn.LateSat, q.Floor)
	}
	// More service than that is never counted as paid by it.
	l := *last
	l.paidFor(last.BaseAfter, sn)
	if rec, own := unpaid(last.BaseAfter, last.BaseAfter, l.FloorSat); rec+own != sn.TakenSat+sn.LateSat {
		t.Fatalf("%d sat unpaid of %d used, want %d", rec+own, last.BaseAfter, sn.TakenSat+sn.LateSat)
	}
}

// TestIdleCloseUseAfterContract: readings booked to a period that is not whole
// inside the contract, or that starts after it, are never reconciled. The
// close does not wait for them.
func TestIdleCloseUseAfterContract(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]string{"inside a period": "2026-09-28T00:04:30Z", "on a boundary": "2026-09-28T00:04:00Z"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, func(c *contract.Contract) {
				c.Settlement.PrepayCapSat, c.ExpiresAt = 10_000, end
			})
			w := &moodyWallet{Wallet: r.pcfg.Wallet}
			r.pcfg.Wallet = w
			r.pcfg.Policy.RefundBlocks = 20
			r.start()
			w.on = true
			for n := uint64(1); n <= 3; n++ {
				r.period(n, 2_000_000, 10_000)
			}
			r.lastUse(4, 1_500_000)
			r.toRefundSafety()
			r.sv.Step(r.ctx)
			r.restart()
			for name, st := range map[string]*Station{"payee": r.payee(), "payer": r.payer} {
				r.cum[name] += 800_000
				if _, err := st.Ingest(r.reading(name, 5, 800_000)); err != nil {
					t.Fatal(err)
				}
			}
			r.payer.mu.Lock()
			now, err := r.payer.owedLocked()
			r.payer.mu.Unlock()
			if err != nil || now != r.cum["payer"]/1000 {
				t.Fatalf("the payer's meter counts %d: %v", now, err)
			}
			r.closesWithoutLeg()
		})
	}
}
