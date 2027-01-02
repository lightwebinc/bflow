package station

import (
	"context"
	"errors"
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
