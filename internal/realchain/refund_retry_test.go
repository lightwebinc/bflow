package realchain

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/station"
)

// TestRefundAfterTrouble: a broadcaster that refuses the payer's refund for a
// few steps at its lock time does not cost the payer its deposit: the refund
// is sent again, by the running payer and by one started on its state file.
func TestRefundAfterTrouble(t *testing.T) {
	t.Parallel()
	for name, e := range map[string]error{
		"refused":   errors.New("realchain: submit x: Post \"http://192.0.2.10:8080/v1/tx\": dial tcp 192.0.2.10:8080: connect: connection refused"),
		"503":       errors.New("publish: arcade answered 503: unavailable"),
		"non-final": errors.New("publish: arcade answered 465: non-final transaction"),
	} {
		for _, restart := range []bool{false, true} {
			t.Run(name+map[bool]string{true: " restart"}[restart], func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
				defer cancel()
				n := newNetwork(t, 300)
				payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
				hs := &lagging{t: n.c.Tracker()}
				a, b := chainOver(n, hs), chainOver(n, hs)
				w := &Wallet{D: payerD, W: &fakeWallet{c: n.c}, Budget: testNeed, Keep: a.Remember, Life: ctx}
				r := newRig(t, ctx, payerD, payeeD, a, b, w)
				mine := func() {
					if _, err := n.c.Mine(); err != nil {
						t.Fatal(err)
					}
				}
				r.until("funded", time.Minute, func() bool { return legState(r.payer.Info(), 1) == "funded" }, mine)
				r.sv.Close()
				n.set(func() { n.submitErr = e })
				if err := n.c.MineEmpty(200); err != nil {
					t.Fatal(err)
				}
				for k := 0; k < 3; k++ {
					r.payer.Step(ctx)
					mine()
				}
				if got := legState(r.payer.Info(), 1); got == "refunded" {
					t.Fatal("refunded with the broadcaster down")
				}
				n.set(func() { n.submitErr = nil })
				st := r.payer
				if restart {
					var err error
					c := r.pcfg
					c.Contract = nil
					if st, err = station.Restore(ctx, c); err != nil {
						t.Fatal(err)
					}
				}
				for k := 0; k < 10; k++ {
					st.Step(ctx)
					mine()
				}
				if got := legState(st.Info(), 1); got != "refunded" {
					t.Fatalf("leg 1 is %s: the deposit was not taken back", got)
				}
			})
		}
	}
}
