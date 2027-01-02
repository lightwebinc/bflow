package station

import (
	"reflect"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
)

// asBeforeV013 takes out of the payer's state file what releases before
// v0.13.0 did not write of a leg, and has the payer read the file. The lane
// is down after it (start).
func (r *rig) asBeforeV013() {
	r.t.Helper()
	r.editPayer(func(sn map[string]any) {
		delete(sn, "taken_sat")
		for _, l := range sn["legs"].(map[string]any) {
			for _, k := range []string{"taken", "all_back"} {
				delete(l.(map[string]any), k)
			}
		}
	})
	r.sv.Close()
	var err error
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		r.t.Fatal(err)
	}
}

// A file from before v0.13.0 does not say whether the payee took a commitment
// on a leg. Two legs that hold their deposits then hold the next one back,
// which costs nothing, and the payer says that no such commitment is on file,
// not that the payee took none. The next commitment taken ends it: no leg is
// opened for it.
func TestOldFileCommitmentsTaken(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := r.purse()
	r.start()
	q := r.payee()
	q.mu.Lock()
	q.sendDrop = func(typ string) bool { return typ == channel.TypeLegSettled }
	q.mu.Unlock()
	n := uint64(1)
	for ; len(r.payer.Info().Legs) < 2 || r.payer.Info().Legs[1].State != "funded"; n++ {
		if n > 16 {
			t.Fatal("no second leg")
		}
		r.period(n, 2_000_000, 10_000)
	}
	if in := r.payer.Info(); in.Legs[0].State != "funded" || in.Results[channel.ResultAccepted] == 0 || in.OpenHeld != "" {
		t.Fatalf("not two legs with their deposits out, a commitment taken: %+v", in)
	}
	coins := w.coins()
	r.asBeforeV013()
	if held := r.payer.Info().OpenHeld; !strings.Contains(held, "no commitment the payee took is on file for legs 1 and 2") {
		t.Fatalf("held %q", held)
	}
	r.start()
	r.period(n, 2_000_000, 10_000)
	if in := r.payer.Info(); in.OpenHeld != "" || in.ActiveLeg != 2 || w.coins() != coins || in.Floor != r.payee().Info().Floor {
		t.Fatalf("held %q, active leg %d, %d more coins; payer floor %d, payee floor %d", in.OpenHeld, in.ActiveLeg, w.coins()-coins, in.Floor, r.payee().Info().Floor)
	}
}

// Such a file does not say either that the payee returned all the credit of a
// leg. The journal holds the refund, so the payer reads it there: what the
// payee kept paid for the use since, and the close needs no further leg. The
// audit and the sweep read the same from the file with and without.
func TestOldFileAllCreditBack(t *testing.T) {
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
	r.lastUse(4, 1_500_000)
	r.toRefundSafety()
	r.sv.Step(r.ctx)
	r.restart()
	if l := r.payer.snap.Legs[1]; l.State != "settled" || !l.AllBack || l.BaseAfter <= l.FloorSat+1_000 {
		t.Fatalf("leg 1: %+v", l)
	}
	audit := r.audit(r.pcfg.StatePath)
	tokens, err := Tokens(r.pcfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	r.asBeforeV013()
	if now := r.audit(r.pcfg.StatePath); !now.OK() || !reflect.DeepEqual(now, audit) {
		t.Fatalf("audit %+v, before %+v", now, audit)
	}
	if now, err := Tokens(r.pcfg.StatePath); err != nil || !reflect.DeepEqual(now, tokens) {
		t.Fatalf("tokens %+v, before %+v: %v", now, tokens, err)
	}
	r.start()
	r.closesWithoutLeg()
}
