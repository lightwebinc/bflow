package realchain

import (
	"context"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/station"
)

// rolling makes the rig's payee ask for a settlement every two periods; the
// payer answers with a newly funded leg.
func rolling(c *contract.Contract, payer *station.Policy) {
	c.Settlement.MaxUnsettledPeriods = 2
	c.Settlement.IntervalJitterPct = 0
}

func refused(st *station.Station) int {
	n := 0
	for _, e := range st.Events() {
		if e.Kind == "commitment_refused" {
			n++
		}
	}
	return n
}

// runRoll opens a prepaid channel, funds leg 1 from the wallet, pays until
// the payee asks to settle, and waits for leg 2 (new coin) to be funded: the
// payee then settles leg 1. The payer pays on leg 2 at once, before that
// settlement is mined (with strict, the test fails if it was mined by
// then), and no commitment is refused. It then waits for the settlement to
// be verified, closes, and returns once the close is verified too.
func (r *rig) runRoll(wait time.Duration, block func(), strict bool) {
	r.t.Helper()
	r.until("leg 1 funded on both sides", wait, func() bool {
		return legState(r.payer.Info(), 1) == "funded" && len(r.sv.Stations()) == 1 && legState(r.payee().Info(), 1) == "funded"
	}, block)
	var n uint64
	for i := 0; len(r.payer.Info().Legs) < 2; i++ {
		if i == 6 {
			r.t.Fatalf("no second leg after period %d: payer %+v payee %+v", n, r.payer.Info(), r.payee().Info())
		}
		n++
		r.period(n, 400_000) // 400 sat a period at the example rate
	}
	r.until("leg 2 funded and leg 1 settled by the payee", wait, func() bool {
		return legState(r.payer.Info(), 2) == "funded" && len(r.payee().Info().Settlements) == 1
	}, block)
	// The payer is on leg 2 already, on the payee's word.
	pi, qi := r.payer.Info(), r.payee().Info()
	early := len(pi.Settlements) == 0
	if pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || (strict && !early) {
		r.t.Fatalf("after the payee settled leg 1: payer leg %d (%d settlements verified), payee leg %d", pi.ActiveLeg, len(pi.Settlements), qi.ActiveLeg)
	}
	r.t.Logf("leg 1 settled by the payee (%s); the payer is on leg 2, settlement verified by it yet: %v", qi.Settlements[0].Txid, !early)
	for i := 0; i < 2; i++ {
		n++
		r.period(n, 400_000)
		pi, qi = r.payer.Info(), r.payee().Info()
		if pi.ActiveLeg != 2 || pi.BestCum != qi.BestCum || qi.Gate == nil || qi.Gate.Action != enforce.ActionFunded || refused(r.payer) != 0 {
			r.t.Fatalf("period %d on leg 2: payer leg %d best %d, payee best %d gate %+v, %d commitments refused", n, pi.ActiveLeg, pi.BestCum, qi.BestCum, qi.Gate, refused(r.payer))
		}
	}
	if strict && len(r.payer.Info().Settlements) != 0 {
		r.t.Fatal("the settlement was verified without a block")
	}
	r.until("the payer to verify the settlement of leg 1", wait, func() bool {
		pi := r.payer.Info()
		return len(pi.Settlements) == 1 && pi.Settlements[0].Verified && legState(pi, 1) == "settled" && !pi.Pending
	}, block)
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		r.t.Fatal(err)
	}
	r.until("the close settlement verified by the payer", wait, func() bool {
		in := r.payer.Info()
		return in.Closed && len(in.Settlements) == 2 && legState(in, 2) == "settled" && !in.Pending
	}, block)
	if got := refused(r.payer); got != 0 {
		r.t.Fatalf("%d commitments refused", got)
	}
}

// TestRollOverRealChain: a leg roll through the real-chain seam. A
// settlement is mined only at the next block, and the payer pays on the new
// leg meanwhile.
func TestRollOverRealChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	n := newNetwork(t, 35)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	payerChain, payeeChain := chainOver(n, &lagging{t: n.c.Tracker()}), chainOver(n, &lagging{t: n.c.Tracker()})
	fw := &fakeWallet{c: n.c}
	w := &Wallet{D: payerD, W: fw, Budget: 2 * testNeed, Keep: payerChain.Remember}
	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w, rolling)
	block := func() {
		if _, err := n.c.Mine(); err != nil {
			t.Fatal(err)
		}
	}
	r.runRoll(time.Minute, block, true)
	if fw.callCount() != 2 || w.Asked() != 2*testNeed {
		t.Fatalf("wallet asked %d times for %d sat", fw.callCount(), w.Asked())
	}
	reader := chainOver(n, &lagging{t: n.c.Tracker()})
	reader.ReadOnly, reader.Settler, reader.Status = true, nil, nil
	r.auditChannel(reader, r.payeeState(), "commitment", "close")
	r.auditChannel(reader, r.pcfg.StatePath, "commitment", "close")
}
