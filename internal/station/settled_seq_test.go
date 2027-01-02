package station

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/settle"
)

// purse is a wallet of at most 40 coins, so that a payer that opens leg
// after leg, each mined at once, comes to an end.
type purse struct {
	Wallet
	paid atomic.Int32
}

func (p *purse) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if p.coins() >= 40 {
		return nil, nil, errors.New("the purse is empty")
	}
	p.paid.Add(1)
	return p.Wallet.Inputs(ctx, sats)
}

func (p *purse) coins() int { return int(p.paid.Load()) }

func (r *rig) purse() *purse {
	w := &purse{Wallet: r.pcfg.Wallet}
	r.pcfg.Wallet = w
	return w
}

// slowRig is a channel whose headroom covers more periods than the payer
// keeps seqs for (maxSigned): busy at first, then light use on leg 3. What
// the payee settles leg 3 by, the smallest commitment at or above its
// settled floor, was signed hundreds of commitments before the best.
func slowRig(t *testing.T) (r *rig, w *purse, n uint64) {
	t.Helper()
	r = newRig(t, func(c *contract.Contract) {
		c.Settlement.ReconciliationToleranceBp, c.Settlement.PrepayCapSat, c.Settlement.MaxUnsettledPeriods = 5_000, 30_000, 10_000
	})
	r.pcfg.Policy.DepositSat, r.pcfg.Policy.RefundBlocks = 100_000, 500
	w = r.purse()
	r.start()
	for n = 1; r.payer.Info().ActiveLeg != 3; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	for range 350 {
		r.period(n, 100_000, 10_000)
		n++
	}
	if in := r.payer.Info(); in.ActiveLeg != 3 || len(in.Legs) != 3 {
		t.Fatalf("not on leg 3: %+v", in.Legs)
	}
	return r, w, n
}

// refundSafety mines up to the payee's refund-safety settlement of leg.
func (r *rig) refundSafety(leg uint32) {
	r.t.Helper()
	lock := r.payer.Info().Legs[leg-1].RefundLockTime
	h, err := r.client.CurrentHeight(r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	r.mineN(int(lock-h) - 2)
	r.step()
}

// blocks runs k periods of light use from period n, a block after each.
func (r *rig) blocks(n uint64, k int) uint64 {
	r.t.Helper()
	for range k {
		r.period(n, 100_000, 10_000)
		r.mine()
		n++
	}
	return n
}

// An honest payee settles by a commitment older than the seqs the payer
// keeps. The payer starts the next leg from what the channel has paid, and
// the channel goes on with one new coin.
func TestSettledByOldSeq(t *testing.T) {
	sizeTest(t)
	t.Parallel()
	r, w, n := slowRig(t)
	q := r.payee()
	q.mu.Lock()
	q.cfg.Policy.MineOnBroadcast = false // the next block takes a while
	q.mu.Unlock()
	r.refundSafety(3)
	for range 10 {
		r.period(n, 100_000, 10_000)
		n++
	}
	qi := r.payee().Info()
	st := qi.Settlements[len(qi.Settlements)-1]
	if best := r.payer.Info().BestSeq; st.Leg != 3 || st.Reason != "refund_safety" || st.Seq+maxSigned >= best {
		t.Fatalf("leg 3 is not settled by an old seq: %+v, best %d", st, best)
	}
	r.mine()
	r.step()
	coins := w.coins()
	r.blocks(n, 20)
	pi, qi := r.payer.Info(), q.Info()
	st = qi.Settlements[2]
	t.Logf("settled by seq %d of %d at %d; payer legs %d, coins since %d", st.Seq, qi.BestSeq, st.Cumulative, len(pi.Legs), w.coins()-coins)
	if got, want := pi.Legs[2].BaseAfter, qi.Legs[2].BaseAfter; got != want || want == 0 {
		t.Errorf("leg 3 ended at %d, the payee has %d", got, want)
	}
	if pi.Legs[3].Base != qi.Legs[3].Base {
		t.Errorf("leg 4 base %d, the payee has %d", pi.Legs[3].Base, qi.Legs[3].Base)
	}
	if w.coins() != coins {
		t.Errorf("%d more coins in 20 blocks, legs %d", w.coins()-coins, len(pi.Legs))
	}
	if pi.ActiveLeg != 4 || qi.Floor != pi.Floor || qi.BestCum < qi.Floor {
		t.Errorf("the channel does not go on: payer %+v payee %+v", pi, qi)
	}
	i := slices.IndexFunc(pi.Settlements, func(s Settlement) bool { return s.Leg == 3 })
	if i < 0 {
		t.Fatalf("no settlement of leg 3: %+v", pi.Settlements)
	}
	if got := pi.Settlements[i]; got.Cumulative != st.Cumulative || got.Out0Sat != st.Out0Sat || got.Period == 0 || got.Period != st.Period {
		t.Errorf("recorded %+v, the payee has %+v", got, st)
	}
	p2, _ := r.replayed()
	sameMoney(t, "payer", pi, p2)
}

// baseLost is a channel on a fresh leg whose payer holds the base of it as
// lost, as releases up to v0.12.0 recorded it after a settlement by a seq
// they no longer held. The leg cannot hold the best commitment from there.
func baseLost(t *testing.T) (r *rig, w *purse, n uint64, base uint64) {
	t.Helper()
	r = newRig(t, nil)
	r.pcfg.Policy.DepositSat, r.pcfg.Policy.RefundBlocks = 40_000, 60
	w = r.purse()
	r.start()
	for n = 1; r.payer.Info().ActiveLeg < 7; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	r.payer.SetWithhold(r.ctx, true)
	r.refundSafety(r.payer.Info().ActiveLeg)
	s := r.payer
	s.mu.Lock()
	leg := s.payer.ActiveLeg()
	prev, li := s.snap.Legs[leg-1], s.snap.Legs[leg]
	if prev == nil || prev.State != "settled" || s.payer.SignedOn(leg) {
		t.Fatalf("leg %d is not fresh", leg)
	}
	base = li.Base
	prev.BaseAfter, li.Base = 0, 0
	for i := range s.snap.Settlements {
		if st := &s.snap.Settlements[i]; st.Leg == prev.Index {
			st.Cumulative, st.Out0Sat, st.Period = 0, 0, 0
		}
	}
	s.mu.Unlock()
	r.payer.SetWithhold(r.ctx, false)
	return r, w, n, base
}

// heldSaid is how often the payer said that it opens no further leg.
func (r *rig) heldSaid() (n int) {
	for _, e := range r.payer.Events() {
		if e.Kind == "open_held" {
			n++
		}
	}
	return n
}

// A payer that cannot sign on its leg opens no leg after it, says so once,
// and a restart puts the lost base right: the channel goes on.
func TestLostBaseHeldAndRepaired(t *testing.T) {
	t.Parallel()
	r, w, n, base := baseLost(t)
	coins := w.coins()
	n = r.blocks(n, 15)
	pi := r.payer.Info()
	t.Logf("15 blocks: %d coins, %d legs, held %q", w.coins()-coins, len(pi.Legs), pi.OpenHeld)
	if w.coins() != coins || pi.OpenHeld == "" || r.heldSaid() != 1 {
		t.Fatalf("%d coins for legs nothing can be signed on; held %q, said %d times", w.coins()-coins, pi.OpenHeld, r.heldSaid())
	}
	r.restart()
	pi, qi := r.payer.Info(), r.payee().Info()
	leg := pi.ActiveLeg
	if pi.Legs[leg-1].Base != base || pi.Legs[leg-2].BaseAfter != base || pi.OpenHeld != "" || !hasEvent(r.payer.Events(), "base_repaired", "") {
		t.Fatalf("not repaired to %d: %+v, held %q", base, pi.Legs, pi.OpenHeld)
	}
	for i, st := range pi.Settlements {
		if q := qi.Settlements[i]; st.Leg != q.Leg || st.Cumulative != q.Cumulative || st.Out0Sat != q.Out0Sat || st.Period != q.Period {
			t.Errorf("settlement %+v, the payee has %+v", st, q)
		}
	}
	coins = w.coins()
	r.blocks(n, 10)
	pi, qi = r.payer.Info(), r.payee().Info()
	if !r.funded() || qi.BestCum < qi.Floor || qi.BestCum <= base || w.coins()-coins > 1 {
		t.Fatalf("the channel does not go on: %d coins, payer %+v, payee %+v", w.coins()-coins, pi, qi)
	}
	r.replayAgree()
}

// With a deposit that holds the best commitment the next leg is opened.
func TestHeldOpensWithLargerDeposit(t *testing.T) {
	t.Parallel()
	r, w, n, _ := baseLost(t)
	n = r.blocks(n, 5)
	coins := w.coins()
	r.payer.mu.Lock()
	r.payer.cfg.Policy.DepositSat = 400_000
	r.payer.mu.Unlock()
	r.blocks(n, 5)
	if pi := r.payer.Info(); w.coins() == coins || w.coins() > coins+2 || pi.OpenHeld != "" || !r.funded() {
		t.Fatalf("%d coins, held %q, legs %+v", w.coins()-coins, pi.OpenHeld, pi.Legs)
	}
}

// A payee on another base refuses every commitment (bad_signature). The
// payer stops at two legs, and tries one more only as a deposit comes back.
func TestRefusedLegsHeld(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.DepositSat, r.pcfg.Policy.RefundBlocks = 40_000, 60
	w := r.purse()
	r.start()
	n := r.rolled(true)
	q := r.payee()
	net, _ := q.payee.Net(1)
	if err := q.payee.Rebase(1, net-1_000); err != nil {
		t.Fatal(err)
	}
	r.payer.SetWithhold(r.ctx, false)
	coins := w.coins()
	for range 30 {
		r.period(n, 2_000_000, 10_000)
		r.mine()
		n++
	}
	pi := r.payer.Info()
	t.Logf("30 blocks: %d coins, %d legs, held %q, results %v", w.coins()-coins, len(pi.Legs), pi.OpenHeld, pi.Results)
	if pi.Results["bad_signature"] == 0 || w.coins()-coins > 2 || pi.OpenHeld == "" {
		t.Fatalf("%d coins in 30 blocks, held %q, results %v, legs %+v", w.coins()-coins, pi.OpenHeld, pi.Results, pi.Legs)
	}
	if said := r.heldSaid(); said != 1 {
		t.Fatalf("said %d times", said)
	}
	for range 60 {
		r.period(n, 2_000_000, 10_000)
		r.mine()
		n++
	}
	t.Logf("90 blocks: %d coins, held %q", w.coins()-coins, r.payer.Info().OpenHeld)
	if got := len(r.payer.DepositsOut()); got > 3 || w.coins()-coins > 6 {
		t.Fatalf("%d deposits out, %d coins in 90 blocks", got, w.coins()-coins)
	}
}

// Quick honest rolls are not held: a leg rolls every few periods, with a
// block between them, and no leg is ever refused.
func TestQuickRollsNotHeld(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.DepositSat = 40_000
	w := r.purse()
	r.start()
	for n := uint64(1); n <= 40; n++ {
		r.period(n, 2_000_000, 10_000)
		if !r.funded() {
			t.Fatalf("period %d: not served: %+v", n, r.payer.Info())
		}
	}
	if pi := r.payer.Info(); len(pi.Legs) < 6 || w.coins() != len(pi.Legs) || r.heldSaid() != 0 {
		t.Fatalf("%d legs, held %d times", len(pi.Legs), r.heldSaid())
	}
}
