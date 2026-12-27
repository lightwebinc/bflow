package station

import (
	"testing"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
)

// TestStaleOpenReplaced (R318): the payee cannot counter-sign the first
// leg's open (its chain tip is unreadable) until it would refuse the open
// as too near its refund lock time. The payer replaces the open from the same wallet coin
// with a fresh refund lock time, the payee counter-signs the replacement
// once its tip is back, and the channel runs. The journal replays.
func TestStaleOpenReplaced(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	sw := &switchChain{Chain: r.client}
	r.qcfg.Chain = sw
	sw.down.Store(true)
	r.start()
	pi := r.payer.Info()
	if len(pi.Legs) != 1 || pi.Legs[0].State != "opened" {
		t.Fatalf("first leg: %+v", pi.Legs)
	}
	old := pi.Legs[0]
	h, err := r.client.CurrentHeight(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	minRefund := channel.DefaultMinRefundBlocks(uint32(r.c.Settlement.ConfirmationDepth), r.payer.cfg.Policy.SafetyBlocks)
	r.mineN(int(old.RefundLockTime-h) - int(minRefund)) // one block short of the payee refusing it
	r.step()
	if hasEvent(r.payer.Events(), "open_replaced", "") {
		t.Fatalf("replaced while the payee could still take it: %v", r.payer.Events())
	}
	r.mineN(1)
	r.step()
	pi = r.payer.Info()
	if !hasEvent(r.payer.Events(), "open_replaced", "") || pi.Legs[0].RefundLockTime <= old.RefundLockTime || pi.Legs[0].FundingTxid == old.FundingTxid {
		t.Fatalf("not replaced: %+v %v", pi.Legs, r.payer.Events())
	}
	r.step()
	if n := countEvents(r.payer, "open_replaced", ""); n != 1 {
		t.Fatalf("replaced %d times", n)
	}
	sw.down.Store(false)
	r.step()
	q := r.payee()
	if countEvents(q, "refund_countersigned", "") != 1 {
		t.Fatalf("payee after the tip came back: %v", q.Events())
	}
	r.period(1, 2_000_000, 10_000)
	if qi := q.Info(); qi.ActiveLeg != 1 || qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("channel after the replaced open: %+v", qi)
	}
	r.replayAgree()
}

// TestLostAckReplacedAtLeg2 (R318): the payee counter-signs leg 2's open
// and its answer is lost, again on every resend, until the open's refund
// lock time is within the payee's minimum refund window of the tip. The
// payer then replaces the open (same coin, another funding output); the
// payee takes the replacement (open_replaced) because it would refuse the
// old open itself; the ack gets through, leg 2 funds and the channel runs
// on it. Both journals replay.
func TestLostAckReplacedAtLeg2(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 400 // leg 1 stays far from its window
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.pcfg.Policy.RefundBlocks = 30 // leg 2's window is short
	r.restart()
	drop := true
	setDrop := func() {
		r.payee().mu.Lock()
		r.payee().sendDrop = func(typ string) bool { return drop && typ == channel.TypeOpenAck }
		r.payee().mu.Unlock()
	}
	setDrop()
	var old LegView
	next := uint64(2)
	for n := uint64(2); ; n++ {
		next = n + 1
		if n > 16 {
			t.Fatalf("leg 2 not opened and counter-signed: payer %+v payee %v", r.payer.Info().Legs, r.payee().Events())
		}
		r.period(n, 2_000_000, 10_000)
		pi := r.payer.Info()
		if len(pi.Legs) >= 2 && pi.Legs[1].State == "opened" && hasEvent(r.payee().Events(), "refund_countersigned", "leg 2") {
			old = pi.Legs[1]
			break
		}
	}
	h, err := r.client.CurrentHeight(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	minRefund := channel.DefaultMinRefundBlocks(uint32(r.c.Settlement.ConfirmationDepth), r.payer.cfg.Policy.SafetyBlocks)
	r.mineN(int(old.RefundLockTime-h) - int(minRefund))
	r.step()
	if hasEvent(r.payer.Events(), "open_replaced", "") {
		t.Fatal("replaced while the payee could still take the open")
	}
	drop = false
	r.mineN(1)
	r.step()
	r.step()
	q := r.payee()
	pi := r.payer.Info()
	if !hasEvent(r.payer.Events(), "open_replaced", "leg 2") || !hasEvent(q.Events(), "open_replaced", "leg 2") {
		t.Fatalf("not replaced: payer %v payee %v", r.payer.Events(), q.Events())
	}
	if pi.Legs[1].FundingTxid == old.FundingTxid || pi.Legs[1].RefundLockTime <= old.RefundLockTime || pi.Legs[1].State == "opened" {
		t.Fatalf("leg 2 after the replacement: %+v (was %+v)", pi.Legs[1], old)
	}
	for end := next + 8; next < end && r.payee().Info().ActiveLeg != 2; next++ {
		r.period(next, 2_000_000, 10_000)
	}
	if qi := r.payee().Info(); qi.ActiveLeg != 2 || qi.Legs[1].FundingTxid != pi.Legs[1].FundingTxid {
		t.Fatalf("payee after the replacement: %+v", qi.Legs)
	}
	r.replayAgree()
}

// TestReplacementNotDeferredForOwedReturn (R318 with R308): an owed return
// of leg 2 is in flight and never mined, so the payee holds leg 3's open
// back until it is near its refund lock time, then counter-signs it; that
// answer is lost. The payer replaces the open at the payee's bound, and the
// payee takes the replacement at once, not deferred again for the return:
// the open it replaces was counter-signed already on the old base.
func TestReplacementNotDeferredForOwedReturn(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	_, _, _, hold := r.stuckReturn()
	r.pcfg.Policy.RefundBlocks = 30
	r.restart()
	drop := true
	q := r.payee()
	q.mu.Lock()
	q.sendDrop = func(typ string) bool { return drop && typ == channel.TypeOpenAck }
	q.mu.Unlock()
	r.step()
	for i := 0; i < 40 && !hasEvent(q.Events(), "open_undeferred", "leg 3"); i++ {
		hold()
		r.mine()
		r.step()
	}
	if !hasEvent(q.Events(), "open_undeferred", "leg 3") || r.payer.Info().Legs[2].State != "opened" {
		t.Fatalf("leg 3 not counter-signed with its answer lost: payer %+v payee %v", r.payer.Info().Legs, q.Events())
	}
	for i := 0; i < 40 && !hasEvent(r.payer.Events(), "open_replaced", "leg 3"); i++ {
		hold()
		r.mine()
		r.step()
	}
	drop = false // the replacement's answer gets through
	hold()
	r.step()
	r.step()
	qi := q.Info()
	if !hasEvent(q.Events(), "open_replaced", "leg 3") || r.payer.Info().Legs[2].State == "opened" {
		t.Fatalf("replacement not taken: payer %+v %v, payee %v", r.payer.Info().Legs, r.payer.Events(), q.Events())
	}
	if o := qi.OwedReturns[0]; o.Announced || o.Lapsed {
		t.Fatalf("the return is no longer in flight, so the test proves nothing: %+v", o)
	}
}
