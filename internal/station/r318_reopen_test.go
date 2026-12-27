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
