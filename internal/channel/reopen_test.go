package channel

import (
	"errors"
	"testing"
)

// TestReopenLostAck (R318): the payee counter-signed an open whose answer
// the payer never had, and the open went stale. The payer replaces it from
// the same inputs (another funding output, a fresh refund lock time); the
// payee takes the replacement only once it would refuse the old open
// itself; the old answer no longer verifies; the replacement funds and the
// leg runs. An acknowledged leg is never replaced.
func TestReopenLostAck(t *testing.T) {
	l := newLab(t, 1)
	p := l.openParams(20)
	o, err := l.payer.OpenLeg(p)
	if err != nil {
		t.Fatal(err)
	}
	oldAck, err := l.payee.AckOpen(o, l.chain.Height()) // lost on the way
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.payer.ReopenLeg(p); !errors.Is(err, ErrOpen) {
		t.Fatalf("a reopen without a funding lock time: %v", err)
	}
	if err := l.chain.MineEmpty(10); err != nil {
		t.Fatal(err)
	}
	h := l.chain.Height()
	re := p
	re.RefundLockTime, re.FundingLockTime = h+20, h
	o2, err := l.payer.ReopenLeg(re)
	if err != nil {
		t.Fatal(err)
	}
	if o2.Leg != o.Leg || o2.FundingOutpoint == o.FundingOutpoint || o2.RefundLockTime <= o.RefundLockTime {
		t.Fatalf("replacement %+v of %+v", o2, o)
	}
	if _, err := l.payee.AckOpen(o2, h); !errors.Is(err, ErrOpen) {
		t.Fatalf("a replacement while the old open is still good: %v", err)
	}
	if err := l.payer.HandleOpenAck(oldAck); !errors.Is(err, ErrRefund) {
		t.Fatalf("the old answer after the replacement: %v", err)
	}
	if err := l.chain.MineEmpty(int(o.RefundLockTime - l.chain.Height() - 5)); err != nil {
		t.Fatal(err)
	}
	ack2, err := l.payee.AckOpen(o2, l.chain.Height())
	if err != nil {
		t.Fatalf("a replacement once the old open is stale: %v", err)
	}
	if _, err := l.payee.AckOpen(o, l.chain.Height()); err == nil {
		t.Fatal("the old open counter-signed again")
	}
	if err := l.payer.HandleOpenAck(ack2); err != nil {
		t.Fatal(err)
	}
	if _, err := l.payer.ReopenLeg(re); !errors.Is(err, ErrState) {
		t.Fatalf("an acknowledged leg reopened: %v", err)
	}
	ftx, err := l.payer.FundingTx(o2.Leg)
	if err != nil {
		t.Fatal(err)
	}
	if len(ftx.Inputs) != 1 || *ftx.Inputs[0].SourceTXID != *p.Inputs[0].Tx.TxID() {
		t.Fatal("the replacement does not spend the old open's inputs")
	}
	l.fund(o2.Leg)
	if l.payee.ActiveLeg() != o2.Leg {
		t.Fatalf("active leg %d", l.payee.ActiveLeg())
	}
}
