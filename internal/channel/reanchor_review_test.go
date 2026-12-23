package channel

import (
	"errors"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/keys"
)

// openAt builds a CHANNEL_OPEN the payer's real keys sign for leg idx at an
// outpoint and with numbers of the test's choosing, past the Payer's own
// bounds.
func (l *lab) openAt(idx uint32, from *Open, deposit uint64, refundSat uint64, lock uint32, reanchorOf uint32) *Open {
	l.t.Helper()
	tm, _ := TermsOf(l.c)
	lk, err := keys.PayerLegKeys(l.payerD, tm.Payee, tm.Channel, idx)
	if err != nil {
		l.t.Fatal(err)
	}
	leg := Leg{Index: idx, Keys: lk, Outpoint: from.FundingOutpoint, DepositSat: deposit, SettleFeeSat: exSettleFee, RefundLockTime: lock}
	refund, err := BuildRefundTx(&leg, refundSat)
	if err != nil {
		l.t.Fatal(err)
	}
	sig, err := signFund(l.payerD, tm.Payee, tm.Channel, idx, refund)
	if err != nil {
		l.t.Fatal(err)
	}
	return &Open{ContractHash: tm.ContractHash, Leg: idx, FundingOutpoint: from.FundingOutpoint, DepositSat: deposit,
		RefundLockTime: lock, RefundTx: refund.Bytes(), PayerRefundSig: sig, SettleFeeSat: exSettleFee, ReanchorOf: reanchorOf}
}

// TestReanchorNoSecondRefund: a payer that lets a re-anchor lapse holds the
// payee's signature on a refund of the settlement's output 2. The payee
// never counter-signs a second refund of that output: with two, at two lock
// times, the payer could mine the settlement it kept, have the payee serve
// the leg under the later lock time and take the deposit back at the
// earlier one.
func TestReanchorNoSecondRefund(t *testing.T) {
	l := newLab(t, 1)
	l.open(400)
	l.commit(5_000, summary(1, 3_000))
	h0 := l.chain.Height()
	prop, err := l.payer.ProposeReanchor()
	if err != nil {
		t.Fatal(err)
	}
	signed, err := l.payee.SignReanchor(prop, h0)
	if err != nil {
		t.Fatal(err)
	}
	oA, err := l.payer.HandleReanchorSigned(signed, l.reParams(6))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.payee.AckOpen(oA, h0); err != nil {
		t.Fatal(err)
	}
	if _, err := l.payee.AbandonReanchor(1); err != nil {
		t.Fatal(err)
	}
	// The same output again, as an ordinary leg with a far lock time.
	oB := l.openAt(2, oA, oA.DepositSat, oA.DepositSat-exRefundFee, h0+300, 0)
	if _, err := l.payee.AckOpen(oB, l.chain.Height()); !errors.Is(err, ErrOpen) || !strings.Contains(err.Error(), "already counter-signed") {
		t.Fatalf("second refund of one output: %v", err)
	}
	// A leg on new coin takes the number: the channel carries on.
	if err := l.payer.AbandonReanchor(1); err != nil {
		t.Fatal(err)
	}
	if got := l.open(400); got != 2 {
		t.Fatalf("fallback leg %d", got)
	}
}

// TestReanchorSignMargin: the payee signs a re-anchor only while the leg
// has as many blocks left as a new leg is asked for, not up to the edge of
// the refund window.
func TestReanchorSignMargin(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(5_000, emptySummary())
	lock := l.payerLegCopy(1).RefundLockTime
	prop, err := l.payer.ProposeReanchor()
	if err != nil {
		t.Fatal(err)
	}
	// Default MinRefundBlocks is 6: at lock-5 a commitment is still taken
	// (the safety margin is 1), a re-anchor is not.
	for l.chain.Height() < lock-5 {
		_ = l.chain.MineEmpty(1)
	}
	if _, err := l.payee.SignReanchor(prop, l.chain.Height()); !errors.Is(err, ErrLegRefundWindow) {
		t.Fatalf("re-anchor signed %d blocks before the refund: %v", lock-l.chain.Height(), err)
	}
	if l.payee.Reanchoring() != 0 {
		t.Fatal("a refused proposal froze the leg")
	}
}

// TestReanchorSignAtMargin: one block earlier it signs.
func TestReanchorSignAtMargin(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(5_000, emptySummary())
	lock := l.payerLegCopy(1).RefundLockTime
	prop, _ := l.payer.ProposeReanchor()
	for l.chain.Height() < lock-6 {
		_ = l.chain.MineEmpty(1)
	}
	if _, err := l.payee.SignReanchor(prop, l.chain.Height()); err != nil {
		t.Fatalf("at the margin: %v", err)
	}
}

// TestReanchorOnChain: the payer can complete and broadcast the settlement
// without sending REANCHOR_COMPLETE. The payee reads the payer's signature
// from the chain and stands where the message would have put it. A spender
// that is not the settlement it signed is not taken.
func TestReanchorOnChain(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	cm := l.commit(5_000, emptySummary())
	best := l.payee.Best()
	leg := l.reanchorTo(40)
	tx, _ := l.payer.ReanchorTx(leg)
	commitment, err := Complete(best, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := l.payee.ReanchorOnChain(leg, commitment); ok {
		t.Fatal("a commitment was taken for the re-anchor")
	}
	if _, ok := l.payee.ReanchorOnChain(leg+1, tx); ok {
		t.Fatal("taken for another leg")
	}
	l.mine(tx)
	m, ok := l.payee.ReanchorOnChain(leg, tx)
	if !ok {
		t.Fatal("the mined re-anchor was not recognised")
	}
	got, acc, err := l.payee.CompleteReanchor(m)
	if err != nil {
		t.Fatal(err)
	}
	if *got.TxID() != *tx.TxID() || acc.Commitment.Seq != cm.Seq || l.payee.ActiveLeg() != 2 {
		t.Fatalf("completed %s seq %d active %d", got.TxID(), acc.Commitment.Seq, l.payee.ActiveLeg())
	}
	if _, ok := l.payee.ReanchorOnChain(leg, tx); ok {
		t.Fatal("recognised again after it was completed")
	}
}

// TestReanchorCompleteChecks: what CompleteReanchor refuses.
func TestReanchorCompleteChecks(t *testing.T) {
	t.Run("a signature that does not verify", func(t *testing.T) {
		l := newLab(t, 1)
		l.open(40)
		l.commit(5_000, emptySummary())
		leg := l.reanchorTo(40)
		rel, err := l.payer.ReleaseReanchor(leg)
		if err != nil {
			t.Fatal(err)
		}
		// The payer's real key over another transaction: a valid signature,
		// not over this settlement.
		tm, _ := TermsOf(l.c)
		tx, _ := l.payer.ReanchorTx(leg)
		other := tx.ShallowClone()
		other.Outputs[0].Satoshis--
		bad, err := signFund(l.payerD, tm.Payee, tm.Channel, leg, other)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = l.payee.CompleteReanchor(&ReanchorComplete{Leg: leg, PayerSig: bad})
		if !errors.Is(err, ErrReanchor) || !strings.Contains(err.Error(), "payer signature") {
			t.Fatalf("a signature over another transaction: %v", err)
		}
		if l.payee.ActiveLeg() != leg || l.payee.Reanchoring() != leg {
			t.Fatal("a refused release moved the payee")
		}
		if _, _, err := l.payee.CompleteReanchor(rel); err != nil {
			t.Fatalf("the real release after a bad one: %v", err)
		}
	})
	t.Run("the next leg already counts as funded", func(t *testing.T) {
		l := newLab(t, 1)
		l.open(40)
		l.commit(5_000, emptySummary())
		leg := l.reanchorTo(40)
		rel, _ := l.payer.ReleaseReanchor(leg)
		l.payee.mu.Lock()
		l.payee.legs[leg+1].funded = true
		l.payee.mu.Unlock()
		if _, _, err := l.payee.CompleteReanchor(rel); !errors.Is(err, ErrState) {
			t.Fatalf("got %v", err)
		}
	})
}

// TestReanchorOpenChecks: the leg a re-anchor carries is exactly its output
// 2, and it is never funded by evidence.
func TestReanchorOpenChecks(t *testing.T) {
	setup := func(t *testing.T) (*lab, *Open) {
		l := newLab(t, 1)
		l.open(40)
		l.commit(5_000, emptySummary())
		prop, _ := l.payer.ProposeReanchor()
		signed, err := l.payee.SignReanchor(prop, l.chain.Height())
		if err != nil {
			t.Fatal(err)
		}
		o, err := l.payer.HandleReanchorSigned(signed, l.reParams(40))
		if err != nil {
			t.Fatal(err)
		}
		return l, o
	}
	t.Run("a deposit that is not output 2", func(t *testing.T) {
		l, o := setup(t)
		// 100 sat more than the output carries, with a refund the fee bound
		// still allows: only the comparison with output 2 refuses it.
		for _, d := range []uint64{o.DepositSat + 100, o.DepositSat - 1} {
			bad := l.openAt(2, o, d, o.DepositSat-exRefundFee-1, o.RefundLockTime, 1)
			if _, err := l.payee.AckOpen(bad, l.chain.Height()); !errors.Is(err, ErrOpen) || !strings.Contains(err.Error(), "a re-anchor's leg is output") {
				t.Fatalf("deposit %d for an output of %d: %v", d, o.DepositSat, err)
			}
		}
		if _, err := l.payee.AckOpen(o, l.chain.Height()); err != nil {
			t.Fatalf("the real open: %v", err)
		}
	})
	t.Run("funding evidence for a re-anchor's leg", func(t *testing.T) {
		l, o := setup(t)
		if _, err := l.payee.AckOpen(o, l.chain.Height()); err != nil {
			t.Fatal(err)
		}
		tx, _ := l.payer.ReanchorTx(1)
		l.mine(tx)
		beef, err := l.chain.AtomicBEEF(*tx.TxID())
		if err != nil {
			t.Fatal(err)
		}
		if err := l.payee.Funded(l.ctx, &Funded{Leg: 2, AtomicBEEF: beef}, l.chain.Tracker()); !errors.Is(err, ErrState) {
			t.Fatalf("got %v", err)
		}
		if l.payee.ActiveLeg() != 1 {
			t.Fatalf("active leg %d", l.payee.ActiveLeg())
		}
	})
}

// TestReanchorProposeChecks: the payee signs no re-anchor of a leg whose
// successor is already opened, and the payer proposes none beside one the
// chain has not settled.
func TestReanchorProposeChecks(t *testing.T) {
	t.Run("payee: the next leg is opened", func(t *testing.T) {
		l := newLab(t, 1)
		l.open(40)
		cm := l.commit(5_000, emptySummary())
		o, err := l.payer.OpenLeg(l.openParams(40))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.payee.AckOpen(o, l.chain.Height()); err != nil {
			t.Fatal(err)
		}
		_, err = l.payee.SignReanchor(&ReanchorPropose{Leg: 1, Seq: cm.Seq}, l.chain.Height())
		if !errors.Is(err, ErrState) || !strings.Contains(err.Error(), "already opened") {
			t.Fatalf("got %v", err)
		}
		if l.payee.Reanchoring() != 0 {
			t.Fatal("the leg was frozen")
		}
	})
	t.Run("payer: one re-anchor at a time", func(t *testing.T) {
		l := newLab(t, 1)
		l.open(40)
		l.commit(5_000, emptySummary())
		if _, err := l.payer.ProposeReanchor(); err != nil {
			t.Fatal(err)
		}
		if _, err := l.payer.ProposeReanchor(); !errors.Is(err, ErrState) {
			t.Fatalf("proposed twice: %v", err)
		}
	})
	t.Run("payer: none beside a released one", func(t *testing.T) {
		l := newLab(t, 1)
		l.open(40)
		cm := l.commit(5_000, emptySummary())
		re := l.reanchor(40)
		l.commit(9_000, summary(1, 7_000))
		if _, err := l.payer.ProposeReanchor(); !errors.Is(err, ErrState) || !strings.Contains(err.Error(), "under way") {
			t.Fatalf("beside an unsettled re-anchor: %v", err)
		}
		l.mine(re)
		if err := l.settled(1, cm.Seq, *re.TxID()); err != nil {
			t.Fatal(err)
		}
		if _, err := l.payer.ProposeReanchor(); err != nil {
			t.Fatalf("after it settled: %v", err)
		}
	})
}

// TestReanchorSettledChecks: what the payer refuses as the settlement of a
// leg whose re-anchor it released.
func TestReanchorSettledChecks(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(2_000, emptySummary())
	cm := l.commit(5_000, emptySummary())
	re := l.reanchor(40)
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1}, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) || !strings.Contains(err.Error(), "not settled with nothing") {
		t.Fatalf("settled with nothing: %v", err)
	}
	l.mine(re)
	if err := l.settled(1, cm.Seq-1, *re.TxID()); !errors.Is(err, ErrSettlement) || !strings.Contains(err.Error(), "settles seq") {
		t.Fatalf("the re-anchor named with another seq: %v", err)
	}
	if err := l.settled(1, cm.Seq, *re.TxID()); err != nil {
		t.Fatal(err)
	}
}
