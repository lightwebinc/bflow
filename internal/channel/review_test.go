package channel

import (
	"errors"
	"testing"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Regression tests for the adversarial review of the channel and settle
// packages. Every number is a labeled lab example.

// settledMsg mines tx to the contract's depth and returns LEG_SETTLED with
// its Atomic BEEF.
func (l *lab) settledMsg(leg, seq uint32, tx *transaction.Transaction) (*LegSettled, []byte) {
	l.t.Helper()
	l.mine(tx)
	if d := l.c.Settlement.ConfirmationDepth; d > 1 {
		_ = l.chain.MineEmpty(int(d - 1))
	}
	beef, err := l.chain.AtomicBEEF(*tx.TxID())
	if err != nil {
		l.t.Fatal(err)
	}
	return &LegSettled{Leg: leg, Seq: seq, Txid: *tx.TxID()}, beef
}

// A leg settled with no successor stops accepting commitments: Best stops
// moving, nothing on the spent funding output counts as funding, and a
// later leg starts on both sides from the cumulative actually settled.
func TestSettleWithoutSuccessor(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		l := newLab(t, 1)
		l.open(20)
		l.commit(5_000, emptySummary())
		l.commit(8_000, summary(1, 3_000))
		if explicit {
			best, err := settleAtBest(l.payee, 1)
			if err != nil || best == nil || best.Commitment.Seq != 2 {
				t.Fatalf("settle leg: %v %+v", err, best)
			}
			if _, err := settleAtBest(l.payee, 1); !errors.Is(err, ErrState) {
				t.Fatalf("settled twice: %v", err)
			}
		}
		tx, err := l.payee.CompleteBest()
		if err != nil {
			t.Fatal(err)
		}
		if l.payee.ActiveLeg() != 0 {
			t.Fatal("a leg stays active after its only leg was settled")
		}
		msg, beef := l.settledMsg(1, 2, tx)

		// A commitment on the spent leg: leg_frozen, not counted.
		late, err := l.payer.Commit(9_500, summary(2, 9_000))
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		if attr, err := l.payee.Accept(late, summary(2, 9_000), func() bool { calls++; return true }); !errors.Is(err, ErrLegFrozen) || attr != AttrNone || calls != 0 {
			t.Fatalf("commitment on the settled leg: %v %v %d", err, attr, calls)
		}
		if b := l.payee.Best(); b.Commitment.Seq != 2 || b.Commitment.CumulativeSat != 8_000 {
			t.Fatalf("best moved to seq %d cum %d", b.Commitment.Seq, b.Commitment.CumulativeSat)
		}

		// The payer sees the settlement with no leg 2: settled and lapsed.
		if err := l.payer.LegSettled(l.ctx, msg, beef, nil, l.chain.Tracker()); err != nil {
			t.Fatal(err)
		}
		if l.payer.ActiveLeg() != 0 {
			t.Fatal("payer still active")
		}
		if _, err := l.payer.Commit(10_000, summary(2, 9_000)); !errors.Is(err, ErrState) {
			t.Fatalf("payer signed with no funded leg: %v", err)
		}

		// Leg 2 resumes service from the settled 8,000 on both sides (the
		// unsettled seq 3 at 9,500 is still owed, inside leg 2's output 0).
		l.open(40)
		if l.payer.ActiveLeg() != 2 || l.payee.ActiveLeg() != 2 {
			t.Fatalf("active legs payer %d payee %d", l.payer.ActiveLeg(), l.payee.ActiveLeg())
		}
		if b := l.payerLegCopy(2).SettledBase; b != 8_000 {
			t.Fatalf("payer leg 2 base %d", b)
		}
		cm := l.commit(10_000, summary(3, 9_000))
		if cm.Leg != 2 || l.payee.Best().Out0Sat() != 2_000 {
			t.Fatalf("leg 2 commitment leg %d out0 %d", cm.Leg, l.payee.Best().Out0Sat())
		}
		tx2, err := l.payee.CompleteBest()
		if err != nil {
			t.Fatal(err)
		}
		l.mine(tx2)
	}
}

// Settling leg k while leg k+1 is funded behaves as Freeze.
func TestSettleLegWithFundedSuccessor(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.commit(5_000, emptySummary())
	l.open(60)
	best, err := settleAtBest(l.payee, 1)
	if err != nil || best == nil || best.Commitment.Seq != 1 {
		t.Fatalf("settle: %v %+v", err, best)
	}
	if l.payee.ActiveLeg() != 2 {
		t.Fatalf("payee active %d", l.payee.ActiveLeg())
	}
	tx, err := Complete(best, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	msg, beef := l.settledMsg(1, 1, tx)
	if err := l.payer.LegSettled(l.ctx, msg, beef, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if cm := l.commit(7_000, summary(1, 5_000)); cm.Leg != 2 || l.payee.Best().Out0Sat() != 2_000 {
		t.Fatal("leg 2 did not start from the settlement")
	}
}

// Accept refuses a leg inside its refund window (not counted), one block
// short of it still accepts, and nothing counts once the refund is mined.
func TestAcceptRefundWindow(t *testing.T) {
	l := newLab(t, 1)
	l.open(12)
	lock := l.payerLegCopy(1).RefundLockTime
	// PoC defaults: SafetyBlocks 1, so accepted while tip + 2 < lock.
	if h := l.chain.Height(); h+3 < lock {
		_ = l.chain.MineEmpty(int(lock - 3 - h))
	}
	if l.chain.Height() != lock-3 {
		t.Fatalf("tip %d lock %d", l.chain.Height(), lock)
	}
	l.commit(5_000, emptySummary()) // one block short of the window
	_ = l.chain.MineEmpty(1)
	cm, err := l.payer.Commit(6_000, emptySummary())
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	env := func() bool { calls++; return true }
	if attr, err := l.payee.Accept(cm, emptySummary(), env); !errors.Is(err, ErrLegRefundWindow) || attr != AttrNone || calls != 0 {
		t.Fatalf("inside the window: %v %v %d", err, attr, calls)
	}
	if Reason(ErrLegRefundWindow) != "leg_refund_window" {
		t.Fatal("reason code")
	}
	// The refund matures and is mined; still nothing counts.
	_ = l.chain.MineEmpty(int(lock + 1 - l.chain.Height()))
	refund, _ := l.payer.Refund(1)
	l.mine(refund)
	cm, _ = l.payer.Commit(9_000, summary(1, 8_000))
	if _, err := l.payee.Accept(cm, summary(1, 8_000), env); !errors.Is(err, ErrLegRefundWindow) || calls != 0 {
		t.Fatalf("after the refund: %v", err)
	}
	if b := l.payee.Best(); b.Commitment.CumulativeSat != 5_000 {
		t.Fatalf("best %d", b.Commitment.CumulativeSat)
	}
}

// A verify-only payee without a height source uses SetHeight.
func TestRefundWindowSetHeight(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	pl := l.payerLegCopy(1)
	terms := l.payee.Terms()
	agent, err := NewPayee(l.c, DeriverKeys{Payee: l.payeeD, Payer: terms.Payer, Channel: terms.Channel}, nil, PayeePolicy{SafetyBlocks: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.InstallLeg(Leg{Index: 1, Keys: pl.Keys, Outpoint: pl.Outpoint, DepositSat: exDeposit, SettleFeeSat: exSettleFee}); !errors.Is(err, ErrOpen) {
		t.Fatalf("leg without a refund lock time: %v", err)
	}
	pl.Keys.PayerRefund = pl.Keys.PayerFund // any key; the agent never builds the refund
	if err := agent.InstallLeg(Leg{Index: 1, Keys: pl.Keys, Outpoint: pl.Outpoint, DepositSat: exDeposit, SettleFeeSat: exSettleFee, RefundLockTime: pl.RefundLockTime}); err != nil {
		t.Fatal(err)
	}
	cm, _ := l.payer.Commit(5_000, emptySummary())
	agent.SetHeight(pl.RefundLockTime - 4)
	if _, err := agent.Accept(cm, emptySummary(), nil); err != nil {
		t.Fatal(err)
	}
	agent.SetHeight(pl.RefundLockTime - 3)
	agent.SetHeight(1) // never lowers the tip
	cm, _ = l.payer.Commit(6_000, emptySummary())
	if _, err := agent.Accept(cm, emptySummary(), nil); !errors.Is(err, ErrLegRefundWindow) {
		t.Fatalf("SafetyBlocks 2 at lock - 3: %v", err)
	}
}

// The payee's refund policy must leave a funded leg blocks to serve in.
func TestPayeePolicyBounds(t *testing.T) {
	l := newLab(t, 1)
	if _, err := NewPayee(l.c, nil, l.payeeD, PayeePolicy{MinRefundBlocks: 3}); !errors.Is(err, ErrState) {
		t.Fatalf("min refund blocks 3 at depth 1: %v", err)
	}
	if _, err := NewPayee(l.c, nil, l.payeeD, PayeePolicy{MinRefundBlocks: 4}); err != nil {
		t.Fatal(err)
	}
	deep := exampleContract("deep", 10)
	p, err := NewPayee(deep, nil, l.payeeD, PayeePolicy{SafetyBlocks: 3})
	if err != nil {
		t.Fatal(err)
	}
	if p.pol.MinRefundBlocks != 15 {
		t.Fatalf("default min refund blocks %d, want 15", p.pol.MinRefundBlocks)
	}
}

// A commitment lost in transit, or refused, before an empty freeze no
// longer wedges an honest pair: seq 0 is taken provisionally, service
// continues on leg 2, and the refund resolves leg 1.
func TestSeqZeroAfterLostCommitment(t *testing.T) {
	for _, refused := range []bool{false, true} {
		l := newLab(t, 1)
		l.open(20)
		cm, err := l.payer.Commit(4_000, emptySummary())
		if err != nil {
			t.Fatal(err)
		}
		if refused {
			if _, err := l.payee.Accept(cm, summary(99, 0), nil); !errors.Is(err, ErrSummary) {
				t.Fatalf("summary divergence: %v", err)
			}
		} // else: lost in transit
		l.open(60)
		best, err := l.payee.Freeze(1)
		if err != nil || best != nil {
			t.Fatalf("freeze: %v %v", err, best)
		}
		if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1}, nil, nil, l.chain.Tracker()); err != nil {
			t.Fatalf("seq 0: %v", err)
		}
		if exp, ok := l.payer.Provisional(1); !ok || exp != 4_000 {
			t.Fatalf("provisional %d %v", exp, ok)
		}
		if l.payer.ActiveLeg() != 2 || l.payee.ActiveLeg() != 2 {
			t.Fatalf("payer %d payee %d", l.payer.ActiveLeg(), l.payee.ActiveLeg())
		}
		if cm2 := l.commit(5_000, emptySummary()); cm2.Leg != 2 {
			t.Fatalf("leg %d", cm2.Leg)
		}
		// Leg 1's refund matures; the payer broadcasts it and resolves.
		lock := l.payerLegCopy(1).RefundLockTime
		_ = l.chain.MineEmpty(int(lock + 1 - l.chain.Height()))
		refund, _ := l.payer.Refund(1)
		msg, beef := l.settledMsg(1, 0, refund)
		paid, err := l.payer.ResolveLeg(l.ctx, 1, msg.Txid, beef, l.chain.Tracker())
		if err != nil || paid != 0 {
			t.Fatalf("resolve by refund: %d %v", paid, err)
		}
		if _, ok := l.payer.Provisional(1); ok {
			t.Fatal("still provisional")
		}
		if _, err := l.payer.ResolveLeg(l.ctx, 1, msg.Txid, beef, l.chain.Tracker()); !errors.Is(err, ErrState) {
			t.Fatalf("resolved twice: %v", err)
		}
	}
}

// A payee that settles leg 1 but announces nothing is caught by ResolveLeg:
// the payer raises leg 2's base by what was paid and the sides agree again.
func TestSeqZeroLieResolved(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.commit(5_000, emptySummary())
	l.commit(8_000, summary(1, 3_000))
	l.open(60)
	best, err := l.payee.Freeze(1)
	if err != nil || best == nil {
		t.Fatal(err)
	}
	tx, _ := Complete(best, l.payeeD)
	msg, beef := l.settledMsg(1, 2, tx)
	// The lie: "nothing settled". A seq 0 naming a transaction is refused.
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1, Txid: msg.Txid}, nil, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("seq 0 with a txid: %v", err)
	}
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1}, nil, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	// The sides disagree on leg 2's base: refused.
	cm, _ := l.payer.Commit(9_000, summary(2, 8_000))
	if _, err := l.payee.Accept(cm, summary(2, 8_000), nil); !errors.Is(err, ErrSignature) {
		t.Fatalf("diverged base: %v", err)
	}
	// The payer sees what spent leg 1's funding output.
	if spender, ok := l.chain.SpentBy(l.payerLegCopy(1).Outpoint); !ok || spender != msg.Txid {
		t.Fatal("spender")
	}
	paid, err := l.payer.ResolveLeg(l.ctx, 1, msg.Txid, beef, l.chain.Tracker())
	if err != nil || paid != 8_000 {
		t.Fatalf("resolve by settlement: %d %v", paid, err)
	}
	if b := l.payerLegCopy(2).SettledBase; b != 8_000 {
		t.Fatalf("payer leg 2 base %d", b)
	}
	if cm := l.commit(9_500, summary(2, 8_000)); cm.Leg != 2 || l.payee.Best().Out0Sat() != 1_500 {
		t.Fatal("sides still disagree")
	}
}

// An exact retransmission of the accepted best is answered accepted, costs
// no ECDSA and never moves the ban budget; a different signature still
// counts.
func TestRetransmitIdempotent(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	cm := l.commit(5_000, emptySummary())
	env := func() bool { return true }
	before := l.payee.ECDSAVerifies()
	for i := 0; i < 5; i++ {
		if attr, err := l.payee.Accept(cm, emptySummary(), env); err != nil || attr != AttrNone {
			t.Fatalf("retransmit %d: %v %v", i, attr, err)
		}
	}
	if l.payee.ECDSAVerifies() != before {
		t.Fatal("retransmits paid ECDSA")
	}
	next, _ := l.payer.Commit(6_000, emptySummary())
	if _, err := l.payee.Accept(next, emptySummary(), env); err != nil {
		t.Fatalf("next genuine commitment: %v", err)
	}
	// Not the stored bytes (an older seq): counted as before.
	if attr, err := l.payee.Accept(cm, emptySummary(), env); !errors.Is(err, ErrSeq) || attr != AttrChannel {
		t.Fatalf("stale: %v %v", err, attr)
	}
	tweaked := *next
	tweaked.PayerSig = append([]byte(nil), next.PayerSig...)
	tweaked.PayerSig[len(tweaked.PayerSig)-1] ^= 1
	if attr, err := l.payee.Accept(&tweaked, emptySummary(), env); err == nil || attr != AttrChannel {
		t.Fatalf("altered signature: %v %v", err, attr)
	}
}

// At most one acked, unfunded leg: a payer cannot pile up open legs.
func TestAckOpenPendingBound(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	o2, err := l.payer.OpenLeg(l.openParams(60))
	if err != nil {
		t.Fatal(err)
	}
	ack2, err := l.payee.AckOpen(o2, l.chain.Height())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.payer.HandleOpenAck(ack2); err != nil {
		t.Fatal(err)
	}
	o3, err := l.payer.OpenLeg(l.openParams(70))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.payee.AckOpen(o3, l.chain.Height()); !errors.Is(err, ErrOpen) {
		t.Fatalf("second pending leg: %v", err)
	}
	l.fund(2)
	ack3, err := l.payee.AckOpen(o3, l.chain.Height())
	if err != nil {
		t.Fatalf("after leg 2 funded: %v", err)
	}
	if err := l.payer.HandleOpenAck(ack3); err != nil {
		t.Fatal(err)
	}
}

// The payee's refund window and settle.Trigger's refund-safety trigger
// agree, and both leave the settlement SafetyBlocks blocks ahead of the
// refund.
func TestRefundSafetyAgreesWithWindow(t *testing.T) {
	l := newLab(t, 1)
	l.open(12)
	l.commit(5_000, emptySummary())
	lock := l.payerLegCopy(1).RefundLockTime
	tr, err := settle.NewTrigger(settle.ParamsFrom(l.c, 1, 0), constSeed{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := settle.NewTrigger(settle.ParamsFrom(l.c, 0, 0), constSeed{}); !errors.Is(err, settle.ErrParams) {
		t.Fatalf("safety 0: %v", err)
	}
	refund, _ := l.payer.Refund(1)
	for {
		pr, _ := l.payee.Progress(1, l.chain.Height(), 0)
		if d := tr.Evaluate(pr); d.Fire {
			if d.Reason != settle.ReasonRefundSafety || l.chain.Height() != lock-2 {
				t.Fatalf("fired %s at tip %d, lock %d", d.Reason, l.chain.Height(), lock)
			}
			break
		}
		if _, err := l.chain.Submit(refund); !errors.Is(err, labchain.ErrNonFinal) {
			t.Fatalf("refund final before the trigger fired: %v", err)
		}
		_ = l.chain.MineEmpty(1)
	}
	// The window is closed at the same tip, and the settlement mines first.
	cm, _ := l.payer.Commit(6_000, emptySummary())
	if _, err := l.payee.Accept(cm, emptySummary(), nil); !errors.Is(err, ErrLegRefundWindow) {
		t.Fatalf("accepted at the trigger: %v", err)
	}
	tx, err := l.payee.CompleteBest()
	if err != nil {
		t.Fatal(err)
	}
	l.mine(tx)
	if _, err := l.chain.Submit(refund); !errors.Is(err, labchain.ErrDoubleSpend) && !errors.Is(err, labchain.ErrNonFinal) {
		t.Fatalf("refund after the settlement: %v", err)
	}
}

type constSeed struct{}

func (constSeed) Uint64() uint64 { return 0 }
