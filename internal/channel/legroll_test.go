package channel

import (
	"errors"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/internal/settle"
)

// TestLeaveLeg: the payer moves to its funded next leg on the payee's word
// that the last commitment signed on the leg settled it, and on nothing
// less; the settlement is still verified on chain afterwards.
func TestLeaveLeg(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	first := l.commit(5_000, emptySummary())
	some := chainhash.Hash{1}
	if err := l.payer.LeaveLeg(&LegSettled{Leg: 1, Seq: first.Seq, Txid: some}); !errors.Is(err, ErrState) {
		t.Fatalf("with no funded successor: %v", err)
	}
	// Leg 2 opened and its refund held, its funding not yet verified.
	o, err := l.payer.OpenLeg(l.openParams(40))
	if err != nil {
		t.Fatal(err)
	}
	ack, err := l.payee.AckOpen(o, l.chain.Height())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.payer.HandleOpenAck(ack); err != nil {
		t.Fatal(err)
	}
	if err := l.payer.LeaveLeg(&LegSettled{Leg: 1, Seq: first.Seq, Txid: some}); !errors.Is(err, ErrState) || l.payer.ActiveLeg() != 1 {
		t.Fatalf("with the successor not funded: %v", err)
	}
	l.fund(2)
	last := l.commit(6_000, emptySummary())
	best, err := l.payee.Freeze(1)
	if err != nil || best.Commitment.Seq != last.Seq {
		t.Fatalf("freeze: %v", err)
	}
	tx, err := Complete(best, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	msg := &LegSettled{Leg: 1, Seq: last.Seq, Txid: *tx.TxID()}
	for name, c := range map[string]struct {
		m    *LegSettled
		want error
	}{
		"an older commitment":       {&LegSettled{Leg: 1, Seq: first.Seq, Txid: msg.Txid}, ErrSettlement},
		"a later seq":               {&LegSettled{Leg: 1, Seq: last.Seq + 1, Txid: msg.Txid}, ErrSettlement},
		"nothing settled":           {&LegSettled{Leg: 1}, ErrSettlement},
		"a close":                   {&LegSettled{Leg: 1, Seq: settle.SeqClose, Txid: msg.Txid}, ErrSettlement},
		"no transaction":            {&LegSettled{Leg: 1, Seq: last.Seq}, ErrSettlement},
		"another leg":               {&LegSettled{Leg: 2, Seq: last.Seq, Txid: msg.Txid}, ErrState},
		"a leg that does not exist": {&LegSettled{Leg: 9, Seq: last.Seq, Txid: msg.Txid}, ErrState},
	} {
		if err := l.payer.LeaveLeg(c.m); !errors.Is(err, c.want) {
			t.Errorf("%s: %v", name, err)
		}
		if l.payer.ActiveLeg() != 1 {
			t.Fatalf("%s: the payer moved", name)
		}
	}
	if err := l.payer.LeaveLeg(msg); err != nil {
		t.Fatal(err)
	}
	if l.payer.ActiveLeg() != 2 || l.payerLegCopy(2).SettledBase != 6_000 {
		t.Fatalf("active %d, leg 2 base %d", l.payer.ActiveLeg(), l.payerLegCopy(2).SettledBase)
	}
	if err := l.payer.LeaveLeg(msg); !errors.Is(err, ErrState) {
		t.Fatalf("a second time: %v", err)
	}
	// The payee takes the commitments on leg 2 at once: both sides count
	// from the same base.
	cm := l.commit(7_000, emptySummary())
	if cm.Leg != 2 || l.payee.Best().Out0Sat() != 1_000 {
		t.Fatalf("leg %d, output 0 %d", cm.Leg, l.payee.Best().Out0Sat())
	}
	// The leg is not settled until the chain says so, and only by the
	// commitment that was named.
	if err := l.payer.LegSettled(l.ctx, msg, nil, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("with no proof: %v", err)
	}
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1, Seq: first.Seq, Txid: msg.Txid}, nil, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) || settle.Retryable(err) {
		t.Fatalf("another seq than the one named: %v", err)
	}
	m, beef := l.settledMsg(1, last.Seq, tx)
	if err := l.payer.LegSettled(l.ctx, m, beef, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if l.payer.ActiveLeg() != 2 || l.payerLegCopy(2).SettledBase != 6_000 {
		t.Fatalf("after the proof: active %d, leg 2 base %d", l.payer.ActiveLeg(), l.payerLegCopy(2).SettledBase)
	}
	if err := l.payer.LegSettled(l.ctx, m, beef, nil, l.chain.Tracker()); !errors.Is(err, ErrState) {
		t.Fatalf("settled twice: %v", err)
	}
	l.commit(8_000, emptySummary())
}

// TestLeaveLegNotOnAnOlderCommitment: the payer signed once more on the leg
// after the payee settled it. The payee's word names a commitment that is
// not the last one signed, so a move now could pay the difference twice if
// the later commitment were mined instead: the payer stays, and moves when
// the chain shows the settlement.
func TestLeaveLegNotOnAnOlderCommitment(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.open(40)
	held := l.commit(6_000, emptySummary())
	best, err := l.payee.Freeze(1)
	if err != nil {
		t.Fatal(err)
	}
	late, err := l.payer.Commit(6_500, emptySummary())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.payee.Accept(late, emptySummary(), nil); !errors.Is(err, ErrLegFrozen) {
		t.Fatalf("a commitment on the settled leg: %v", err)
	}
	tx, err := Complete(best, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.payer.LeaveLeg(&LegSettled{Leg: 1, Seq: held.Seq, Txid: *tx.TxID()}); !errors.Is(err, ErrSettlement) || l.payer.ActiveLeg() != 1 {
		t.Fatalf("moved on an older commitment: %v, active %d", err, l.payer.ActiveLeg())
	}
	m, beef := l.settledMsg(1, held.Seq, tx)
	if err := l.payer.LegSettled(l.ctx, m, beef, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if l.payer.ActiveLeg() != 2 || l.payerLegCopy(2).SettledBase != 6_000 {
		t.Fatalf("active %d, leg 2 base %d", l.payer.ActiveLeg(), l.payerLegCopy(2).SettledBase)
	}
	l.commit(7_000, emptySummary())
}

// TestLeaveLegNotDuringReanchor: a leg being re-anchored is not left on the
// payee's word.
func TestLeaveLegNotDuringReanchor(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	cm := l.commit(5_000, emptySummary())
	leg := l.reanchorTo(40)
	if err := l.payer.LeaveLeg(&LegSettled{Leg: leg, Seq: cm.Seq, Txid: chainhash.Hash{1}}); !errors.Is(err, ErrState) || l.payer.ActiveLeg() != leg {
		t.Fatalf("left a leg being re-anchored: %v", err)
	}
}

// fundPayerOnly opens, counter-signs and funds the payer's next leg, and
// tells only the payer that it is funded.
func (l *lab) fundPayerOnly() uint32 {
	l.t.Helper()
	o, err := l.payer.OpenLeg(l.openParams(40))
	if err != nil {
		l.t.Fatal(err)
	}
	ack, err := l.payee.AckOpen(o, l.chain.Height())
	if err != nil {
		l.t.Fatal(err)
	}
	if err := l.payer.HandleOpenAck(ack); err != nil {
		l.t.Fatal(err)
	}
	ftx, err := l.payer.FundingTx(o.Leg)
	if err != nil {
		l.t.Fatal(err)
	}
	l.mine(ftx)
	beef, err := l.chain.AtomicBEEF(*ftx.TxID())
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := l.payer.MarkFunded(l.ctx, o.Leg, beef, l.chain.Tracker()); err != nil {
		l.t.Fatal(err)
	}
	return o.Leg
}

// TestLeaveLegNotPastProvisional: leg 1 was announced settled with nothing
// although the payer had signed on it, so what it paid is still open
// (ResolveLeg raises leg 2's base by it). Leg 2 is not left on the payee's
// word meanwhile: the leg signed on next could not be told. And once leg
// 1's commitment is found mined and leg 2's base is raised, the last
// commitment on leg 2 is no longer worth what the payer signed there (an
// output 0 above it is out): still no early move.
func TestLeaveLegNotPastProvisional(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(4_000, emptySummary())
	l.open(40)
	best, err := l.payee.Freeze(1)
	if err != nil {
		t.Fatal(err)
	}
	tx1, err := Complete(best, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1}, nil, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if _, prov := l.payer.Provisional(1); !prov {
		t.Fatal("leg 1 is not provisional")
	}
	cm, err := l.payer.Commit(6_000, emptySummary())
	if err != nil {
		t.Fatal(err)
	}
	l.fundPayerOnly()
	word := &LegSettled{Leg: 2, Seq: cm.Seq, Txid: chainhash.Hash{9}}
	if err := l.payer.LeaveLeg(word); !errors.Is(err, ErrState) || l.payer.ActiveLeg() != 2 {
		t.Fatalf("left leg 2 with leg 1 provisional: %v, active %d", err, l.payer.ActiveLeg())
	}
	_, beef := l.settledMsg(1, best.Commitment.Seq, tx1)
	paid, err := l.payer.ResolveLeg(l.ctx, 1, *tx1.TxID(), beef, l.chain.Tracker())
	if err != nil || paid != 4_000 || l.payerLegCopy(2).SettledBase != 4_000 {
		t.Fatalf("resolve: paid %d, %v, leg 2 base %d", paid, err, l.payerLegCopy(2).SettledBase)
	}
	if err := l.payer.LeaveLeg(word); !errors.Is(err, ErrSettlement) || l.payer.ActiveLeg() != 2 {
		t.Fatalf("left leg 2 with a larger output 0 signed on it: %v, active %d", err, l.payer.ActiveLeg())
	}
}

// TestLeaveLegAfterClose: a closed channel moves nowhere.
func TestLeaveLegAfterClose(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.open(40)
	cm := l.commit(5_000, emptySummary())
	if _, err := l.payer.Close(5_000, emptySummary()); err != nil {
		t.Fatal(err)
	}
	if err := l.payer.LeaveLeg(&LegSettled{Leg: 1, Seq: cm.Seq, Txid: chainhash.Hash{9}}); !errors.Is(err, ErrState) || l.payer.ActiveLeg() != 1 {
		t.Fatalf("left a leg of a closed channel: %v, active %d", err, l.payer.ActiveLeg())
	}
}

// TestLeftLegSettledByOlderCommitment: the payer left leg 1 on the payee's
// word that the last commitment settled it, and the chain shows an older
// one. Proven, that settles the leg (the payee took less than it could
// have); the leg signed on since keeps its base. Nothing else settles a
// left leg: not a bare word, not "nothing settled", not a seq the payer
// never signed on it.
func TestLeftLegSettledByOlderCommitment(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	first := l.commit(5_000, emptySummary())
	older := l.payee.Best()
	l.open(40)
	last := l.commit(6_000, emptySummary())
	if err := l.payer.LeaveLeg(&LegSettled{Leg: 1, Seq: last.Seq, Txid: chainhash.Hash{9}}); err != nil {
		t.Fatal(err)
	}
	tx, err := Complete(older, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	m := &LegSettled{Leg: 1, Seq: first.Seq, Txid: *tx.TxID()}
	if err := l.payer.LegSettled(l.ctx, m, nil, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("an older commitment, not proven: %v", err)
	}
	for name, bad := range map[string]*LegSettled{
		"nothing settled":         {Leg: 1},
		"a seq signed on leg two": {Leg: 1, Seq: last.Seq + 1, Txid: m.Txid},
		"a close":                 {Leg: 1, Seq: settle.SeqClose, Txid: m.Txid},
	} {
		if err := l.payer.LegSettled(l.ctx, bad, nil, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) || settle.Retryable(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	m, beef := l.settledMsg(1, first.Seq, tx)
	// The proof of the older commitment does not settle the leg under the
	// name of the last one.
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1, Seq: last.Seq, Txid: m.Txid}, beef, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("the older commitment under the last seq: %v", err)
	}
	if err := l.payer.LegSettled(l.ctx, m, beef, nil, l.chain.Tracker()); err != nil {
		t.Fatalf("an older commitment, proven: %v", err)
	}
	l.payer.mu.Lock()
	after, settled, left := l.payer.legs[1].baseAfter, l.payer.legs[1].settled, l.payer.legs[1].left
	l.payer.mu.Unlock()
	if !settled || left || after != 5_000 || l.payer.ActiveLeg() != 2 || l.payerLegCopy(2).SettledBase != 6_000 {
		t.Fatalf("leg 1 settled %v left %v at %d; active %d, leg 2 base %d", settled, left, after, l.payer.ActiveLeg(), l.payerLegCopy(2).SettledBase)
	}
	if err := l.payer.LegSettled(l.ctx, m, beef, nil, l.chain.Tracker()); !errors.Is(err, ErrState) {
		t.Fatalf("settled twice: %v", err)
	}
}
