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
		"an older commitment": {&LegSettled{Leg: 1, Seq: first.Seq, Txid: msg.Txid}, ErrSettlement},
		"a later seq":         {&LegSettled{Leg: 1, Seq: last.Seq + 1, Txid: msg.Txid}, ErrSettlement},
		"nothing settled":     {&LegSettled{Leg: 1}, ErrSettlement},
		"a close":             {&LegSettled{Leg: 1, Seq: settle.SeqClose, Txid: msg.Txid}, ErrSettlement},
		"no transaction":      {&LegSettled{Leg: 1, Seq: last.Seq}, ErrSettlement},
		"another leg":         {&LegSettled{Leg: 2, Seq: last.Seq, Txid: msg.Txid}, ErrState},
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
	if err := l.payer.LegSettled(l.ctx, msg, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("with no proof: %v", err)
	}
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1, Seq: first.Seq, Txid: msg.Txid}, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) || settle.Retryable(err) {
		t.Fatalf("another seq than the one named: %v", err)
	}
	m, beef := l.settledMsg(1, last.Seq, tx)
	if err := l.payer.LegSettled(l.ctx, m, beef, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if l.payer.ActiveLeg() != 2 || l.payerLegCopy(2).SettledBase != 6_000 {
		t.Fatalf("after the proof: active %d, leg 2 base %d", l.payer.ActiveLeg(), l.payerLegCopy(2).SettledBase)
	}
	if err := l.payer.LegSettled(l.ctx, m, beef, l.chain.Tracker()); !errors.Is(err, ErrState) {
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
	if err := l.payer.LegSettled(l.ctx, m, beef, l.chain.Tracker()); err != nil {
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
