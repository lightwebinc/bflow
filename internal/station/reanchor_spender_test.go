package station

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/channel"
)

func txHash(t *testing.T, s string) *chainhash.Hash {
	t.Helper()
	h, err := chainhash.NewHashFromHex(s)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// junkSigned is tx with an unlocking script in the 2-of-2 form whose two
// signatures are junk.
func junkSigned(tx *transaction.Transaction) *transaction.Transaction {
	fake := tx.ShallowClone()
	u := &script.Script{}
	_ = u.AppendOpcodes(script.Op0)
	junk := make([]byte, 71)
	for i := range junk {
		junk[i] = 7
	}
	_ = u.AppendPushData(junk)
	_ = u.AppendPushData(junk)
	fake.Inputs[0].UnlockingScript = u
	return fake
}

// spender is what the lab chain itself holds as the spender of tx's input.
func (r *rig) spender(tx *transaction.Transaction) string {
	r.t.Helper()
	by, known := r.chain.SpentBy(transaction.Outpoint{Txid: *tx.Inputs[0].SourceTXID, Index: tx.Inputs[0].SourceTxOutIndex})
	if !known {
		return ""
	}
	return by.String()
}

// TestReanchorLyingSpentBy: the payee's chain view names, as the spender of
// the leg being re-anchored, the re-anchor with junk signatures: a
// transaction no chain took. The payee does not give its commitment up for
// it: it broadcasts the commitment, and that settles the leg.
func TestReanchorLyingSpentBy(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	lc := &pickyChain{Chain: r.client}
	r.qcfg.Chain = lc
	r.start()
	drop(r.payer, channel.TypeOpen)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reSigned })
	r.payer.mu.Lock()
	tx, ok := r.payer.payer.ReanchorTx(1)
	r.payer.mu.Unlock()
	if !ok {
		t.Fatal("no completed settlement")
	}
	held := r.payee().Info()
	fake := junkSigned(tx)
	lc.set(func() { lc.fake = fake })
	r.link.Close()
	r.clock.Set(r.clock.Now().Add(31 * time.Second))
	r.sv.Step(r.ctx)
	r.sv.Step(r.ctx)
	q := r.payee()
	qi := q.Info()
	if len(qi.Settlements) != 1 || qi.Settlements[0].Reason != "reanchor_abandoned" || qi.Settlements[0].Txid == fake.TxID().String() || qi.Settlements[0].Cumulative != held.BestCum || qi.Reanchor != "" || qi.Pending {
		t.Fatalf("payee %+v events %v", qi, q.Events())
	}
	if got := r.spender(tx); got != qi.Settlements[0].Txid {
		t.Fatalf("leg 1's funding output is spent by %q on chain, the payee recorded %s", got, qi.Settlements[0].Txid)
	}
	if lc.sent(qi.Settlements[0].Txid) == 0 || lc.sent(fake.TxID().String()) != 0 {
		t.Fatalf("the payee sent its commitment %d times and the made-up spender %d times", lc.sent(qi.Settlements[0].Txid), lc.sent(fake.TxID().String()))
	}
	if countEvents(q, "reanchor", "is not taken as the leg's settlement") != 1 {
		t.Fatalf("events %v", q.Events())
	}
	q.mu.Lock()
	w := q.snap.ReanchorWatch
	q.mu.Unlock()
	if w != nil {
		t.Fatalf("a made-up spender is followed: %+v", w)
	}
}

// TestSettlementLyingSpentBy: the chain does not take the payee's
// settlement of a leg, and the payee's chain view names as the leg's spender
// a transaction that pays the payee the same, with junk signatures. The
// payee's settlement stays on file and is broadcast again; nothing is
// recorded as settled until the chain has it.
func TestSettlementLyingSpentBy(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	qc := &pickyChain{Chain: r.client, refuse: func(*transaction.Transaction) bool { return true }}
	r.qcfg.Chain = qc
	r.start()
	var n uint64
	r.run(&n, func() bool { return r.payee().Info().Pending })
	q := r.payee()
	q.mu.Lock()
	raw, _ := hex.DecodeString(q.snap.Unbroadcast[0].Raw)
	q.mu.Unlock()
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	// The same outputs 0 and 1, and the rest to someone else.
	fake := junkSigned(tx)
	fake.Outputs = append(append([]*transaction.TransactionOutput(nil), tx.Outputs[:2]...), &transaction.TransactionOutput{Satoshis: 1, LockingScript: tx.Outputs[0].LockingScript})
	if *fake.TxID() == *tx.TxID() {
		t.Fatal("the made-up spender is the settlement")
	}
	qc.set(func() { qc.fake = fake })
	tried := qc.sent(tx.TxID().String())
	r.step()
	qi := q.Info()
	if !qi.Pending || len(qi.Settlements) != 0 || countEvents(q, "settlement_lost", "do not verify") != 1 {
		t.Fatalf("payee %+v events %v", qi, q.Events())
	}
	if qc.sent(tx.TxID().String()) == tried {
		t.Fatal("the settlement was not broadcast again")
	}
	qc.set(func() { qc.refuse = nil })
	r.step()
	qi = q.Info()
	if qi.Pending || len(qi.Settlements) != 1 || qi.Settlements[0].Txid != tx.TxID().String() || r.spender(tx) != tx.TxID().String() {
		t.Fatalf("after the chain took it: payee %+v, spender %q", qi, r.spender(tx))
	}
}

// TestReanchorByPayerFollowed: the payee's chain view shows the re-anchor
// with both signatures as the leg's spender, the refund of its output 2 was
// never counter-signed, and no chain has the transaction yet. The payee
// takes it as the leg's settlement, keeps it, sends it to the chain itself
// and follows it to the confirmation depth.
func TestReanchorByPayerFollowed(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	qc := &pickyChain{Chain: r.client}
	r.qcfg.Chain = qc
	r.start()
	drop(r.payer, channel.TypeOpen)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reSigned })
	r.payer.mu.Lock()
	tx, ok := r.payer.payer.ReanchorTx(1)
	r.payer.mu.Unlock()
	if !ok {
		t.Fatal("no completed settlement")
	}
	id := tx.TxID().String()
	// The payee's view shows no proof of it for now.
	qc.set(func() { qc.fake, qc.hide = tx, map[string]bool{id: true} })
	r.link.Close()
	r.clock.Set(r.clock.Now().Add(31 * time.Second))
	r.sv.Step(r.ctx)
	q := r.payee()
	qi := q.Info()
	if len(qi.Settlements) != 1 || qi.Settlements[0].Txid != id || qi.Settlements[0].Reason != "reanchor_by_payer" || qi.Pending || qi.Reanchor != "" {
		t.Fatalf("payee %+v events %v", qi, q.Events())
	}
	if qc.sent(id) == 0 || r.spender(tx) != id {
		t.Fatalf("the payee sent the spender %d times; the chain has %q", qc.sent(id), r.spender(tx))
	}
	q.mu.Lock()
	w := q.snap.ReanchorWatch
	q.mu.Unlock()
	if w == nil || w.Txid != id || w.Raw != hex.EncodeToString(tx.Bytes()) || w.Next != 0 || w.Leg != 1 || w.LockTime == 0 {
		t.Fatalf("watch %+v", w)
	}
	// Not at depth yet: it is sent again.
	before := qc.sent(id)
	r.clock.Set(r.clock.Now().Add(FundedResend))
	r.sv.Step(r.ctx)
	if qc.sent(id) == before {
		t.Fatalf("the spender was not sent again while it was not at depth: %v", q.Events())
	}
	qc.set(func() { qc.hide = nil })
	r.sv.Step(r.ctx)
	q.mu.Lock()
	w = q.snap.ReanchorWatch
	q.mu.Unlock()
	if w != nil || countEvents(q, "reanchor_verified", "the payer's settlement") != 1 {
		t.Fatalf("watch %+v events %v", w, q.Events())
	}
}

// TestClaimSpenderSeenLater: the payer mined the re-anchor before it had any
// refund of output 2, and the payee's chain view does not show it when the
// payee claims. The claim's commitment is a double spend and waits. When the
// view shows the spender, with both signatures, it takes the commitment's
// place as the leg's settlement and is followed.
func TestClaimSpenderSeenLater(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	qc := &pickyChain{Chain: r.client, blind: true}
	r.qcfg.Chain = qc
	r.start()
	drop(r.payer, channel.TypeOpen)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reSigned })
	r.payer.mu.Lock()
	tx, ok := r.payer.payer.ReanchorTx(1)
	r.payer.mu.Unlock()
	if !ok {
		t.Fatal("no completed settlement")
	}
	if _, err := r.chain.SubmitAndMine(tx); err != nil {
		t.Fatal(err)
	}
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.StatePath = r.payeeState()
	q, err := Restore(r.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := q.Claim(r.ctx)
	if err != nil || !cl.Waiting || cl.Settlement != nil {
		t.Fatalf("claim with a blind view: %+v, %v", cl, err)
	}
	qc.set(func() { qc.blind = false })
	cl, err = q.Claim(r.ctx)
	if err != nil || cl.Waiting {
		t.Fatalf("claim once the view shows the spender: %+v, %v", cl, err)
	}
	i := q.Info()
	if len(i.Settlements) != 1 || i.Settlements[0].Txid != tx.TxID().String() || i.Settlements[0].Reason != "reanchor_by_payer" || i.Pending {
		t.Fatalf("payee %+v events %v", i, q.Events())
	}
	q.mu.Lock()
	w := q.snap.ReanchorWatch
	q.mu.Unlock()
	if w == nil || w.Txid != tx.TxID().String() || w.Next != 0 {
		t.Fatalf("watch %+v", w)
	}
}

// TestSettlementRefundShown: the chain does not take the payee's settlement
// of a leg, and the payee's chain view names the payer's refund of the leg
// as its spender. The refund carries both of the leg's signatures (the
// payee counter-signed it), and pays the payee nothing: it is not booked as
// the payee's settlement, which stays on file and is broadcast again.
func TestSettlementRefundShown(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	qc := &pickyChain{Chain: r.client, refuse: func(*transaction.Transaction) bool { return true }}
	r.qcfg.Chain = qc
	r.start()
	var n uint64
	r.run(&n, func() bool { return r.payee().Info().Pending })
	q := r.payee()
	q.mu.Lock()
	raw, _ := hex.DecodeString(q.snap.Unbroadcast[0].Raw)
	leg := q.snap.Unbroadcast[0].Leg
	pl := q.payeeLegLocked(leg)
	q.mu.Unlock()
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	r.payer.mu.Lock()
	refund, err := r.payer.payer.Refund(leg)
	r.payer.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	// The refund is a spend of the leg both keys signed.
	if _, err := channel.SpendSigned(pl, refund); err != nil {
		t.Fatalf("the refund's signatures: %v", err)
	}
	qc.set(func() { qc.fake = refund })
	tried := qc.sent(tx.TxID().String())
	r.step()
	qi := q.Info()
	if !qi.Pending || len(qi.Settlements) != 0 || countEvents(q, "settlement_lost", "does not pay what") != 1 {
		t.Fatalf("payee %+v events %v", qi, q.Events())
	}
	q.mu.Lock()
	w := q.snap.ReanchorWatch
	q.mu.Unlock()
	if w != nil || qc.sent(refund.TxID().String()) != 0 || qc.sent(tx.TxID().String()) == tried {
		t.Fatalf("watch %+v; the refund was sent %d times, the settlement %d more", w, qc.sent(refund.TxID().String()), qc.sent(tx.TxID().String())-tried)
	}
	qc.set(func() { qc.refuse, qc.fake = nil, nil })
	r.step()
	qi = q.Info()
	if qi.Pending || len(qi.Settlements) != 1 || qi.Settlements[0].Txid != tx.TxID().String() {
		t.Fatalf("after the chain took it: payee %+v", qi)
	}
}
