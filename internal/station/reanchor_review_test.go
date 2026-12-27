package station

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	secp "github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/settle"
)

// pickyChain is a chain that refuses or hides chosen transactions and
// counts what it is sent.
type pickyChain struct {
	Chain
	mu      sync.Mutex
	refuse  func(tx *transaction.Transaction) bool // Submit fails for these
	hide    map[string]bool                        // AtomicBEEF fails for these txids
	hideIf  func(txid string) bool                 // and for these
	blind   bool                                   // SpentBy shows nothing spent
	fake    *transaction.Transaction               // SpentBy names this as the spender of anything
	submits map[string]int
}

func (p *pickyChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return chainhash.Hash{}, err
	}
	p.mu.Lock()
	if p.submits == nil {
		p.submits = map[string]int{}
	}
	p.submits[tx.TxID().String()]++
	no := p.refuse != nil && p.refuse(tx)
	p.mu.Unlock()
	if no {
		return chainhash.Hash{}, errors.New("lab: broadcast refused (injected)")
	}
	return p.Chain.Submit(ctx, raw)
}

func (p *pickyChain) AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	p.mu.Lock()
	hidden, hideIf := p.hide[txid.String()], p.hideIf
	p.mu.Unlock()
	hidden = hidden || (hideIf != nil && hideIf(txid.String()))
	if hidden {
		return nil, errors.New("lab: not known (injected)")
	}
	return p.Chain.AtomicBEEF(ctx, txid)
}

func (p *pickyChain) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	p.mu.Lock()
	blind, fake := p.blind, p.fake
	p.mu.Unlock()
	if fake != nil {
		return fake, nil
	}
	if blind {
		return nil, nil
	}
	return p.Chain.(SpendView).SpentBy(ctx, op)
}

func (p *pickyChain) sent(txid string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.submits[txid]
}

func (p *pickyChain) set(f func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f()
}

// isReanchor reports a settlement whose output 1 is a bare 2-of-2.
func isReanchor(tx *transaction.Transaction) bool {
	return len(tx.Outputs) == 2 && tx.Outputs[1].LockingScript != nil && !tx.Outputs[1].LockingScript.IsP2PKH()
}

// hook counts the messages of one type a station sends, and runs f before
// each.
func hook(st *Station, typ string, f func()) *int {
	n := new(int)
	st.mu.Lock()
	defer st.mu.Unlock()
	prev := st.sendHook
	st.sendHook = func(t string) {
		if prev != nil {
			prev(t)
		}
		if t == typ {
			*n++
			if f != nil {
				f()
			}
		}
	}
	return n
}

func (r *rig) count(n *int, st *Station) int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return *n
}

// TestReanchorReleaseLost: the payer broadcasts the completed settlement
// itself, so a release the payee never hears of loses nothing. The payee
// finds the settlement on chain before it gives the re-anchor up, reads the
// payer's signature there, and the channel continues on the re-anchored
// leg. The wallet pays once.
func TestReanchorReleaseLost(t *testing.T) {
	t.Parallel()
	r, w := reRig(t)
	r.start()
	drop(r.payer, channel.TypeReanchorComplete)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased })
	if countEvents(r.payer, "reanchor", "taken by the chain") != 1 {
		t.Fatalf("the payer did not broadcast the settlement: %v", r.payer.Events())
	}
	if qi := r.payee().Info(); qi.Reanchor != reSigned || len(qi.Settlements) != 0 {
		t.Fatalf("payee before the wait: %+v", qi)
	}
	r.wait(31 * time.Second)
	r.step()
	pi, qi := r.payer.Info(), r.payee().Info()
	if got := reasons(qi); len(got) != 1 || got[0] != "reanchor" {
		t.Fatalf("payee settlements %v: %v", got, r.payee().Events())
	}
	if countEvents(r.payee(), "reanchor", "found on chain") != 1 || countEvents(r.payee(), "reanchor_abandoned", "") != 0 {
		t.Fatalf("payee events: %v", r.payee().Events())
	}
	if pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || pi.Reanchor != "" || qi.Reanchor != "" || len(pi.Settlements) != 1 || pi.Settlements[0].Txid != qi.Settlements[0].Txid {
		t.Fatalf("payer %+v payee %+v", pi, qi)
	}
	if w.count() != 1 {
		t.Fatalf("the wallet was asked %d times", w.count())
	}
	drop(r.payer)
	r.period(n+1, 2_000_000, 10_000)
	if pi, qi := r.payer.Info(), r.payee().Info(); pi.BestCum != qi.BestCum || qi.Gate.Action != "funded" {
		t.Fatalf("after: payer best %d payee best %d gate %+v", pi.BestCum, qi.BestCum, qi.Gate)
	}
	// The payee restarts from a journal whose completion was read from the
	// chain.
	r.restart()
	r.period(n+2, 2_000_000, 10_000)
	if pi, qi := r.payer.Info(), r.payee().Info(); pi.BestCum != qi.BestCum || qi.ActiveLeg != 2 {
		t.Fatalf("after the restart: payer %+v payee %+v", pi, qi)
	}
}

// TestReanchorPayerBroadcastsFirst: the payer's signature on the settlement
// is not released while the chain has not taken the payer's own copy.
func TestReanchorPayerBroadcastsFirst(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	pc := &pickyChain{Chain: r.client, refuse: isReanchor}
	r.pcfg.Chain = pc
	r.start()
	sent := hook(r.payer, channel.TypeReanchorComplete, nil)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased })
	r.step()
	if got := r.count(sent, r.payer); got != 0 {
		t.Fatalf("REANCHOR_COMPLETE sent %d times before the chain took the settlement", got)
	}
	// Nor on a new connection, which sends again what is on file.
	r.payer.mu.Lock()
	r.payer.resendReanchorLocked(true)
	r.payer.mu.Unlock()
	if got := r.count(sent, r.payer); got != 0 {
		t.Fatalf("REANCHOR_COMPLETE sent %d times on a new connection, before the chain took the settlement", got)
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if qi.Reanchor != reSigned || len(qi.Settlements) != 0 || countEvents(r.payer, "error", "its signature is not released meanwhile") != 1 {
		t.Fatalf("payer %+v payee %+v events %v", pi, qi, r.payer.Events())
	}
	// Nothing is signed on the new leg meanwhile.
	before := pi.BestSeq
	r.payer.mu.Lock()
	r.payer.commitLocked(r.ctx, "test")
	r.payer.mu.Unlock()
	if got := r.payer.Info().BestSeq; got != before {
		t.Fatalf("a commitment was signed on the unreleased leg (seq %d)", got)
	}
	pc.set(func() { pc.refuse = nil })
	r.step()
	pi, qi = r.payer.Info(), r.payee().Info()
	if r.count(sent, r.payer) == 0 || len(qi.Settlements) != 1 || qi.Settlements[0].Reason != "reanchor" || pi.ActiveLeg != 2 || qi.ActiveLeg != 2 {
		t.Fatalf("after the chain took it: payer %+v payee %+v", pi, qi)
	}
	// The payer's copy reached the chain before the payee's.
	if pc.sent(qi.Settlements[0].Txid) < 2 {
		t.Fatalf("the payer sent the settlement %d times", pc.sent(qi.Settlements[0].Txid))
	}
}

// TestReanchorProofKept: the payee's signed REANCHOR_SIGNED envelope is in
// the payer's journal, and verifies under the payee's key.
func TestReanchorProofKept(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	r.start()
	var n uint64
	r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 1 })
	sf, err := readState(r.pcfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, o := range sf.Ops {
		if o.K != opReSigned {
			continue
		}
		found++
		e, err := lane.Decode(o.B, 0)
		if err != nil {
			t.Fatalf("journalled envelope: %v", err)
		}
		if e.Type != channel.TypeReanchorSigned || e.Sender != keys.PubKeyHex(keys.LabKey("payee").PubKey()) {
			t.Fatalf("envelope %s from %s", e.Type, e.Sender)
		}
		r.payer.mu.Lock()
		_, err = r.payer.verifier.Verify(e)
		r.payer.mu.Unlock()
		if err != nil {
			t.Fatalf("the kept envelope does not verify: %v", err)
		}
		m, err := channel.DecodeReanchorSigned(e.Body)
		if err != nil || len(m.PayeeSig) == 0 || string(e.Body) != string(o.A) {
			t.Fatalf("body %v", err)
		}
	}
	if found != 1 {
		t.Fatalf("%d re_signed entries", found)
	}
}

// TestReanchorCap: a payer carries at most Policy.ReanchorCapPct of its
// deposit into a re-anchor. Above it the leg is settled and a new leg is
// funded.
func TestReanchorCap(t *testing.T) {
	t.Parallel()
	p := Policy{DepositSat: 100_000}
	if got := p.ReanchorCapSat(); got != 10_000 {
		t.Fatalf("default cap %d", got)
	}
	p.ReanchorCapPct = 100
	if got := p.ReanchorCapSat(); got != 100_000 {
		t.Fatalf("lifted cap %d", got)
	}
	p.ReanchorCapPct = 33
	if got := (Policy{DepositSat: 1_000, ReanchorCapPct: 33}).ReanchorCapSat(); got != 330 {
		t.Fatalf("33%% of 1000: %d", got)
	}
	bad := newRig(t, nil)
	bad.pcfg.Policy.ReanchorCapPct = 101
	if _, err := NewPayer(bad.pcfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("a cap above the deposit: %v", err)
	}

	r, w := reRig(t)
	r.pcfg.Policy.ReanchorCapPct = 0 // the default
	r.start()
	var n uint64
	r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 1 })
	pi, qi := r.payer.Info(), r.payee().Info()
	if got := reasons(qi); len(got) != 1 || got[0] != "leg_roll" {
		t.Fatalf("settled by %v", got)
	}
	if countEvents(r.payer, "reanchor_capped", "above the cap of 10000 sat") != 1 || countEvents(r.payer, "reanchor", "") != 0 {
		t.Fatalf("payer events %v", r.payer.Events())
	}
	if w.count() != 2 || pi.Legs[1].ReanchorOf != 0 {
		t.Fatalf("wallet asked %d times, leg 2 %+v", w.count(), pi.Legs[1])
	}
}

// nonceSig is an ECDSA signature of digest with a nonce of the caller's
// choice: a second valid signature of the same digest.
func nonceSig(priv []byte, digest []byte, nonce uint32) []byte {
	var k, d, z, r, s secp.ModNScalar
	k.SetInt(nonce)
	d.SetByteSlice(priv)
	z.SetByteSlice(digest)
	var R secp.JacobianPoint
	secp.ScalarBaseMultNonConst(&k, &R)
	R.ToAffine()
	x := R.X.Bytes()
	r.SetByteSlice(x[:])
	s.Mul2(&r, &d).Add(&z)
	s.Mul(new(secp.ModNScalar).InverseValNonConst(&k))
	if s.IsOverHalfOrder() {
		s.Negate()
	}
	return ecdsa.NewSignature(&r, &s).Serialize()
}

// TestReanchorRefusedStopsSigning: the payee signs its half of the
// settlement a second time and that copy is mined. The payer's refund does
// not cover its output 1. The payer refuses it as the leg's settlement and
// signs nothing more on the leg that rests on it.
func TestReanchorRefusedStopsSigning(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	pc := &pickyChain{Chain: r.client, refuse: isReanchor}
	r.pcfg.Chain = pc
	r.start()
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased })
	r.payer.mu.Lock()
	mine, _ := r.payer.payer.ReanchorTx(1)
	seq := r.payer.snap.Reanchor.Seq
	r.payer.mu.Unlock()
	chunks, err := mine.Inputs[0].UnlockingScript.Chunks()
	if err != nil || len(chunks) != 3 {
		t.Fatalf("unlocking script: %v", err)
	}
	priv, err := keys.LabDeriver("payee").DerivePrivateKey(keys.FundKeyID(r.payer.Channel(), 1), keys.Other(keys.LabKey("payer").PubKey()))
	if err != nil {
		t.Fatal(err)
	}
	digest, err := mine.CalcInputSignatureHash(0, settle.SigHash)
	if err != nil {
		t.Fatal(err)
	}
	u := &script.Script{}
	_ = u.AppendOpcodes(script.Op0)
	_ = u.AppendPushData(chunks[1].Data)
	_ = u.AppendPushData(append(nonceSig(priv.Serialize(), digest, 7), byte(settle.SigHash)))
	other := mine.ShallowClone()
	other.Inputs[0].UnlockingScript = u
	if *other.TxID() == *mine.TxID() {
		t.Fatal("the second signature gave the same txid")
	}
	if _, err := r.chain.SubmitAndMine(other); err != nil {
		t.Fatalf("the re-signed settlement: %v", err)
	}
	body, err := (&channel.LegSettled{Leg: 1, Seq: seq, Txid: *other.TxID()}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	r.payer.mu.Lock()
	// As if the chain had taken the payer's copy first and dropped it.
	r.payer.snap.Reanchor.Broadcast = true
	r.payer.onLegSettledLocked(r.ctx, body)
	refused := r.payer.snap.ReanchorRefused
	before, _ := r.payer.payer.Best()
	r.payer.commitLocked(r.ctx, "test")
	after, _ := r.payer.payer.Best()
	pending := len(r.payer.snap.Pending)
	r.payer.finishLocked()
	r.payer.mu.Unlock()
	if refused != 1 || countEvents(r.payer, "settlement_refused", "") != 1 || countEvents(r.payer, "reanchor_refused", "is not the re-anchor released") != 1 {
		t.Fatalf("refused %d, events %v", refused, r.payer.Events())
	}
	if after != before || pending != 0 {
		t.Fatalf("a commitment (seq %d) was signed on a leg whose coin the payer holds no refund for", after)
	}
	// It outlives a restart.
	r.restart()
	r.payer.mu.Lock()
	r.payer.commitLocked(r.ctx, "test")
	again, _ := r.payer.payer.Best()
	r.payer.mu.Unlock()
	if again != before {
		t.Fatalf("signed seq %d after a restart", again)
	}
}

// TestReanchorWatchedToDepth: the payee follows the settlement it completed
// to the confirmation depth and sends it again meanwhile. If it is still
// not there when the old leg's refund window opens, nothing more is counted
// on the leg it made, until it is.
func TestReanchorWatchedToDepth(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	r.pcfg.Policy.RefundBlocks = 30
	qc := &pickyChain{Chain: r.client, hide: map[string]bool{}}
	r.qcfg.Chain = qc
	r.start()
	q := r.payee()
	// The payee does not see the settlement mined: hide it from the moment
	// the payee has it.
	q.mu.Lock()
	lock1 := q.snap.Legs[1].RefundLockTime
	q.mu.Unlock()
	hook(r.payer, channel.TypeReanchorComplete, func() {
		// The settlement's txid is the payer's record of the re-anchor.
		qc.set(func() { qc.hide[r.payer.snap.Reanchor.Txid] = true })
	})
	var n uint64
	r.run(&n, func() bool { return r.payee().Info().ActiveLeg == 2 })
	q.mu.Lock()
	w := q.snap.ReanchorWatch
	q.mu.Unlock()
	if w == nil || w.Leg != 1 || w.Next != 2 || w.Held || w.LockTime != lock1 {
		t.Fatalf("watch %+v", w)
	}
	// Commitments are taken on leg 2 while the old leg's refund is far.
	r.period(n+1, 2_000_000, 10_000)
	n++
	if pi, qi := r.payer.Info(), r.payee().Info(); pi.BestCum != qi.BestCum {
		t.Fatalf("leg 2 does not serve: payer %d payee %d", pi.BestCum, qi.BestCum)
	}
	first := qc.sent(w.Txid)
	r.wait(FundedResend + time.Second)
	if qc.sent(w.Txid) <= first {
		t.Fatalf("the settlement was not sent again (%d sends)", first)
	}
	// A second re-anchor is not signed on a leg whose own coin is unconfirmed.
	q.mu.Lock()
	q.snap.IntentLeg = 2
	b, _ := (&channel.ReanchorPropose{Leg: 2, Seq: q.payee.Best().Commitment.Seq}).Encode()
	q.onReanchorProposeLocked(r.ctx, b)
	reOpen := q.snap.Reanchor != nil
	q.snap.IntentLeg = 0
	q.mu.Unlock()
	if reOpen || countEvents(q, "reanchor_refused", "not on chain to depth yet") != 1 {
		t.Fatalf("a re-anchor of leg 2 was signed: %v", q.Events())
	}
	// The old leg's refund window opens.
	for r.chain.Height()+2 < lock1 {
		_ = r.chain.MineEmpty(1)
	}
	held := r.payee().Info().BestCum
	r.period(n+1, 2_000_000, 10_000)
	n++
	q.mu.Lock()
	isHeld := q.snap.ReanchorWatch != nil && q.snap.ReanchorWatch.Held
	q.mu.Unlock()
	pi, qi := r.payer.Info(), r.payee().Info()
	if !isHeld || countEvents(q, "reanchor_unmined", "") != 1 || qi.BestCum != held || pi.Results["leg_refund_window"] == 0 {
		t.Fatalf("held %v, payee best %d (was %d), payer results %v, events %v", isHeld, qi.BestCum, held, pi.Results, q.Events())
	}
	// The settlement shows: the leg counts again.
	qc.set(func() { qc.hide = map[string]bool{} })
	r.step()
	r.run(&n, func() bool { return r.payee().Info().BestCum > held })
	q.mu.Lock()
	gone := q.snap.ReanchorWatch == nil
	q.mu.Unlock()
	pi, qi = r.payer.Info(), r.payee().Info()
	if !gone || qi.BestCum <= held || pi.BestCum != qi.BestCum || countEvents(q, "reanchor", "counts again") != 1 {
		t.Fatalf("after the settlement showed: watch gone %v, payer %d payee %d (held at %d)", gone, pi.BestCum, qi.BestCum, held)
	}
}

// TestReanchorOnFileFirst: no re-anchor message leaves, and no settlement
// is broadcast, while the state it speaks for is not on file.
func TestReanchorOnFileFirst(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	lockDir := func(t *testing.T, dir string) func() {
		t.Helper()
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
		return func() { _ = os.Chmod(dir, 0o500) }
	}
	t.Run("the payer's proposal", func(t *testing.T) {
		r, _ := reRig(t)
		r.start()
		hook(r.payee(), channel.TypeSettleIntent, lockDir(t, r.dir))
		sent := hook(r.payer, channel.TypeReanchorPropose, nil)
		var n uint64
		r.run(&n, func() bool { return r.payer.Info().Reanchor == reProposed })
		if !r.payer.Info().SaveFailing || r.count(sent, r.payer) != 0 || r.payee().Info().Reanchor != "" {
			t.Fatalf("proposal sent %d times while it was not on file", r.count(sent, r.payer))
		}
		_ = os.Chmod(r.dir, 0o700)
		r.step()
		if r.count(sent, r.payer) == 0 || len(r.payee().Info().Settlements) != 1 {
			t.Fatalf("after the save: sent %d, payee %+v", r.count(sent, r.payer), r.payee().Info())
		}
	})
	t.Run("the payee's signature on the settlement", func(t *testing.T) {
		r, _ := reRig(t)
		r.start()
		dir := filepath.Join(r.dir, "payee")
		hook(r.payer, channel.TypeReanchorPropose, lockDir(t, dir))
		sent := hook(r.payee(), channel.TypeReanchorSigned, nil)
		var n uint64
		r.run(&n, func() bool { return r.payee().Info().Reanchor == reSigned })
		r.step()
		if got := r.count(sent, r.payee()); got != 0 || !r.payee().Info().SaveFailing || r.payer.Info().Reanchor != reProposed {
			t.Fatalf("signature sent %d times while it was not on file (failing %v, payer %q)", got, r.payee().Info().SaveFailing, r.payer.Info().Reanchor)
		}
		r.payer.mu.Lock()
		r.payer.sendHook = nil
		r.payer.mu.Unlock()
		_ = os.Chmod(dir, 0o700)
		for i := 0; i < 4 && len(r.payee().Info().Settlements) == 0; i++ {
			r.wait(time.Second)
		}
		if r.count(sent, r.payee()) == 0 || len(r.payee().Info().Settlements) != 1 || r.payee().Info().ActiveLeg != 2 {
			t.Fatalf("after the save: sent %d, payee %+v", r.count(sent, r.payee()), r.payee().Info())
		}
	})
	t.Run("the payer's broadcast", func(t *testing.T) {
		r, _ := reRig(t)
		pc := &pickyChain{Chain: r.client, refuse: isReanchor}
		r.pcfg.Chain = pc
		r.start()
		var n uint64
		r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased })
		r.payer.mu.Lock()
		txid := r.payer.snap.Reanchor.Txid
		r.payer.mu.Unlock()
		// The chain would take the settlement now, and the payer cannot save.
		tried := pc.sent(txid)
		lockDir(t, r.dir)()
		pc.set(func() { pc.refuse = nil })
		r.payer.Step(r.ctx)
		r.payer.Step(r.ctx)
		if got := pc.sent(txid) - tried; got != 0 || !r.payer.Info().SaveFailing {
			t.Fatalf("the payer broadcast the settlement %d times while its state was not on file (failing %v)", got, r.payer.Info().SaveFailing)
		}
		if st := r.chain.TxStatus(*txHash(t, txid)); st.Known {
			t.Fatal("the settlement reached the chain")
		}
		_ = os.Chmod(r.dir, 0o700)
		r.step()
		if pc.sent(txid) == tried || len(r.payee().Info().Settlements) != 1 || r.payer.Info().ActiveLeg != 2 {
			t.Fatalf("after the save: sent %d, payer %+v", pc.sent(txid)-tried, r.payer.Info())
		}
	})
	t.Run("the payee's refund counter-signature", func(t *testing.T) {
		r, _ := reRig(t)
		r.start()
		dir := filepath.Join(r.dir, "payee")
		lock := lockDir(t, dir)
		// The payee's signature on the settlement is on file; the next
		// thing it is asked for is the refund of output 1.
		hook(r.payee(), channel.TypeReanchorSigned, lock)
		sent := hook(r.payee(), channel.TypeOpenAck, nil)
		before := r.count(sent, r.payee())
		var n uint64
		r.run(&n, func() bool { return r.payer.Info().Reanchor == reSigned })
		r.step()
		if got := r.count(sent, r.payee()) - before; got != 0 || !r.payee().Info().SaveFailing || r.payer.Info().Reanchor != reSigned {
			t.Fatalf("counter-signature sent %d times while it was not on file", got)
		}
		_ = os.Chmod(dir, 0o700)
		r.step()
		if r.count(sent, r.payee())-before == 0 || len(r.payee().Info().Settlements) != 1 || r.payee().Info().ActiveLeg != 2 {
			t.Fatalf("after the save: payee %+v", r.payee().Info())
		}
	})
	t.Run("the payee's broadcast", func(t *testing.T) {
		r, _ := reRig(t)
		qc := &pickyChain{Chain: r.client}
		r.qcfg.Chain = qc
		r.start()
		dir := filepath.Join(r.dir, "payee")
		// The counter-signature is on file and sent; the release that
		// follows finds the payee unable to save.
		hook(r.payee(), channel.TypeOpenAck, lockDir(t, dir))
		// Leg 1's own counter-signature is long sent: arm on the re-anchor.
		_ = os.Chmod(dir, 0o700)
		var n uint64
		r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased || len(r.payer.Info().Settlements) > 0 })
		r.step()
		r.payer.mu.Lock()
		txid := r.payer.snap.Legs[2].FundingTxid
		r.payer.mu.Unlock()
		if !r.payee().Info().SaveFailing || qc.sent(txid) != 0 {
			t.Fatalf("the payee broadcast the settlement %d times while it was not on file (failing %v)", qc.sent(txid), r.payee().Info().SaveFailing)
		}
		_ = os.Chmod(dir, 0o700)
		r.step()
		qi := r.payee().Info()
		if qc.sent(txid) == 0 || len(qi.Settlements) != 1 || qi.Settlements[0].Txid != txid || qi.Pending {
			t.Fatalf("after the save: sent %d, payee %+v", qc.sent(txid), qi)
		}
	})
}

// TestReanchorGivenUpAtRefundWindow: a payee that signed a re-anchor and
// sees the leg reach its refund window does not wait out the timer: it
// settles with the commitment it holds while that can still be mined first.
func TestReanchorGivenUpAtRefundWindow(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	r.pcfg.Policy.RefundBlocks = 30
	r.start()
	drop(r.payee(), channel.TypeReanchorSigned)
	var n uint64
	r.run(&n, func() bool { return r.payee().Info().Reanchor == reSigned })
	q := r.payee()
	q.mu.Lock()
	lock1 := q.snap.Legs[1].RefundLockTime
	q.mu.Unlock()
	for r.chain.Height()+3 < lock1 {
		_ = r.chain.MineEmpty(1)
	}
	r.sv.Step(r.ctx)
	r.quiesce()
	if qi := r.payee().Info(); qi.Reanchor != reSigned {
		t.Fatalf("given up %d blocks before the window: %v", lock1-r.chain.Height(), q.Events())
	}
	_ = r.chain.MineEmpty(1)
	r.sv.Step(r.ctx)
	r.quiesce()
	qi := r.payee().Info()
	if qi.Reanchor != "" || len(qi.Settlements) != 1 || qi.Settlements[0].Reason != "reanchor_abandoned" || countEvents(q, "reanchor_abandoned", "reached its refund window") != 1 {
		t.Fatalf("payee %+v events %v", qi, q.Events())
	}
}

// TestReanchoredLegRefunded: a released re-anchor the chain never takes
// leaves the deposit in the old leg, and the payer takes it back with that
// leg's refund at its lock time.
func TestReanchoredLegRefunded(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	r.pcfg.Policy.RefundBlocks = 30
	pc := &pickyChain{Chain: r.client, refuse: isReanchor}
	r.pcfg.Chain = pc
	r.start()
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased })
	// The payee says nothing more.
	r.link.Close()
	pi := r.payer.Info()
	if pi.Legs[0].State != "reanchored" {
		t.Fatalf("leg 1 %+v", pi.Legs[0])
	}
	for r.chain.Height() < pi.Legs[0].RefundLockTime {
		_ = r.chain.MineEmpty(1)
	}
	r.payer.Step(r.ctx)
	pi = r.payer.Info()
	if pi.Legs[0].State != "refunded" || pi.Legs[0].RefundTxid == "" {
		t.Fatalf("leg 1 after its lock time: %+v, events %v", pi.Legs[0], r.payer.Events())
	}
	id, _ := chainhash.NewHashFromHex(pi.Legs[0].RefundTxid)
	if st := r.chain.TxStatus(*id); !st.Known {
		t.Fatalf("refund %s is not on chain", id)
	}
}

// TestReanchorBroadcastEarly: a payer can broadcast the settlement from the
// moment it holds the payee's signature, before it has any refund of output
// 2. The payee's own settlement of the leg is then a double spend. The
// payee finds the spender, sees that it pays this side exactly what its
// commitment pays, and records it as the leg's settlement; nothing waits
// for the chain for good.
func TestReanchorBroadcastEarly(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	r.start()
	drop(r.payer, channel.TypeOpen)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reSigned })
	held := r.payee().Info()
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
	r.clock.Set(r.clock.Now().Add(31 * time.Second))
	r.sv.Step(r.ctx)
	r.sv.Step(r.ctx)
	q := r.payee()
	qi := q.Info()
	if len(qi.Settlements) != 1 || qi.Settlements[0].Txid != tx.TxID().String() || qi.Settlements[0].Reason != "reanchor_by_payer" || qi.Pending {
		t.Fatalf("payee %+v events %v", qi, q.Events())
	}
	// The re-anchor pays the settled floor (R308), not the commitment held.
	if s := qi.Settlements[0]; s.Cumulative != tx.Outputs[0].Satoshis || s.Cumulative >= held.BestCum || s.Seq != held.BestSeq || s.Out0Sat != tx.Outputs[0].Satoshis || len(qi.Credits) != 0 {
		t.Fatalf("settlement %+v, held seq %d cum %d", s, held.BestSeq, held.BestCum)
	}
	// The refund of its output 1 was never counter-signed, and is not now.
	if qi.ActiveLeg != 0 || len(qi.Legs) != 1 || qi.Reanchor != "" {
		t.Fatalf("payee after: %+v", qi)
	}
}

// TestClaimReanchorOnChain: a claim made while a re-anchor is signed looks
// at the chain first. The payer broadcast the settlement, so the leg is
// settled by it, and the claim is of the leg it made.
func TestClaimReanchorOnChain(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	r.start()
	drop(r.payer, channel.TypeReanchorComplete)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased })
	qi := r.payee().Info()
	if qi.Reanchor != reSigned {
		t.Fatalf("payee %+v", qi)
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
	if err != nil || cl.Leg != 2 || !cl.Open || cl.Settlement != nil || cl.Waiting {
		t.Fatalf("claim %+v, %v", cl, err)
	}
	i := q.Info()
	if len(i.Settlements) != 1 || i.Settlements[0].Reason != "reanchor" || i.Settlements[0].Leg != 1 || i.Settlements[0].Cumulative >= qi.BestCum || i.Settlements[0].Cumulative != i.Legs[1].Base || i.Pending {
		t.Fatalf("payee after the claim: %+v", i)
	}
	if countEvents(q, "reanchor", "found on chain") != 1 {
		t.Fatalf("events %v", q.Events())
	}
}

// TestReanchorRaceWithRelease: the payee's wait runs out while the payer's
// broadcast of the settlement is with the chain and the payee's chain view
// does not show it yet. The payee does not decide by its clock: it offers
// the chain its commitment, which the chain refuses, keeps the re-anchor on
// its books, and completes it once the view shows the spender. Both sides
// end on the re-anchored leg.
func TestReanchorRaceWithRelease(t *testing.T) {
	t.Parallel()
	r, w := reRig(t)
	qc := &pickyChain{Chain: r.client, blind: true}
	r.qcfg.Chain = qc
	r.start()
	drop(r.payer, channel.TypeReanchorComplete)
	var n uint64
	r.run(&n, func() bool { return r.payer.Info().Reanchor == reReleased })
	r.wait(31 * time.Second)
	r.step()
	q := r.payee()
	qi := q.Info()
	if qi.Reanchor != reSigned || len(qi.Settlements) != 0 || qi.ActiveLeg != 1 || len(qi.Legs) != 2 {
		t.Fatalf("payee gave the re-anchor up on its clock: %+v events %v", qi, q.Events())
	}
	if countEvents(q, "error", "the chain did not take the commitment held") != 1 || countEvents(q, "reanchor_abandoned", "") != 0 {
		t.Fatalf("payee events %v", q.Events())
	}
	qc.set(func() { qc.blind = false })
	r.step()
	pi, qi := r.payer.Info(), r.payee().Info()
	if got := reasons(qi); len(got) != 1 || got[0] != "reanchor" || qi.ActiveLeg != 2 || pi.ActiveLeg != 2 || qi.Reanchor != "" {
		t.Fatalf("payee settlements %v, payer %+v payee %+v", got, pi, qi)
	}
	if w.count() != 1 {
		t.Fatalf("the wallet was asked %d times", w.count())
	}
	drop(r.payer)
	r.period(n+1, 2_000_000, 10_000)
	if pi, qi := r.payer.Info(), r.payee().Info(); pi.BestCum != qi.BestCum || qi.Gate.Action != "funded" {
		t.Fatalf("after: payer best %d payee best %d gate %+v", pi.BestCum, qi.BestCum, qi.Gate)
	}
}
