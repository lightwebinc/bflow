package station

import (
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// An owed return the chain does not mine (R308 re-review): bumped once by
// a child from its change; past maxReturnWaitBlocks it no longer defers
// the next leg, and mined after that leg opened it is late: no net moves,
// on either side. A payer holding commitments for a return keeps it past
// the bound; a payee wallet hold is cleared by the operator.

// stuckReturn sets the payee's owed return of leg 2 sent and not mined:
// the payer gone, nothing mined on broadcast, the payer's next coin minted
// already. It returns the period reached, the leg's net, what is owed, and
// a hold that evicts the return (and its bump) before each block.
func (r *rig) stuckReturn() (n, before, owed uint64, hold func()) {
	r.t.Helper()
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	n, before, owed = r.owedLater(fl)
	r.stockPayer()
	r.qcfg.Policy.MineOnBroadcast, r.pcfg.Policy.MineOnBroadcast = false, false
	q := r.payee()
	q.mu.Lock()
	q.cfg.Policy.MineOnBroadcast = false
	q.mu.Unlock()
	fl.on.Store(false)
	q.Step(r.ctx)
	o := q.Info().OwedReturns
	if len(o) != 1 || !o[0].Sent || o[0].Announced || o[0].ChangeSat == 0 {
		r.t.Fatalf("owed %+v, events %v", o, q.Events())
	}
	hold = func() {
		for _, o := range r.payee().Info().OwedReturns {
			var ids []string
			if o.Bump != nil && o.Bump.Txid != "" {
				ids = append(ids, o.Bump.Txid) // the child first
			}
			for _, s := range append(ids, o.Txid) {
				id, _ := chainhash.NewHashFromHex(s)
				_ = r.chain.Evict(*id)
			}
		}
	}
	return n, before, owed, hold
}

// bumped steps the payee block by block, the return held back, until it
// is bumped (owedBumpBlocks after it went to the chain), and checks the
// child: it spends the return's change to the payee's bump key and raises
// the pair's fee rate to the cap.
func (r *rig) bumped(hold func()) OwedReturn {
	r.t.Helper()
	q := r.payee()
	for i := 0; i < owedBumpBlocks; i++ {
		if o := q.Info().OwedReturns[0]; o.Bump != nil {
			r.t.Fatalf("bumped after %d blocks: %+v", i, o)
		}
		hold()
		r.mine()
		q.Step(r.ctx)
	}
	o := q.Info().OwedReturns[0]
	if o.Bump == nil || o.Bump.Dropped || o.Bump.Txid == "" || o.Bump.Sat+o.Bump.FeeSat != o.ChangeSat || !hasEvent(q.Events(), "credit_return_bumped", o.Bump.Txid) {
		r.t.Fatalf("not bumped: %+v, events %v", o, q.Events())
	}
	praw, _ := hex.DecodeString(o.Raw)
	craw, _ := hex.DecodeString(o.Bump.Raw)
	child, err := transaction.NewTransactionFromBytes(craw)
	if err != nil {
		r.t.Fatal(err)
	}
	in := child.Inputs[0]
	if len(child.Inputs) != 1 || in.SourceTXID.String() != o.Txid || in.SourceTxOutIndex != 1 || len(child.Outputs) != 1 {
		r.t.Fatalf("the child does not spend the return's change: %+v", child)
	}
	pub, _ := r.qcfg.Deriver.DerivePublicKey(keys.CreditOwedBumpKeyID(r.payee().ch, o.Leg, o.N), keys.Other(keys.LabKey("payer").PubKey()), true)
	if lock, _ := settle.P2PKH(pub); string(*child.Outputs[0].LockingScript) != string(*lock) {
		r.t.Fatal("the child does not pay the payee's bump key")
	}
	if size := uint64(len(praw) + len(craw)); (o.FeeSat+o.Bump.FeeSat)*1000 < channel.MaxCreditFeePerKB*size {
		r.t.Fatalf("the pair pays %d sat for %d bytes: below %d sat/kB", o.FeeSat+o.Bump.FeeSat, size, channel.MaxCreditFeePerKB)
	}
	if st := r.chain.TxStatus(*child.TxID()); !st.Known {
		r.t.Fatal("the child is not with the chain")
	}
	return o
}

// A return not mined is bumped once from its change; then mined, it is
// announced, the child is mined, and its output 0 is the payee's change
// (the sweep's credit ref, nothing held). The payer verifies the return.
func TestOwedReturnBumpedThenMined(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	_, before, owed, hold := r.stuckReturn()
	o := r.bumped(hold)
	q := r.payee()
	for i := 0; i < 3; i++ {
		hold()
		r.mine()
		q.Step(r.ctx)
	}
	if b := q.Info().OwedReturns[0].Bump; b.Txid != o.Bump.Txid {
		t.Fatalf("bumped twice: %+v", b)
	}
	for i := 0; i < 3; i++ {
		r.mine()
		q.Step(r.ctx)
	}
	got := q.Info().OwedReturns[0]
	if !got.Announced || got.Late || got.Bump == nil || !got.Bump.Mined || q.Info().Credits[0].OwedSat != 0 {
		t.Fatalf("owed %+v, events %v", got, q.Events())
	}
	net := before - owed
	if core, state := r.coreNet(); core != net || state != net {
		t.Fatalf("net %d (state %d), want %d", core, state, net)
	}
	r.restart()
	for i := 0; i < 4; i++ {
		r.step()
		r.mine()
	}
	r.netsAgree(net)
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ref := range refs {
		if ref.Txid == o.Txid && ref.Vout == 1 {
			t.Fatalf("the bumped return's output 1 is listed: %+v", ref)
		}
		if ref.Txid == o.Bump.Txid {
			found = ref.Vout == 0 && ref.Kind == "credit" && ref.Sat == o.Bump.Sat && ref.Held == "" && ref.KeyID == keys.CreditOwedBumpKeyID(r.payee().ch, 2, 1)
		}
	}
	if !found {
		t.Fatalf("the child's change is not the sweep's: %+v", refs)
	}
	if rep := r.audit(r.payeeState()); !rep.OK() {
		t.Fatalf("audit %+v", rep)
	}
	r.replayAgree()
}

// A return never mined, even bumped: until maxReturnWaitBlocks after it
// went to the chain the payer's CHANNEL_OPEN of leg 3 waits (its refund
// lock time far enough out) and no write-off is taken; then it lapses,
// leg 3 opens on the old base and holds commitments, and the credit is
// written off. Mined at last, the return is late (lateAfterLeg3).
func TestOwedReturnLapsedThenMinedLate(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, before, owed, hold := r.stuckReturn()
	o := r.bumped(hold)
	q := r.payee()
	if _, err := q.WriteOffOwed(2, "test"); !errors.Is(err, ErrPolicy) {
		t.Fatalf("written off with a return on its way: %v", err)
	}
	// The payer is back, its next refund lock time far out: leg 3 waits
	// for the whole bound.
	r.pcfg.Policy.RefundBlocks = 3 * maxReturnWaitBlocks
	r.restart()
	last := o.SentHeight + maxReturnWaitBlocks - 1
	for {
		tip, _ := r.client.CurrentHeight(r.ctx)
		if tip >= last {
			break
		}
		hold()
		r.mineN(int(min(10, last-tip)))
		r.step()
	}
	q = r.payee()
	if qi := q.Info(); len(qi.Legs) != 2 || qi.OwedReturns[0].Lapsed || !hasEvent(q.Events(), "open_deferred", "owed credit return of leg 2") {
		t.Fatalf("one block short of the bound: legs %+v, owed %+v", qi.Legs, qi.OwedReturns)
	}
	if _, err := q.WriteOffOwed(2, "test"); !errors.Is(err, ErrPolicy) {
		t.Fatalf("written off one block short of the bound: %v", err)
	}
	hold()
	r.mine()
	r.step()
	r.step()
	q = r.payee()
	qi := q.Info()
	if got := qi.OwedReturns[0]; !got.Lapsed || got.Announced || !hasEvent(q.Events(), "credit_return_lapsed", o.Txid) {
		t.Fatalf("not lapsed: %+v", got)
	}
	if len(qi.Legs) < 3 || qi.Legs[2].Base != before {
		t.Fatalf("leg 3 not opened on the old base %d after the lapse: %+v", before, qi.Legs)
	}
	if sat, err := q.WriteOffOwed(2, "test: never mined"); err != nil || sat != owed {
		t.Fatalf("write-off after the lapse: %d, %v", sat, err)
	}
	r.lateAfterLeg3(n, before, o, hold)
	r.closeLessLate(o)
}

// A return not mined while the payer's CHANNEL_OPEN of leg 3 waits: once
// the open's refund lock time nears the tip it is counter-signed (on the
// old base), before the return lapses, so the payer is never left with an
// open nobody can take. Mined later, the return is late (lateAfterLeg3).
func TestOwedReturnOpenNotLeftToGoStale(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, before, _, hold := r.stuckReturn()
	o := r.payee().Info().OwedReturns[0]
	r.pcfg.Policy.RefundBlocks = 30
	r.restart()
	r.step()
	q := r.payee()
	if !hasEvent(q.Events(), "open_deferred", "owed credit return of leg 2") {
		t.Fatalf("leg 3 not deferred: %+v", q.Info().Legs)
	}
	for i := 0; i < 40 && !hasEvent(r.payee().Events(), "open_undeferred", ""); i++ {
		hold()
		r.mine()
		r.step()
	}
	q = r.payee()
	qi := q.Info()
	if !hasEvent(q.Events(), "open_undeferred", "") || qi.OwedReturns[0].Lapsed || qi.OwedReturns[0].Announced || len(qi.Legs) < 3 || qi.Legs[2].Base != before {
		t.Fatalf("legs %+v, owed %+v, events %v", qi.Legs, qi.OwedReturns, q.Events())
	}
	if _, err := q.WriteOffOwed(2, "test"); !errors.Is(err, ErrPolicy) {
		t.Fatalf("written off before the lapse: %v", err)
	}
	r.lateAfterLeg3(n, before, o, hold)
	// Leg 3, opened near its refund lock time, is short: the channel goes
	// on to leg 4.
	r.restart()
	for k := n + 7; k < n+20 && r.payer.Info().ActiveLeg < 4; k++ {
		r.period(k, 2_000_000, 10_000)
		r.mine()
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	bad := channel.Reason(channel.ErrSignature)
	if pi.ActiveLeg < 4 || qi.Results[bad] != 0 || pi.Results[bad] != 0 {
		t.Fatalf("payer %+v; payee results %v", pi, qi.Results)
	}
	r.closeLessLate(o)
}

// lateAfterLeg3 runs leg 3, opened on the old base with the owed return o
// of leg 2 not mined, until it holds commitments; then lets the return be
// mined. It is late: neither side moves its net, a write-off is taken
// back, no commitment is refused, the journals replay, the agent moves
// nothing, and the audit has no finding. The next credit due takes it off
// (closeLessLate).
func (r *rig) lateAfterLeg3(n, before uint64, o OwedReturn, hold func()) {
	t := r.t
	t.Helper()
	for i := 0; i < 3; i++ {
		r.step()
		hold()
		r.mine()
	}
	for k := n + 1; k < n+4; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	qi, pi := r.payee().Info(), r.payer.Info()
	if len(qi.Legs) < 3 || qi.Legs[2].Base != before || qi.Legs[2].State != "funded" || !r.payer.payer.SignedOn(3) {
		t.Fatalf("leg 3 not funded on the old base %d with commitments: payee %+v, payer %+v; events %v", before, qi.Legs, pi.Legs, r.payee().Events())
	}
	if qi.OwedReturns[0].Announced {
		t.Fatal("announced while held back")
	}
	// Mined at last: late.
	for i := 0; i < 2; i++ {
		r.mine()
		r.step()
	}
	q := r.payee()
	qi = q.Info()
	got := qi.OwedReturns[0]
	if !got.Announced || !got.Late || qi.Credits[0].OwedSat != 0 || qi.Credits[0].UnreturnedSat != 0 || !hasEvent(q.Events(), "credit_returned_late", o.Txid) {
		t.Fatalf("owed %+v, credits %+v, events %v", got, qi.Credits, q.Events())
	}
	r.netsAgree(before)
	pi = r.payer.Info()
	seen := false
	for _, c := range pi.Credits {
		seen = seen || (c.Txid == o.Txid && c.RefundSat == o.RefundSat)
	}
	if !seen || pi.Legs[1].BaseAfter != before || pi.Legs[2].Base != before || pi.Results["credit_return_refused"] != 0 || !hasEvent(r.payer.Events(), "credit_returned_late", "") {
		t.Fatalf("payer credits %+v, legs %+v, results %v", pi.Credits, pi.Legs, pi.Results)
	}
	for k := n + 4; k < n+7; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	qi, pi = r.payee().Info(), r.payer.Info()
	bad := channel.Reason(channel.ErrSignature)
	if qi.Results[bad] != 0 || pi.Results[bad] != 0 {
		t.Fatalf("commitments refused: payee %v, payer %v", qi.Results, pi.Results)
	}
	r.netsAgree(before)
	r.replayAgree()

	q = r.payee()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &fakeTee{recs: q.Tee(0, 0).Records}, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	if got, ok := ag.payee.Net(2); !ok || got != before || ag.Info().Refused["credit_returned"] != 0 {
		t.Fatalf("agent leg 2 ends at %d (%v), want %d; refused %v", got, ok, before, ag.Info().Refused)
	}
	r.mine() // what was sent since is mined
	r.payee().Step(r.ctx)
	if rep := r.audit(r.payeeState()); !rep.OK() {
		t.Fatalf("audit %+v", rep)
	}
}

// A CREDIT_RETURNED the payer's chain does not prove is dropped after
// maxReturnWaitBlocks, unless it holds the payer's commitments (its leg's
// next leg is there and unsigned): that one is kept and asked for. A late
// one holds nothing and is dropped.
func TestPendingReturnHeldPastTheBound(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.rolled(true) // leg 2 funded, nothing signed on it
	p := r.payer
	body := func(late bool, b byte) []byte {
		var id chainhash.Hash
		id[0] = b
		raw, err := (&channel.CreditReturned{Leg: 1, N: 1, RefundTxid: id, RefundSat: 100, Late: late}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	holds, free := body(false, 1), body(true, 2)
	p.mu.Lock()
	p.onCreditReturnedLocked(r.ctx, holds)
	p.onCreditReturnedLocked(r.ctx, free)
	ok := len(p.snap.PendingReturned) == 2 && p.holdsLocked(holds) && !p.holdsLocked(free) && p.returnHoldsLocked()
	p.mu.Unlock()
	if !ok {
		t.Fatal("hold rule")
	}
	r.mineN(maxReturnWaitBlocks + 1)
	p.mu.Lock()
	p.stepReturnedLocked(r.ctx)
	var kept []string
	for _, e := range p.snap.PendingReturned {
		kept = append(kept, string(e.Body))
	}
	p.mu.Unlock()
	if len(kept) != 1 || kept[0] != string(holds) {
		t.Fatalf("kept %q", kept)
	}
}

// A payee wallet hold (a payment that may exist) stops the owed return's
// wallet asks across restarts; the payee server clears it by its key id
// only, and refuses a key id no channel holds; cleared, the wallet funds
// the return.
func TestPayeeWalletHoldCleared(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	lab := &LabWallet{D: r.qcfg.Deriver, F: r.pcfg.Wallet.(*LabWallet).F}
	w := &recWallet{Wallet: lab, fail: errors.New("connection reset by peer (injected)")}
	var ev events
	r.qcfg.Wallet, r.qcfg.Log = w, ev.log
	r.start()
	r.rolled(true)
	r.sweepRoll()
	r.link.Close()
	r.mineUntil(2)
	for i := 0; i < 3; i++ {
		r.payee().Step(r.ctx)
		r.mine()
	}
	if w.calls != 1 || w.rec.Hold == nil || len(r.payee().Info().OwedReturns) != 0 {
		t.Fatalf("asked %d times, record %+v, owed %+v", w.calls, w.rec, r.payee().Info().OwedReturns)
	}
	r.sv.Close()
	w2 := &recWallet{Wallet: lab}
	r.qcfg.Wallet = w2
	r.payeeOnly()
	for i := 0; i < 3; i++ {
		r.payee().Step(r.ctx)
	}
	if w2.calls != 0 || w2.rec.Hold == nil || ev.count("payee wallet_held") == 0 {
		t.Fatalf("restart with a hold: asked %d times, record %+v", w2.calls, w2.rec)
	}
	r.sv.Close()
	r.qcfg.ClearWalletHold = "k2"
	if _, err := NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "payee")); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "k2") {
		t.Fatalf("clearing a hold no channel holds: %v", err)
	}
	w3 := &recWallet{Wallet: lab}
	r.qcfg.Wallet, r.qcfg.ClearWalletHold = w3, "k1"
	r.payeeOnly()
	if w3.rec.Hold != nil || ev.count("payee wallet_hold_cleared") != 1 {
		t.Fatalf("not cleared: %+v", w3.rec)
	}
	q := r.payee()
	for i := 0; i < 4; i++ {
		q.Step(r.ctx)
		r.mine()
	}
	qi := q.Info()
	if w3.calls != 1 || len(qi.OwedReturns) != 1 || !qi.OwedReturns[0].Announced || qi.Credits[0].OwedSat != 0 {
		t.Fatalf("after the clear: asked %d times, owed %+v, credits %+v, events %v", w3.calls, qi.OwedReturns, qi.Credits, q.Events())
	}
	// The flag left on: no hold on file any more, refused.
	r.sv.Close()
	if _, err := NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "payee")); !errors.Is(err, ErrConfig) {
		t.Fatalf("clearing again: %v", err)
	}
}

// payeeOnly starts the payee server again with no payer connecting.
func (r *rig) payeeOnly() {
	r.t.Helper()
	var err error
	if r.sv, err = NewServer(r.ctx, r.qcfg, filepath.Join(r.dir, "payee")); err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(r.sv.Close)
}

// mineN mines n blocks (the lab chain mines at most 100 a call).
func (r *rig) mineN(n int) {
	r.t.Helper()
	for n > 0 {
		k := min(n, 100)
		if _, err := r.client.Mine(r.ctx, k); err != nil {
			r.t.Fatal(err)
		}
		n -= k
	}
}

// closeLessLate closes the channel after the late owed return o: the
// cumulative still counts o and the payer has it back, so the close settles
// at the floor plus o (its credit due that much less, or its cumulative
// that much more) and the payer pays exactly the floor in all: o is not
// returned twice, and there is no credit_short. The audit has no finding;
// the journals replay.
func (r *rig) closeLessLate(o OwedReturn) {
	t := r.t
	t.Helper()
	r.restart()
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		r.step()
		r.mine()
	}
	for i := 0; i < 3; i++ {
		r.step()
		r.mine()
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if !pi.Closed || !qi.Closed {
		t.Fatalf("not closed: payer %v, payee %v", pi.Closed, qi.Closed)
	}
	if qi.LateSat != o.RefundSat || pi.LateSat != o.RefundSat {
		t.Fatalf("late %d: payee %d, payer %d", o.RefundSat, qi.LateSat, pi.LateSat)
	}
	if pi.Results["credit_short"] != 0 || !hasEvent(r.payee().Events(), "credit", "late owed returns taken off") {
		t.Fatalf("payer results %v", pi.Results)
	}
	if st := qi.Settlements[len(qi.Settlements)-1]; st.Seq != settle.SeqClose || st.Cumulative < qi.Floor+o.RefundSat {
		t.Fatalf("the close at %d does not pay the floor %d plus the late return %d", st.Cumulative, qi.Floor, o.RefundSat)
	}
	// The floor in all; a zero-owed close (nothing owed above its leg's
	// base) adds its 21 sat token (R277).
	want := qi.Floor
	if st := qi.Settlements[len(qi.Settlements)-1]; st.Out0Sat == channel.CloseTokenSat {
		want += channel.CloseTokenSat
	}
	rep := r.audit(r.payeeState())
	if !rep.OK() || rep.FloorSat != qi.Floor || rep.PaidSat != want {
		t.Fatalf("audit: paid %d, want %d (floor %d), returned %d; %+v", rep.PaidSat, want, rep.FloorSat, rep.ReturnedSat, rep)
	}
	r.replayAgree()
}
