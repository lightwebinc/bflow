package station

import (
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// An owed return the chain does not mine: bumped once by
// a child from its change; past maxReturnWaitBlocks the operator may write
// it off. No next leg opens until it is mined or dead. In a state file of an
// earlier version one may have (leg3OnOldBase): the return, mined then, is
// late: no net moves, on either side. A payer holding commitments for a return keeps it past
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
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() {
		t.Fatalf("audit %+v", rep)
	}
	r.replayAgree()
}

// leg3OnOldBase leaves the payee as an earlier version did: leg 3
// counter-signed and funded on leg 2's old net while the owed return of leg
// 2 is not mined (this version opens no such leg). The return is off the
// file meanwhile.
func (r *rig) leg3OnOldBase(hold func()) {
	r.t.Helper()
	q := r.payee()
	hold()
	q.mu.Lock()
	owed, credits := q.snap.Owed, append([]CreditRec(nil), q.snap.Credits...)
	q.snap.Owed = nil
	for i := range q.snap.Credits {
		q.snap.Credits[i].OwedSat = 0
	}
	q.mu.Unlock()
	for i := 0; i < 60; i++ {
		if li := q.Info().Legs; len(li) > 2 && li[2].State == "funded" {
			break
		}
		r.step()
		r.mine()
	}
	q.mu.Lock()
	q.snap.Owed, q.snap.Credits = owed, credits
	q.mu.Unlock()
}

// A return never mined, even bumped: the payer's CHANNEL_OPEN of leg 3
// waits, before and after it lapses maxReturnWaitBlocks after it went to the
// chain, and no write-off is taken before that. With leg 3 open on the old
// base all the same (an earlier version's state) and the credit written off,
// the return is mined at last: it is late (lateAfterLeg3).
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
	if qi := q.Info(); len(qi.Legs) != 2 || qi.OwedReturns[0].Lapsed || !hasEvent(q.Events(), "open_deferred", "a return of credit of leg 2") {
		t.Fatalf("one block short of the bound: legs %+v, owed %+v", qi.Legs, qi.OwedReturns)
	}
	if _, err := q.WriteOffOwed(2, "test"); !errors.Is(err, ErrPolicy) {
		t.Fatalf("written off one block short of the bound: %v", err)
	}
	for i := 0; i < 3; i++ {
		hold()
		r.mine()
		r.step()
	}
	q = r.payee()
	qi := q.Info()
	if got := qi.OwedReturns[0]; !got.Lapsed || got.Announced || !hasEvent(q.Events(), "credit_return_lapsed", o.Txid) {
		t.Fatalf("not lapsed: %+v", got)
	}
	if len(qi.Legs) != 2 {
		t.Fatalf("leg 3 opened with the return not mined: %+v", qi.Legs)
	}
	if sat, err := q.WriteOffOwed(2, "test: never mined"); err != nil || sat != owed {
		t.Fatalf("write-off after the lapse: %d, %v", sat, err)
	}
	r.leg3OnOldBase(hold)
	r.lateAfterLeg3(n, before, o, hold)
	r.closeLessLate(o)
}

// A return not mined while the payer's CHANNEL_OPEN of leg 3 waits: the
// payee never counter-signs it meanwhile, and the payer replaces the open,
// from the same coin, each time its refund lock time comes near. Mined, the
// return moves leg 2's net and leg 3 opens on it; the channel goes on and
// closes, and the payer pays the floor in all.
func TestOpenWaitsForTheReturn(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, before, owed, hold := r.stuckReturn()
	o := r.payee().Info().OwedReturns[0]
	r.pcfg.Policy.RefundBlocks = 30
	r.restart()
	for i := 0; i < 70; i++ {
		hold()
		r.mine()
		r.step()
	}
	q := r.payee()
	if k := countEvents(r.payer, "open_replaced", "leg 3"); k < 2 || len(q.Info().Legs) != 2 || r.payer.Info().Legs[2].State != "opened" {
		t.Fatalf("replaced %d times; payer %+v, payee %+v", k, r.payer.Info().Legs, q.Info().Legs)
	}
	for i := 0; i < 20 && r.payer.Info().ActiveLeg != 3; i++ {
		r.mine()
		r.step()
	}
	qi := q.Info()
	if len(qi.Legs) != 3 || qi.Legs[2].Base != before-o.RefundSat || o.RefundSat != owed || qi.LateSat != 0 {
		t.Fatalf("leg 3 on base %d, want %d; %+v, events %v", qi.Legs[2].Base, before-o.RefundSat, qi.Legs, q.Events())
	}
	for k := n + 1; k < n+4; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	r.closesAtTheFloor()
}

// closesAtTheFloor: closesSettled, and the payer misses no credit.
func (r *rig) closesAtTheFloor() {
	r.t.Helper()
	r.closesSettled()
	if pi := r.payer.Info(); pi.Results["credit_short"] != 0 {
		r.t.Fatalf("credit short: %+v; events %v", pi.Credits, r.payer.Events())
	}
}

// closesSettled closes the channel and checks that the payer paid the
// floor in all (and the token of a zero-owed close), nothing left owed.
func (r *rig) closesSettled() {
	t := r.t
	t.Helper()
	var err error
	for i := 0; i < 400 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		if !r.payer.Info().Closed {
			if e := r.payer.Close(r.ctx, "test"); e != nil {
				err = e
			}
		}
		r.step()
		r.mine()
	}
	for i := 0; i < 20; i++ {
		r.step()
		r.mine()
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if !pi.Closed || !qi.Closed {
		t.Fatalf("not closed: payer %v, payee %v: %v; payer legs %+v, payee legs %+v, credits %+v, returns %+v; payer events %v\npayee events %v", pi.Closed, qi.Closed, err, pi.Legs, qi.Legs, qi.Credits, qi.OwedReturns, r.payer.Events(), r.payee().Events())
	}
	want, most := qi.Floor, qi.Floor
	if st := qi.Settlements[len(qi.Settlements)-1]; st.Out0Sat == channel.CloseTokenSat {
		most += channel.CloseTokenSat // over the leg's base, which may be a little below the floor
	}
	for _, c := range qi.Credits {
		want, most = want+c.DustSat, most+c.DustSat // recorded, not worth an output
	}
	rep := r.audit(r.payeeState())
	if !rep.OK() || rep.PaidSat < want || rep.PaidSat > most {
		t.Fatalf("audit: paid %d, want %d (floor %d), returned %d; %v; credits %+v, returns %+v, late %d; payee events %v", rep.PaidSat, want, qi.Floor, rep.ReturnedSat, rep.Findings, qi.Credits, qi.OwedReturns, qi.LateSat, r.payee().Events())
	}
	var back uint64
	for _, c := range pi.Credits {
		if c.Sent {
			back += c.RefundSat
		}
	}
	if back != rep.ReturnedSat {
		t.Fatalf("the payer has %d sat of credit back, the payee returned %d; %+v; events %v", back, rep.ReturnedSat, pi.Credits, r.payer.Events())
	}
	r.replayAgree()
}

// stockRunning is stockPayer for the running payer: the faucet mines a block
// with each coin, and would mine the return hold keeps back.
func (r *rig) stockRunning(hold func()) {
	r.t.Helper()
	hold()
	r.stockPayer()
	r.payer.mu.Lock()
	r.payer.cfg.Wallet = r.pcfg.Wallet
	r.payer.mu.Unlock()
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
	r.stockRunning(hold)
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
	r.payerClean()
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
	// base) adds its 21 sat token.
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

// lateOnLongLeg runs TestOwedReturnLapsedThenMinedLate's path in short: the
// owed return of leg 2 lapses, leg 3 (a long refund window) is open on the
// old base (leg3OnOldBase), and the return is mined late. The payer is back with one
// period of headroom, less than the return, and holds the late total; the
// channel may have rolled on meanwhile.
func lateOnLongLeg(t *testing.T) (*rig, OwedReturn, uint64) {
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, before, _, hold := r.stuckReturn()
	o := r.payee().Info().OwedReturns[0]
	r.pcfg.Policy.RefundBlocks = 3 * maxReturnWaitBlocks
	r.restart()
	for i := 0; i < 2*maxReturnWaitBlocks && !r.payee().Info().OwedReturns[0].Lapsed; i++ {
		hold()
		r.mineN(10)
		r.step()
	}
	r.leg3OnOldBase(hold)
	r.lateAfterLeg3(n, before, o, hold)
	// One period of headroom: less than the late return.
	r.pcfg.Policy.HeadroomPeriods = 1
	r.restart()
	r.step()
	if pi := r.payer.Info(); pi.LateSat != o.RefundSat {
		t.Fatalf("payer late %d, want %d", pi.LateSat, o.RefundSat)
	}
	return r, o, n + 7
}

// claimAll restores the payee alone and claims until the claim is done.
func (r *rig) claimAll() (*Station, *Claimed) {
	r.t.Helper()
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.StatePath = r.payeeState()
	cfg.Policy.MineOnBroadcast = true
	q, err := Restore(r.ctx, cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	var cl *Claimed
	for i := 0; i < 8; i++ {
		if cl, err = q.Claim(r.ctx); err != nil {
			r.t.Fatal(err)
		}
		if !cl.Waiting {
			break
		}
		r.mine()
	}
	for i := 0; i < 3; i++ {
		r.mine()
		q.Step(r.ctx)
	}
	return q, cl
}

// paysTheFloor: the payee nets the floor exactly (credit and late returns
// given back), and the audit has no finding.
func (r *rig) paysTheFloor(q *Station, o OwedReturn) {
	r.t.Helper()
	qi := q.Info()
	if qi.LateSat != o.RefundSat || !hasEvent(q.Events(), "credit", "late owed returns taken off") {
		r.t.Fatalf("late %d, want %d; events %v", qi.LateSat, o.RefundSat, q.Events())
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.FloorSat != qi.Floor || rep.PaidSat != qi.Floor {
		r.t.Fatalf("audit: paid %d, floor %d (payee %d), returned %d; %+v", rep.PaidSat, rep.FloorSat, qi.Floor, rep.ReturnedSat, rep)
	}
}

// A late return larger than the payer's headroom, then the payee's own
// settlement (a claim): the payer's commitments target floor + late total +
// headroom, so the claim finds one at or above floor + late, and the payee
// nets the floor, not the floor less the late return.
func TestLateReturnThenClaim(t *testing.T) {
	t.Parallel()
	r, o, k := lateOnLongLeg(t)
	// Periods until the payee holds a commitment on its active leg, no next
	// leg opened.
	signed := func() bool {
		qi := r.payee().Info()
		l := int(qi.ActiveLeg)
		return l > 0 && len(qi.Legs) == l && qi.Legs[l-1].State == "funded" && qi.BestCum > qi.Legs[l-1].Base
	}
	for end := k + 8; k < end && !signed(); k++ {
		r.period(k, 2_000_000, 10_000)
	}
	qi := r.payee().Info()
	if !signed() || qi.BestCum < qi.Floor+o.RefundSat {
		t.Fatalf("payee best %d (floor %d, late %d); legs %+v", qi.BestCum, qi.Floor, o.RefundSat, qi.Legs)
	}
	q, cl := r.claimAll()
	if cl.Leg != qi.ActiveLeg || cl.Settlement == nil || cl.Settlement.Cumulative < q.Info().Floor+o.RefundSat {
		t.Fatalf("claim %+v, floor %d, late %d", cl, q.Info().Floor, o.RefundSat)
	}
	r.paysTheFloor(q, o)
}

// The same with a leg ended at seq 0: the payer signs nothing once it opens
// its next leg, the roll carries the leg's credit to the next, which holds
// no commitment; the claim returns the base above floor + late, and the
// payee nets the floor.
func TestLateReturnThenSeqZero(t *testing.T) {
	t.Parallel()
	r, o, k := lateOnLongLeg(t)
	from := r.payee().Info().ActiveLeg
	hook(r.payer, "CHANNEL_OPEN", func() {
		if r.payer.snap.Legs[from+1] != nil { // the next leg's open, not a resend
			r.payer.snap.Withhold = true
		}
	})
	rolled := func() bool {
		qi := r.payee().Info()
		return qi.ActiveLeg > from && r.payer.Info().ActiveLeg == qi.ActiveLeg
	}
	// Periods until the next leg is opened, then no more: the payer pays
	// nothing on the next leg, so no further period may be used.
	for end := k + 12; k < end && r.payer.Info().ActiveLeg == from && len(r.payer.Info().Legs) == int(from); k++ {
		r.period(k, 2_000_000, 10_000)
	}
	for i := 0; i < 12 && !rolled(); i++ {
		r.mine()
		r.step()
	}
	qi := r.payee().Info()
	st := qi.Settlements[len(qi.Settlements)-1]
	if !rolled() || st.Leg != qi.ActiveLeg-1 || st.Reason != "leg_roll" || st.Cumulative < qi.Floor+o.RefundSat || qi.BestCum > qi.Legs[qi.ActiveLeg-1].Base {
		t.Fatalf("roll %+v, floor %d, late %d, best %d; legs %+v", st, qi.Floor, o.RefundSat, qi.BestCum, qi.Legs)
	}
	q, cl := r.claimAll()
	if cl.Leg != qi.ActiveLeg || cl.Settlement != nil {
		t.Fatalf("claim %+v", cl)
	}
	r.paysTheFloor(q, o)
}

// The payer closes before it has verified a late owed return (its chain
// does not serve the return yet): the close pays the floor only, and the
// payee refuses it as not final. Once the payer verifies the return its
// late total has grown past the one the close was signed with, and it
// closes again, no new period needed: at the floor plus the late return.
// With leg 3 rolled before the close, leg 4 already carries more than the
// floor plus the late return, so the payee takes the close as signed. The
// payer pays the floor in all, either way.
//
// Leg 3 rolls on its elapsed trigger, 3 periods plus or minus 20%, and the
// close comes exactly 3 periods in: the draw decides, so the test sets it.
func TestCloseBeforeLateVerified(t *testing.T) {
	t.Parallel()
	t.Run("leg 3 open", func(t *testing.T) {
		t.Parallel()
		closeBeforeLateVerified(t, false)
	})
	t.Run("leg 3 rolled", func(t *testing.T) {
		t.Parallel()
		closeBeforeLateVerified(t, true)
	})
}

// drawElapsed sets the payee's trigger of a leg not open yet to fire
// before (early) or after its nominal elapsed bound.
func (r *rig) drawElapsed(leg uint32, early bool) {
	r.t.Helper()
	q := r.payee()
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, drawn := q.snap.Seeds[leg]; drawn {
		r.t.Fatalf("leg %d's trigger is drawn already", leg)
	}
	nominal := time.Duration(q.c.Settlement.MaxUnsettledPeriods*q.c.Settlement.IntervalSec) * time.Second
	for seed := uint64(1); ; seed++ {
		q.snap.Seeds[leg] = seed
		delete(q.trig, leg)
		tr, err := q.triggerLocked(leg)
		if err != nil {
			r.t.Fatal(err)
		}
		if e, _, _ := tr.Thresholds(); early && e < nominal || !early && e > nominal {
			return
		}
	}
}

func closeBeforeLateVerified(t *testing.T, rolled bool) {
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, _, _, hold := r.stuckReturn()
	o := r.payee().Info().OwedReturns[0]
	fl := &flakyBEEF{Chain: r.pcfg.Chain}
	fl.txid.Store(o.Txid)
	fl.on.Store(true)
	r.pcfg.Chain = fl
	r.pcfg.Policy.RefundBlocks = 3 * maxReturnWaitBlocks
	r.restart()
	for i := 0; i < 2*maxReturnWaitBlocks && !r.payee().Info().OwedReturns[0].Lapsed; i++ {
		hold()
		r.mineN(10)
		r.step()
	}
	r.drawElapsed(3, rolled)
	r.leg3OnOldBase(hold)
	for i := 0; i < 3; i++ {
		r.step()
		hold()
		r.mine()
	}
	r.stockRunning(hold)
	for k := n + 1; k < n+3; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	for i := 0; i < 2; i++ { // mined at last: late
		r.mine()
		r.step()
	}
	if qi, pi := r.payee().Info(), r.payer.Info(); qi.LateSat != o.RefundSat || pi.LateSat != 0 || !r.payer.payer.SignedOn(3) {
		t.Fatalf("late: payee %d, payer %d, want %d and 0; payee legs %+v", qi.LateSat, pi.LateSat, o.RefundSat, qi.Legs)
	}
	if leg := r.payer.Info().ActiveLeg; (leg == 4) != rolled {
		t.Fatalf("closing on leg %d, leg 3 rolled: want %v", leg, rolled)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.step()
	refused := hasEvent(r.payee().Events(), "commitment_refused", "late owed returns")
	if r.payee().Info().Closed != rolled || refused == rolled || (r.payer.Info().Results[channel.Reason(channel.ErrCloseNotFinal)] == 0) != rolled {
		t.Fatalf("a close below the floor plus the late return was taken, or one above it refused (leg 3 rolled %v): payee %v", rolled, r.payee().Events())
	}
	fl.on.Store(false)
	for i := 0; i < 8 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		r.mine()
		r.step()
	}
	for i := 0; i < 3; i++ {
		r.mine()
		r.step()
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if !pi.Closed || !qi.Closed || pi.LateSat != o.RefundSat || pi.Results["credit_short"] != 0 {
		t.Fatalf("payer closed %v late %d, payee closed %v; results %v", pi.Closed, pi.LateSat, qi.Closed, pi.Results)
	}
	st := qi.Settlements[len(qi.Settlements)-1]
	if st.Seq != settle.SeqClose || st.Cumulative < qi.Floor+o.RefundSat {
		t.Fatalf("the close at %d does not pay the floor %d plus the late return %d", st.Cumulative, qi.Floor, o.RefundSat)
	}
	want := qi.Floor
	if st.Out0Sat == channel.CloseTokenSat {
		want += channel.CloseTokenSat
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.PaidSat != want {
		t.Fatalf("audit: paid %d, want %d; %+v", rep.PaidSat, want, rep)
	}
	r.replayAgree()
}

// The verify-only agent gates as the payee does after a late owed return:
// the payer signs nothing more, and once its best is above what the agent's
// own meter says is owed plus lookahead but below that plus the late total,
// the agent following the payee's tee is not funded.
func TestAgentGateCountsLate(t *testing.T) {
	t.Parallel()
	r, o, k := lateOnLongLeg(t)
	r.payer.SetWithhold(r.ctx, true)
	late := o.RefundSat
	for end := k + 12; k < end; k++ {
		r.period(k, 2_000_000, 10_000)
		in := r.payee().Gate().Status().Inputs
		st := r.agentFollowing().Info().Gate
		if st == nil {
			t.Fatal("agent has no gate")
		}
		g := st.Inputs
		if g.OwedSat != in.OwedSat {
			t.Fatalf("agent owes %d, the payee %d (late %d)", g.OwedSat, in.OwedSat, late)
		}
		own := in.OwedSat - late + g.LookaheadSat // what the meter alone asks
		if in.BestSat < own {
			t.Fatalf("best %d already below the meter's own need %d: no period fell between", in.BestSat, own)
		}
		if in.BestSat < own+late {
			if st.Action == enforce.ActionFunded {
				t.Fatalf("agent funded at best %d, owed %d with %d late, lookahead %d", in.BestSat, g.OwedSat, late, g.LookaheadSat)
			}
			return
		}
	}
	t.Fatal("the payer's best never fell below owed + late + lookahead")
}

// agentFollowing is a verify-only agent following the payee's tee, its own
// meter reading what the payee's did.
func (r *rig) agentFollowing() *Agent {
	t := r.t
	t.Helper()
	q := r.payee()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	page := q.Tee(0, 0) // served in pages
	recs := page.Records
	for page.Next < page.Last && len(page.Records) > 0 {
		page = q.Tee(page.Next, 0)
		recs = append(recs, page.Records...)
	}
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &fakeTee{recs: recs}, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	// Readings this far back are refused as too far ahead until the agent
	// follows the channel to its open period.
	for i := 0; i < 8; i++ {
		if err := ag.Follow(r.ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, rd := range r.reads {
		if err := ag.Ingest(rd); err != nil {
			t.Fatal(err)
		}
	}
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	return ag
}

// TestAuditFindsLateNotTaken: a state file of an earlier version, leg 3 open
// on the old base with the return of leg 2 not mined, closes before the
// return is mined. Mined then, no settlement is left to take it off: the
// audit says so.
func TestAuditFindsLateNotTaken(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, _, _, hold := r.stuckReturn()
	o := r.payee().Info().OwedReturns[0]
	r.pcfg.Policy.RefundBlocks = 40
	r.restart()
	r.leg3OnOldBase(hold)
	r.period(n+1, 2_000_000, 10_000)
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		r.step()
		hold()
		r.mine()
	}
	if !r.payee().Info().Closed || r.payee().Info().OwedReturns[0].Announced {
		t.Fatalf("closed %v, returns %+v", r.payee().Info().Closed, r.payee().Info().OwedReturns)
	}
	for i := 0; i < 6; i++ {
		r.step()
		r.mine()
	}
	rep := r.audit(r.payeeState())
	if qi := r.payee().Info(); qi.LateSat != o.RefundSat || rep.OK() || !strings.Contains(strings.Join(rep.Findings, "; "), "no settlement took it off") {
		t.Fatalf("late %d, paid %d of %d, findings %v", qi.LateSat, rep.PaidSat, rep.FloorSat, rep.Findings)
	}
	if rep := r.audit(r.pcfg.StatePath); len(rep.Findings) != 1 || !strings.Contains(rep.Findings[0], "no settlement took it off") {
		t.Fatalf("the payer's file: paid %d of %d, findings %q", rep.PaidSat, rep.FloorSat, rep.Findings)
	}
}
