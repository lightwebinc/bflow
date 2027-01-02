package station

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Prepaid credit refunds under trouble: a token spent
// elsewhere, a refund the chain refuses, a token that cannot be read, and
// the deposit of a leg settled with nothing on it.

// lateSpends is a Chain whose view shows no output spent until the chain has
// refused a transaction.
type lateSpends struct {
	Chain
	on atomic.Bool
}

func (c *lateSpends) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	id, err := c.Chain.Submit(ctx, raw)
	if chainRefuses(err) {
		c.on.Store(true)
	}
	return id, err
}

func (c *lateSpends) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	if !c.on.Load() {
		return nil, nil
	}
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// flakyBEEF is a Chain whose AtomicBEEF of one txid fails while on.
type flakyBEEF struct {
	Chain
	txid atomic.Value // string
	on   atomic.Bool
}

func (c *flakyBEEF) AtomicBEEF(ctx context.Context, id chainhash.Hash) ([]byte, error) {
	if c.on.Load() && c.txid.Load() == id.String() {
		return nil, errDown
	}
	return c.Chain.AtomicBEEF(ctx, id)
}

func (c *flakyBEEF) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// rolled runs periods until leg 2 is funded and active on both sides. With
// signing on leg 2 the payer has committed above its base; with withhold it
// signs nothing after period 2 and leg 2 holds no commitment.
func (r *rig) rolled(withhold bool) uint64 {
	r.t.Helper()
	ready := func() bool {
		pi := r.payer.Info()
		if pi.ActiveLeg != 2 || len(pi.Legs) < 2 || pi.Legs[1].State != "funded" || r.payee().Info().ActiveLeg != 2 {
			return false
		}
		if withhold {
			return pi.BestCum <= pi.Legs[1].Base
		}
		return pi.BestCum > pi.Legs[1].Base
	}
	n := uint64(1)
	for ; !ready(); n++ {
		if n > 16 {
			r.t.Fatalf("leg 2 not reached: %+v", r.payer.Info())
		}
		r.period(n, 2_000_000, 10_000)
		if withhold && n == 2 {
			r.payer.SetWithhold(r.ctx, true)
		}
	}
	qi := r.payee().Info()
	if len(qi.Settlements) != 1 || qi.Settlements[0].Cumulative <= qi.Floor {
		r.t.Fatalf("the roll carried no credit: %+v, floor %d", qi.Settlements, qi.Floor)
	}
	return n
}

// sweepRoll spends the roll's token by hand (an operator sweep) and mines it.
func (r *rig) sweepRoll() {
	r.t.Helper()
	q := r.payee()
	roll := q.Info().Settlements[0]
	id, _ := chainhash.NewHashFromHex(roll.Txid)
	rtx, err := r.chain.Transaction(*id)
	if err != nil {
		r.t.Fatal(err)
	}
	q.mu.Lock()
	in := q.tokenIn(rtx, roll.Seq)
	q.mu.Unlock()
	sw := transaction.NewTransaction()
	sat, idx, err := settle.AddTokenInput(sw, r.qcfg.Deriver, in)
	if err != nil {
		r.t.Fatal(err)
	}
	pub, _ := r.qcfg.Deriver.DerivePublicKey("sweep test", in.Counterparty, true)
	lock, _ := settle.P2PKH(pub)
	sw.AddOutput(&transaction.TransactionOutput{Satoshis: sat - 50, LockingScript: lock})
	if err := settle.SignTokenInput(sw, r.qcfg.Deriver, idx, in); err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.chain.SubmitAndMine(sw); err != nil {
		r.t.Fatal(err)
	}
}

// mineUntil mines until tip + margin reaches leg 2's refund lock time.
func (r *rig) mineUntil(margin uint32) {
	r.t.Helper()
	lock := r.payer.Info().Legs[1].RefundLockTime
	for {
		h, err := r.client.CurrentHeight(r.ctx)
		if err != nil {
			r.t.Fatal(err)
		}
		if h+margin >= lock {
			return
		}
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			r.t.Fatal(err)
		}
	}
}

// netsAgree checks that the payee core, the payee's state and the payer
// put leg 2's end (the next leg's base) at want.
func (r *rig) netsAgree(want uint64) {
	r.t.Helper()
	q := r.payee()
	core, ok := q.payee.Net(2)
	qi, pi := q.Info(), r.payer.Info()
	if !ok || core != want || qi.Legs[1].BaseAfter != want || pi.Legs[1].BaseAfter != want {
		r.t.Fatalf("leg 2 ends: payee core %d (%v), payee state %d, payer %d; want %d\npayee credits %+v\nevents %v", core, ok, qi.Legs[1].BaseAfter, pi.Legs[1].BaseAfter, want, qi.Credits, q.Events())
	}
}

// replayAgree checks that a replay of both journals stands where the
// stations stand, each leg's end included.
func (r *rig) replayAgree() {
	r.t.Helper()
	qi, pi := r.payee().Info(), r.payer.Info()
	p2, q2 := r.replayed()
	sameMoney(r.t, "payer", pi, p2)
	sameMoney(r.t, "payee", qi, q2)
	for i := range qi.Legs {
		if qi.Legs[i].BaseAfter != q2.Legs[i].BaseAfter {
			r.t.Fatalf("payee leg %d replayed ends at %d, was %d", i+1, q2.Legs[i].BaseAfter, qi.Legs[i].BaseAfter)
		}
	}
	for i := range pi.Legs {
		if pi.Legs[i].BaseAfter != p2.Legs[i].BaseAfter {
			r.t.Fatalf("payer leg %d replayed ends at %d, was %d", i+1, p2.Legs[i].BaseAfter, pi.Legs[i].BaseAfter)
		}
	}
}

func hasEvent(evs []Event, kind, text string) bool {
	for _, e := range evs {
		if e.Kind == kind && strings.Contains(e.Detail, text) {
			return true
		}
	}
	return false
}

// The roll's token is swept by hand and the payee's chain shows it late:
// the refund-safety settlement's credit refund, spending it, is refused and
// built again from the settlement's own token. The payee core moves the
// net to match before LEG_SETTLED names the refund, so the payee core, its
// state and the payer agree, the next leg's commitments verify, and both
// journals replay to the same place.
func TestCreditRefusedRebuiltNetsAgree(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.qcfg.Chain = &lateSpends{Chain: r.qcfg.Chain}
	r.start()
	n := r.rolled(false)
	r.sweepRoll()
	r.mineUntil(2)
	for i := 0; i < 4; i++ {
		r.step()
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	q := r.payee()
	qi := q.Info()
	if len(qi.Settlements) != 2 || len(qi.Credits) != 1 {
		t.Fatalf("settlements %+v, credits %+v, events %v", qi.Settlements, qi.Credits, q.Events())
	}
	st, cr := qi.Settlements[1], qi.Credits[0]
	if st.Leg != 2 || !cr.Sent || len(cr.Inputs) != 1 || cr.Inputs[0] != st.Txid || cr.RefundSat == 0 {
		t.Fatalf("settled %+v, credit %+v", st, cr)
	}
	if !hasEvent(q.Events(), "credit", "was refused") {
		t.Fatalf("no refusal: %v", q.Events())
	}
	r.netsAgree(st.Cumulative - cr.RefundSat)
	// The payer was short-changed by the sweep (the credit the roll carried
	// is not returned): unless that credit rides on as a next leg's base,
	// it says so.
	pi := r.payer.Info()
	carried := len(pi.Legs) > 2 && pi.Legs[2].Base == st.Cumulative-cr.RefundSat
	if !carried && pi.Results["credit_short"] != 1 {
		t.Fatalf("payer did not flag the short refund: results %v, credits %+v", pi.Results, pi.Credits)
	}
	for k := n + 1; k < n+7; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	bad := channel.Reason(channel.ErrSignature)
	if r.payee().Info().Results[bad] != 0 || r.payer.Info().Results[bad] != 0 {
		t.Fatalf("commitments refused after the rebuilt refund: payee %v, payer %v", r.payee().Info().Results, r.payer.Info().Results)
	}
	r.replayAgree()
}

// The same with nothing on leg 2: the seq-0 credit refund from the swept
// roll token is refused, no token is left to return the credit from, and
// the leg ends at its whole base (Rebase to the gross, journaled); the
// payer, told of no refund, agrees, and flags the credit not returned. The
// credit is owed, not lost (the next leg carries it, or a wallet funds its
// return: TestOwedReturnFundedByWalletInParts).
func TestCreditRefusedThenUnsentNothingLeg(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.qcfg.Chain = &lateSpends{Chain: r.qcfg.Chain}
	r.start()
	r.rolled(true)
	base := r.payee().Info().Legs[1].Base
	r.sweepRoll()
	r.mineUntil(2)
	r.step()
	r.step()
	q := r.payee()
	qi := q.Info()
	if cr := qi.Credits; len(cr) != 1 || cr[0].Sent || cr[0].RefundSat != 0 || cr[0].Rebuilds != 1 || len(cr[0].Tried) != 1 ||
		cr[0].Why != "no settlement token on file holds it" || cr[0].OwedSat != base-qi.Floor || cr[0].UnreturnedSat != 0 ||
		!hasEvent(q.Events(), "credit", "was refused") || len(qi.OwedReturns) != 0 {
		t.Fatalf("credits %+v, owed %+v, events %v", qi.Credits, qi.OwedReturns, q.Events())
	}
	pi := r.payer.Info()
	if pi.Results["credit_short"] != 1 || len(pi.Credits) != 1 || pi.Credits[0].OwedSat == 0 {
		t.Fatalf("payer did not flag the credit not returned: results %v, credits %+v", pi.Results, pi.Credits)
	}
	if rep := r.audit(r.payeeState()); rep.OK() {
		t.Fatalf("the audit does not report the credit owed: %+v", rep)
	}
	r.netsAgree(base)
	r.replayAgree()
}

// With a chain view of spends the swept roll token is never offered: the
// credit is recorded as not sent before the leg is settled, and the leg
// ends at its whole base on every side.
func TestCreditUnsentNothingLegNetsAgree(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.start()
	r.rolled(true)
	base := r.payee().Info().Legs[1].Base
	r.sweepRoll()
	r.mineUntil(2)
	r.step()
	q := r.payee()
	qi := q.Info()
	if len(qi.Credits) != 1 || qi.Credits[0].Sent || qi.Credits[0].Why != "no settlement token on file holds it" {
		t.Fatalf("credits %+v, events %v", qi.Credits, q.Events())
	}
	if !hasEvent(q.Events(), "credit", "outside a credit refund") {
		t.Fatalf("the swept token was not seen spent: %v", q.Events())
	}
	if pi := r.payer.Info(); pi.Results["credit_short"] != 1 {
		t.Fatalf("payer results %v", pi.Results)
	}
	r.netsAgree(base)
	r.replayAgree()
}

// A leg settled with nothing on it still holds its whole deposit: once its
// refund matures the payer takes it back on its own, to the deposit refund
// key, which is not the credit refund key the credit came back to.
func TestNothingLegDepositRefundedKeysDistinct(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.start()
	r.rolled(true)
	r.mineUntil(2)
	r.step()
	qi := r.payee().Info()
	if len(qi.Credits) != 1 || !qi.Credits[0].Sent {
		t.Fatalf("credits %+v", qi.Credits)
	}
	for i := 0; i < 8 && r.payer.Info().Legs[1].RefundTxid == ""; i++ {
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
		r.step()
	}
	pl := r.payer.Info().Legs[1]
	if pl.RefundTxid == "" || pl.State != "settled" {
		t.Fatalf("leg 2's deposit not refunded: %+v, events %v", pl, r.payer.Events())
	}
	cid, _ := chainhash.NewHashFromHex(qi.Credits[0].Txid)
	did, _ := chainhash.NewHashFromHex(pl.RefundTxid)
	ctx, err := r.chain.Transaction(*cid)
	if err != nil {
		t.Fatal(err)
	}
	dtx, err := r.chain.Transaction(*did)
	if err != nil {
		t.Fatal(err)
	}
	if st := r.chain.TxStatus(*did); !st.Known {
		t.Fatal("deposit refund not on chain")
	}
	if bytes.Equal(*ctx.Outputs[0].LockingScript, *dtx.Outputs[0].LockingScript) {
		t.Fatalf("credit refund and deposit refund pay the same script %x", *dtx.Outputs[0].LockingScript)
	}
	if dtx.Outputs[0].Satoshis+r.pcfg.Policy.RefundFeeSat < pl.DepositSat {
		t.Fatalf("deposit refund %d of %d", dtx.Outputs[0].Satoshis, pl.DepositSat)
	}
	// Restored, the leg stays settled with its refund and is not refunded
	// again.
	p2, _ := r.replayed()
	if p2.Legs[1].State != "settled" || p2.Legs[1].RefundTxid != pl.RefundTxid {
		t.Fatalf("replayed leg 2 %+v", p2.Legs[1])
	}
}

// A token holding credit that cannot be read: the refund-safety settlement
// waits while it can (the trigger fires SafetyBlocks ahead, the settlement
// can wait until the last block), then returns the credit in full once the
// token reads again.
func TestCreditWaitsForUnreadableToken(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.qcfg.Policy.SafetyBlocks = 4
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	r.rolled(false)
	roll := r.payee().Info().Settlements[0]
	fl.txid.Store(roll.Txid)
	fl.on.Store(true)
	r.mineUntil(4) // the trigger fires (tip + 1 + 4 >= lock), two blocks of room
	r.step()
	q := r.payee()
	if qi := q.Info(); len(qi.Settlements) != 1 || len(qi.Credits) != 0 {
		t.Fatalf("settled without the token: %+v %+v", qi.Settlements, qi.Credits)
	}
	if !hasEvent(q.Events(), "settlement", "waits for a token") {
		t.Fatalf("no wait: %v", q.Events())
	}
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Held == "" {
		t.Fatalf("the roll token is not held: %+v", refs)
	}
	fl.on.Store(false)
	r.step()
	qi := q.Info()
	if len(qi.Settlements) != 2 || len(qi.Credits) != 1 {
		t.Fatalf("settlements %+v, credits %+v", qi.Settlements, qi.Credits)
	}
	st, cr := qi.Settlements[1], qi.Credits[0]
	if !cr.Sent || cr.OwedSat != 0 || len(cr.Inputs) != 2 || cr.Inputs[1] != roll.Txid || cr.RefundSat != st.Cumulative-qi.Floor {
		t.Fatalf("credit %+v, settled %+v, floor %d", cr, st, qi.Floor)
	}
	r.netsAgree(qi.Floor)
	r.replayAgree()
}

// The token still cannot be read at the last block: the leg is settled
// with what its own token returns, the rest recorded as owed (OwedSat), and
// every token above the floor is held while it is.
func TestCreditOwedWhenTokenUnreadableAtWindow(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	r.rolled(false)
	roll := r.payee().Info().Settlements[0]
	fl.txid.Store(roll.Txid)
	fl.on.Store(true)
	r.mineUntil(2)
	r.step()
	q := r.payee()
	qi := q.Info()
	if len(qi.Settlements) != 2 || len(qi.Credits) != 1 {
		t.Fatalf("settlements %+v, credits %+v, events %v", qi.Settlements, qi.Credits, q.Events())
	}
	st, cr := qi.Settlements[1], qi.Credits[0]
	if !cr.Sent || cr.OwedSat == 0 || len(cr.Inputs) != 1 || cr.Inputs[0] != st.Txid {
		t.Fatalf("credit %+v", cr)
	}
	if cr.OwedSat+cr.RefundSat != cr.DueSat {
		t.Fatalf("owed %d + refund %d != due %d", cr.OwedSat, cr.RefundSat, cr.DueSat)
	}
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range refs {
		if ref.Kind == "settlement" && ref.Txid == roll.Txid && !strings.Contains(ref.Held, "still owed") {
			t.Fatalf("the roll token is not held while credit is owed: %+v", ref)
		}
	}
	if rep := r.audit(r.payeeState()); rep.OK() {
		t.Fatalf("the audit does not report the credit owed: %+v", rep)
	}
	r.netsAgree(st.Cumulative - cr.RefundSat)
	r.replayAgree()
}

// A roll carries credit, then the next leg is re-anchored with little used
// (the re-anchor pays its base plus the close token), then the channel
// closes: the close's credit refund spends the re-anchor's token, which the
// payer knows as a settlement token of the channel, so it takes the close.
func TestRollReanchorCloseReturnsCredit(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	n := r.rolled(false)
	r.payer.mu.Lock()
	r.payer.cfg.Policy.Reanchor, r.payer.cfg.Policy.ReanchorCapPct = true, 100
	r.payer.mu.Unlock()
	reanchored := func() bool {
		for _, st := range r.payee().Info().Settlements {
			if st.Reason == "reanchor" {
				return len(r.payer.Info().Settlements) >= 2
			}
		}
		return false
	}
	for i := 0; !reanchored(); i++ {
		if i > 16 {
			t.Fatalf("no re-anchor: payee %+v", r.payee().Info().Settlements)
		}
		n++
		r.period(n, 0, 0) // nothing used: the floor stays below the carried base
	}
	qi := r.payee().Info()
	re := qi.Settlements[len(qi.Settlements)-1]
	if re.Reason != "reanchor" || re.Cumulative <= qi.Floor {
		t.Fatalf("re-anchor %+v at floor %d: carries no credit", re, qi.Floor)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6 && !r.payer.Info().Closed; i++ {
		r.step()
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	pi := r.payer.Info()
	qi = r.payee().Info()
	if !pi.Closed || len(qi.Credits) == 0 {
		t.Fatalf("payer closed %v, payee credits %+v, payer events %v", pi.Closed, qi.Credits, r.payer.Events())
	}
	cr := qi.Credits[len(qi.Credits)-1]
	if cr.Seq != settle.SeqClose || !cr.Sent || !slices.Contains(cr.Inputs, re.Txid) {
		t.Fatalf("close credit %+v does not spend the re-anchor %s", cr, re.Txid)
	}
	if len(pi.Credits) == 0 || pi.Credits[len(pi.Credits)-1].Txid != cr.Txid || pi.Results["credit_short"] != 0 {
		t.Fatalf("payer credits %+v, results %v", pi.Credits, pi.Results)
	}
	// Nothing owed above the last leg's base: the close pays the floor and
	// the close token, the rest comes back.
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.PaidSat != qi.Floor+channel.CloseTokenSat {
		t.Fatalf("audit %+v, floor %d", rep, qi.Floor)
	}
	r.replayAgree()
}

// A payer gone after a roll, the roll's token unreadable at the last block:
// the refund-safety settlement returns what its own token holds and records
// the rest as owed. Once the token reads, the payee returns the owed credit
// on its own, to the payer's credit-owed key, and moves the leg's net down;
// the payer, back from a restart, verifies it on chain (CREDIT_RETURNED,
// sent again on the new connection) and agrees. Nothing is owed after, the
// tokens are released to the sweep, the audit is clean, and the channel
// goes on from the lower base.
func TestOwedCreditReturnedLater(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	n := r.rolled(false)
	roll := r.payee().Info().Settlements[0]
	fl.txid.Store(roll.Txid)
	fl.on.Store(true)
	r.link.Close() // the payer is gone
	r.mineUntil(2)
	q := r.payee()
	q.Step(r.ctx)
	qi := q.Info()
	if len(qi.Settlements) != 2 || len(qi.Credits) != 1 || qi.Credits[0].OwedSat == 0 || len(qi.OwedReturns) != 0 {
		t.Fatalf("settlements %+v, credits %+v, owed %+v, events %v", qi.Settlements, qi.Credits, qi.OwedReturns, q.Events())
	}
	st, cr := qi.Settlements[1], qi.Credits[0]
	owed := cr.OwedSat
	// Still unreadable: the owed return waits.
	q.Step(r.ctx)
	if qi = q.Info(); len(qi.OwedReturns) != 0 || qi.Credits[0].OwedSat != owed {
		t.Fatalf("owed returned without the token: %+v %+v", qi.OwedReturns, qi.Credits)
	}
	fl.on.Store(false)
	q.Step(r.ctx)
	if _, err := r.client.Mine(r.ctx, 1); err != nil {
		t.Fatal(err)
	}
	qi = q.Info()
	if len(qi.OwedReturns) != 1 || !qi.OwedReturns[0].Sent || qi.OwedReturns[0].RefundSat != owed || qi.Credits[0].OwedSat != 0 || qi.Credits[0].UnreturnedSat != 0 ||
		len(qi.OwedReturns[0].Inputs) != 1 || qi.OwedReturns[0].Inputs[0] != roll.Txid {
		t.Fatalf("owed %+v, credits %+v, events %v", qi.OwedReturns, qi.Credits, q.Events())
	}
	net := st.Cumulative - cr.RefundSat - owed
	if core, _ := q.payee.Net(2); core != net || qi.Legs[1].BaseAfter != net {
		t.Fatalf("payee net %d (state %d), want %d", core, qi.Legs[1].BaseAfter, net)
	}
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	change := false
	for _, ref := range refs {
		if ref.Held != "" {
			t.Fatalf("a token is still held with nothing owed: %+v", ref)
		}
		change = change || (ref.Kind == "credit" && ref.Txid == qi.OwedReturns[0].Txid)
	}
	if !change {
		t.Fatalf("the owed return's change is not listed for the sweep: %+v", refs)
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.ReturnedSat != cr.RefundSat+owed {
		t.Fatalf("audit %+v", rep)
	}

	// The payer comes back: LEG_SETTLED and CREDIT_RETURNED are sent again.
	r.restart()
	for i := 0; i < 4; i++ {
		r.step()
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	pi := r.payer.Info()
	got := false
	for _, c := range pi.Credits {
		got = got || (c.Txid == qi.OwedReturns[0].Txid && c.RefundSat == owed)
	}
	if !got || pi.Legs[1].BaseAfter != net || len(pi.Credits) < 2 {
		t.Fatalf("payer credits %+v, leg 2 %+v, want net %d; events %v", pi.Credits, pi.Legs[1], net, r.payer.Events())
	}
	if pi.Results["credit_short"] != 0 || pi.Results["credit_return_refused"] != 0 {
		t.Fatalf("payer results %v", pi.Results)
	}
	r.netsAgree(net)
	for k := n + 1; k < n+5; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	bad := channel.Reason(channel.ErrSignature)
	if r.payee().Info().Results[bad] != 0 || r.payer.Info().Results[bad] != 0 {
		t.Fatalf("commitments refused after the owed return: payee %v, payer %v", r.payee().Info().Results, r.payer.Info().Results)
	}
	r.replayAgree()
}

// refuseReturns is a Chain that refuses for good (a policy refusal) every
// transaction paying one of its scripts.
type refuseReturns struct {
	Chain
	scripts [][]byte
}

func (c *refuseReturns) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if tx, err := transaction.NewTransactionFromBytes(raw); err == nil {
		for _, o := range tx.Outputs {
			for _, s := range c.scripts {
				if o.LockingScript != nil && bytes.Equal(*o.LockingScript, s) {
					return chainhash.Hash{}, errors.New("the network refused the transaction (test policy)")
				}
			}
		}
	}
	return c.Chain.Submit(ctx, raw)
}

func (c *refuseReturns) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// A chain that refuses every credit return for good, with no input shown
// spent: the refund is kept for maxReturnWaitBlocks blocks, then the
// settlement is announced without it and the credit is owed. The one owed
// return built spends a token of the refund, so only one of the two can
// mine; it is refused too, kept, and lapses. The credit stays
// owed (an audit finding, its tokens held), never written off on its own;
// the nets agree. The operator then writes it off: recorded as not
// returned, still a finding, the tokens released.
func TestCreditRefusedForGoodIsBounded(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	rc := &refuseReturns{Chain: r.qcfg.Chain}
	r.qcfg.Chain = rc
	w := r.payeeWallet()
	r.start()
	r.rolled(false)
	q := r.payee()
	rc.scripts = r.returnScripts(2, true)
	r.link.Close() // the payer is gone: nothing carries the credit on
	r.mineUntil(2)
	run := func(n int) {
		for i := 0; i < n; i++ {
			q.Step(r.ctx)
			r.mine()
		}
	}
	run(maxReturnWaitBlocks - 2)
	if qi := q.Info(); len(qi.Settlements) != 1 || len(qi.Credits) != 0 {
		t.Fatalf("the refund is given up early: %+v", qi.Credits)
	}
	run(6)
	qi := q.Info()
	if len(qi.Settlements) != 2 || len(qi.Credits) != 1 || qi.Credits[0].Open == nil || len(qi.OwedReturns) != 1 ||
		!slices.Contains(qi.Credits[0].Open.Inputs, qi.OwedReturns[0].Inputs[0]) {
		t.Fatalf("settlements %+v, credits %+v, owed %+v, events %v", qi.Settlements, qi.Credits, qi.OwedReturns, q.Events())
	}
	st, cr := qi.Settlements[1], qi.Credits[0]
	if cr.Sent || cr.OwedSat != cr.DueSat || cr.UnreturnedSat != 0 || cr.Rebuilds != 0 || cr.OwedRebuilds != 0 || w.n.Load() > 1 {
		t.Fatalf("credit %+v, wallet asked %d times", cr, w.n.Load())
	}
	run(maxReturnWaitBlocks)
	if core, _ := q.payee.Net(2); core != st.Cumulative || qi.Legs[1].BaseAfter != st.Cumulative {
		t.Fatalf("net %d (state %d), want the gross %d", core, qi.Legs[1].BaseAfter, st.Cumulative)
	}
	held := func(why string) bool {
		refs, err := Tokens(r.payeeState())
		if err != nil {
			t.Fatal(err)
		}
		for _, ref := range refs {
			if strings.Contains(ref.Held, why) {
				return true
			}
		}
		return false
	}
	if !held("owed") {
		t.Fatal("tokens released with credit still owed")
	}
	if rep := r.audit(r.payeeState()); rep.OK() {
		t.Fatalf("the audit does not report the credit owed: %+v", rep)
	}
	// Only the operator writes it off.
	if _, err := q.WriteOffOwed(2, ""); !errors.Is(err, ErrPolicy) {
		t.Fatalf("write-off without a reason: %v", err)
	}
	if _, err := q.WriteOffOwed(1, "test"); !errors.Is(err, ErrPolicy) {
		t.Fatalf("write-off of a leg owing nothing: %v", err)
	}
	sat, err := q.WriteOffOwed(2, "test")
	if err != nil || sat != cr.DueSat {
		t.Fatalf("write-off: %d %v", sat, err)
	}
	if cr = q.Info().Credits[0]; cr.OwedSat != 0 || cr.UnreturnedSat != cr.DueSat || !strings.Contains(cr.Why, "written off by the operator: test") {
		t.Fatalf("after the write-off: %+v", cr)
	}
	// The lapsed return may still be mined: only what it spends stays held.
	if held("still owed") {
		t.Fatal("tokens still held after the write-off")
	}
	if rep := r.audit(r.payeeState()); rep.OK() {
		t.Fatalf("the audit does not report the credit written off: %+v", rep)
	}
}

// The close's credit refund waits for a token it cannot read, but not for
// ever: past maxCreditWaitSteps the close is announced with what the tokens
// read return, the rest owed; once the token reads, the owed return sends
// it and the payer, its channel closed, takes it.
func TestCloseCreditWaitBoundedThenOwedReturned(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	r.rolled(false)
	roll := r.payee().Info().Settlements[0]
	fl.txid.Store(roll.Txid)
	fl.on.Store(true)
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.step()
	if r.payer.Info().Closed {
		t.Fatal("closed without waiting for the token")
	}
	for i := 0; i < maxCreditWaitSteps && !r.payer.Info().Closed; i++ {
		r.step()
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	q := r.payee()
	qi, pi := q.Info(), r.payer.Info()
	if !pi.Closed || len(qi.Credits) != 1 || qi.Credits[0].OwedSat == 0 || qi.Credits[0].Seq != settle.SeqClose {
		t.Fatalf("payer closed %v, payee credits %+v, events %v", pi.Closed, qi.Credits, q.Events())
	}
	owed := qi.Credits[0].OwedSat
	fl.on.Store(false)
	for i := 0; i < 4; i++ {
		r.step()
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	qi, pi = q.Info(), r.payer.Info()
	if len(qi.OwedReturns) != 1 || !qi.OwedReturns[0].Sent || qi.OwedReturns[0].RefundSat != owed || qi.Credits[0].OwedSat != 0 {
		t.Fatalf("owed %+v, credits %+v", qi.OwedReturns, qi.Credits)
	}
	got := false
	for _, c := range pi.Credits {
		got = got || c.Txid == qi.OwedReturns[0].Txid
	}
	if !got || pi.Results["credit_short"] != 0 || pi.Results["credit_return_refused"] != 0 {
		t.Fatalf("payer credits %+v, results %v, events %v", pi.Credits, pi.Results, r.payer.Events())
	}
	// The close token's own 21 sat could not go back alone (dust); the rest
	// above the floor and the token did.
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.PaidSat > qi.Floor+channel.CloseTokenSat+channel.DustSat {
		t.Fatalf("audit %+v, floor %d", rep, qi.Floor)
	}
	r.replayAgree()
}
