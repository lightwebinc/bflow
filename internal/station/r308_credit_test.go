package station

import (
	"bytes"
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Prepaid credit refunds under trouble (R308 review): a token spent
// elsewhere, a refund the chain refuses, a token that cannot be read, and
// the deposit of a leg settled with nothing on it.

// noSpends is a Chain with no view of spends (not a SpendView).
type noSpends struct{ Chain }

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

// The roll's token is swept by hand and the payee's chain shows no spends:
// the refund-safety settlement's credit refund, spending it, is refused and
// built again from the settlement's own token. The payee core moves the
// net to match before LEG_SETTLED names the refund, so the payee core, its
// state and the payer agree, the next leg's commitments verify, and both
// journals replay to the same place.
func TestCreditRefusedRebuiltNetsAgree(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.qcfg.Chain = noSpends{r.qcfg.Chain}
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
// payer, told of no refund, agrees, and flags the credit not returned.
func TestCreditRefusedThenUnsentNothingLeg(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.qcfg.Chain = noSpends{r.qcfg.Chain}
	r.start()
	r.rolled(true)
	base := r.payee().Info().Legs[1].Base
	r.sweepRoll()
	r.mineUntil(2)
	r.step()
	q := r.payee()
	qi := q.Info()
	if len(qi.Credits) != 1 || qi.Credits[0].Sent || qi.Credits[0].RefundSat != 0 || !strings.Contains(qi.Credits[0].Why, "refused by the chain") {
		t.Fatalf("credits %+v, events %v", qi.Credits, q.Events())
	}
	pi := r.payer.Info()
	if pi.Results["credit_short"] != 1 || len(pi.Credits) != 1 || pi.Credits[0].OwedSat == 0 {
		t.Fatalf("payer did not flag the credit not returned: results %v, credits %+v", pi.Results, pi.Credits)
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
	if cr.OwedSat+st.Out0Sat != cr.DueSat {
		t.Fatalf("owed %d + own token %d != due %d", cr.OwedSat, st.Out0Sat, cr.DueSat)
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
