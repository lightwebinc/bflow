package station

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// dropChain is a chain that loses the settlements of some legs, and all
// that spends them: with say it answers that it took them (the network
// dropped them later), else it refuses them.
type dropChain struct {
	Chain
	fund map[string]bool // funding txids whose spends are lost
	lost map[string]bool
	say  bool
}

func (c *dropChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return chainhash.Hash{}, err
	}
	_, err = c.AtomicBEEF(ctx, *tx.TxID())
	mined := err == nil // one that is mined cannot be dropped any more
	for _, in := range tx.Inputs {
		if id := in.SourceTXID.String(); !mined && (c.fund[id] || c.lost[id]) {
			c.lost[tx.TxID().String()] = true
			if c.say {
				return *tx.TxID(), nil
			}
			return chainhash.Hash{}, errors.New("no route to the network")
		}
	}
	id, err := c.Chain.Submit(ctx, raw)
	if err == nil {
		delete(c.lost, tx.TxID().String()) // sent again, and not lost this time
	}
	return id, err
}

func (c *dropChain) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// loses makes the payee's chain lose the settlements of leg, from the next
// restart of the rig on.
func (r *rig) loses(leg int, say bool) *dropChain {
	c := &dropChain{Chain: r.client, say: say, lost: map[string]bool{}, fund: map[string]bool{r.payer.Info().Legs[leg-1].FundingTxid: true}}
	r.qcfg.Chain = c
	return c
}

// idle runs blocks blocks with both sides up and nothing to meter.
func (r *rig) idle(blocks int) {
	r.t.Helper()
	for i := 0; i < blocks; i++ {
		r.step()
		r.mine()
	}
}

// payerAlone runs the payer with the payee away until leg is refunded, to
// depth.
func (r *rig) payerAlone(leg int) {
	r.t.Helper()
	r.link.Close()
	for i := 0; i < 200; i++ {
		if r.payer.snap.Legs[uint32(leg)].RefundDeep {
			return
		}
		r.payer.Step(r.ctx)
		r.mine()
	}
	r.t.Fatalf("leg %d not refunded: %+v; events %v", leg, r.payer.Info().Legs, r.payer.Events())
}

// goesOn meters n more periods from first and fails when service is not paid
// for.
func (r *rig) goesOn(first uint64, n int) {
	r.t.Helper()
	for i := 0; i < n; i++ {
		r.period(first+uint64(i), 2_000_000, 10_000)
		r.mine()
	}
	q := r.payee().Info()
	if p := r.payer.Info(); q.BestCum < q.Floor || p.ActiveLeg == 0 || p.ActiveLeg != q.ActiveLeg {
		r.t.Fatalf("service is not paid for: best %d, floor %d, active legs %d and %d; payer events %v\npayee events %v", q.BestCum, q.Floor, p.ActiveLeg, q.ActiveLeg, r.payer.Events(), r.payee().Events())
	}
}

// refundTries answers the first n submissions of a refund with a broadcaster's
// definite error and counts every try.
type refundTries struct {
	Chain
	n, tries atomic.Int64
}

func (c *refundTries) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if tx, err := transaction.NewTransactionFromBytes(raw); err == nil && len(tx.Inputs) == 1 && tx.Inputs[0].SequenceNumber == channel.RefundSequence && tx.LockTime > 0 {
		if c.tries.Add(1); c.n.Add(-1) >= 0 {
			return chainhash.Hash{}, errors.New("broadcaster: 503 service unavailable")
		}
	}
	return c.Chain.Submit(ctx, raw)
}

func (c *refundTries) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// A refund the broadcaster refuses is sent again at every step, also from a
// state file that an earlier version marked refund_failed and left.
func TestRefusedRefundRetried(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprint(restart), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			c := &refundTries{Chain: r.pcfg.Chain}
			c.n.Store(1 << 40)
			r.pcfg.Chain = c
			r.start()
			r.period(1, 2_000_000, 10_000)
			r.link.Close()
			for i := 0; i < 30 && c.tries.Load() < 5; i++ {
				r.payer.Step(r.ctx)
				r.mine()
			}
			if l := r.payer.snap.Legs[1]; l.State != "refund_failed" || l.RefundLost != "" || c.tries.Load() < 5 {
				t.Fatalf("%d tries: %+v", c.tries.Load(), l)
			}
			c.n.Store(0)
			if restart {
				var err error
				if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
					t.Fatal(err)
				}
			}
			r.payerAlone(1)
		})
	}
}

// deafChain takes what spends a leg's funding output and answers it with an
// error each time.
type deafChain struct {
	Chain
	fund string
}

func (c deafChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	id, err := c.Chain.Submit(ctx, raw)
	if tx, perr := transaction.NewTransactionFromBytes(raw); perr == nil && tx.Inputs[0].SourceTXID.String() == c.fund {
		return chainhash.Hash{}, errors.New("broadcaster: 500 internal error")
	}
	return id, err
}

// A settlement that is mined is settled, whatever the broadcaster answered
// then and answers now.
func TestMinedSettlementTaken(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.link.Close()
	q := r.payee()
	q.mu.Lock()
	q.cfg.Chain = deafChain{q.cfg.Chain, q.snap.Legs[1].FundingTxid}
	q.mu.Unlock()
	_, _ = q.Claim(r.ctx)
	if in := q.Info(); len(in.Settlements) != 0 {
		t.Fatalf("settled on a refusal: %+v", in)
	}
	for i := 0; i < 4; i++ {
		r.mine()
		q.Step(r.ctx)
	}
	if in := q.Info(); len(in.Settlements) != 1 || in.Settlements[0].DepthAt == "" {
		t.Fatalf("the mined settlement is not taken: %+v; events %v", in, q.Events())
	}
}

// The refund of a leg whose settlement is mined is given up once that is at
// depth, and not before.
func TestRefundGivenUpOnProof(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	c := &refundTries{Chain: r.pcfg.Chain}
	r.pcfg.Chain = c
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.link.Close()
	if _, err := r.payee().Claim(r.ctx); err != nil {
		t.Fatal(err)
	}
	want := r.payee().snap.Settlements[0].Txid
	for i := 0; i < 30; i++ {
		r.mine()
		r.payer.Step(r.ctx)
	}
	l := r.payer.snap.Legs[1]
	tries := c.tries.Load()
	if l.RefundLost != want || l.RefundTxid != "" || tries == 0 {
		t.Fatalf("after %d tries: %+v; the settlement is %s", tries, l, want)
	}
	for i := 0; i < 3; i++ {
		r.payer.Step(r.ctx)
	}
	if c.tries.Load() != tries {
		t.Fatal("a refund that can never be mined is still sent")
	}
}

// A channel with no traffic passes one leg's refund lock time after another
// with both sides up: it goes on paying when traffic comes back, and closes.
func TestQuietChannelGoesOn(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.payeeWallet()
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.idle(60)
	r.goesOn(2, 3)
	r.closesAtTheFloor()
}

// A leg nobody signed on is refunded at its lock time with the payee away.
func TestEmptyLegRefunded(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.payeeWallet()
	r.start()
	r.rolled(true)
	r.payerAlone(2)
	r.pcfg.Policy.RefundBlocks = 60
	r.restart()
	r.payer.SetWithhold(r.ctx, false)
	r.idle(20)
	r.closesAtTheFloor()
}

// The payee is away while a leg that carries an earlier roll's credit, with
// commitments on it, passes its refund lock time: the payer's refund takes
// the leg. The payee ends it with nothing settled and returns the credit;
// what the leg would have paid is paid on the next one.
func TestLegRefundedWithCarriedCredit(t *testing.T) {
	t.Parallel()
	for _, closeNow := range []bool{true, false} {
		r := newRig(t, nil)
		r.pcfg.Policy.RefundBlocks = 12
		r.payeeWallet()
		r.start()
		n := r.rolled(false)
		r.payerAlone(2)
		r.pcfg.Policy.RefundBlocks = 60
		r.restart()
		r.idle(8)
		if !hasEvent(r.payee().Events(), "settlement_lost", "ends with nothing settled") {
			t.Fatalf("payee events %v", r.payee().Events())
		}
		if !closeNow {
			r.goesOn(n, 3)
		}
		r.closesAtTheFloor()
	}
}

// The payee has the signed close, and its broadcast never reaches the
// network before the payer's refund: both sides close, and the payer does
// not fund a leg on a closed channel.
func TestCloseNeverMined(t *testing.T) {
	t.Parallel()
	for _, again := range []bool{false, true} { // also asked for at every step
		t.Run(fmt.Sprint(again), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			r.payeeWallet()
			r.start()
			r.rolled(false)
			r.loses(2, false)
			r.restart()
			if err := r.payer.Close(r.ctx, "test"); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 30; i++ {
				r.idle(1)
				if again {
					_ = r.payer.Close(r.ctx, "test")
				}
			}
			pi, qi := r.payer.Info(), r.payee().Info()
			if !pi.Closed || !qi.Closed || len(pi.Legs) != 2 || pi.CreditDueSat != 0 {
				t.Fatalf("payer %+v\npayee %+v\nevents %v\n%v", pi, qi, r.payer.Events(), r.payee().Events())
			}
			r.replayAgree()
		})
	}
}

// editPayee changes the payee's state file while it is down.
func (r *rig) editPayee(edit func(sn map[string]any)) {
	r.t.Helper()
	path := r.payeeState()
	b, err := os.ReadFile(path)
	if err != nil {
		r.t.Fatal(err)
	}
	var f map[string]any
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.UseNumber()
	if err := d.Decode(&f); err != nil {
		r.t.Fatal(err)
	}
	for _, v := range f {
		if sn, ok := v.(map[string]any); ok && sn["settlements"] != nil {
			edit(sn)
		}
	}
	if b, err = json.Marshal(f); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// oldRecord strips what state files of v0.11.0 and earlier do not have: the
// transaction of a settlement not at depth.
func oldRecord(sn map[string]any) {
	for _, st := range sn["settlements"].([]any) {
		delete(st.(map[string]any), "raw")
	}
}

// The payee settled a leg on its own and said so; the network dropped the
// settlement, and its credit refund with it, and mined the payer's refund.
// No next leg is agreed, so the leg ends with nothing settled.
func TestAnnouncedSettlementLost(t *testing.T) {
	t.Parallel()
	for _, old := range []bool{false, true} {
		r := newRig(t, nil)
		r.pcfg.Policy.RefundBlocks = 12
		r.payeeWallet()
		r.start()
		r.period(1, 2_000_000, 10_000)
		r.loses(1, true)
		r.restart()
		for i := 0; len(r.payee().Info().Settlements) == 0; i++ {
			if i > 20 {
				t.Fatalf("no settlement: %v", r.payee().Events())
			}
			r.idle(1)
		}
		r.payerAlone(1)
		r.pcfg.Policy.RefundBlocks = 60
		if old {
			r.link.Close()
			r.sv.Close()
			r.editPayee(oldRecord)
		}
		r.restart()
		r.idle(8)
		r.goesOn(2, 3)
		r.closesAtTheFloor()
	}
}

// rollLost rolls leg 1 on a settlement the network drops, the payer going
// on with leg 2 at once, and has the payer's refund take leg 1.
func (r *rig) rollLost(leg2 uint32) (n uint64) {
	r.t.Helper()
	r.pcfg.Policy.RefundBlocks = 14
	r.payeeWallet()
	r.start()
	r.loses(1, true)
	r.pcfg.Policy.RefundBlocks = leg2
	r.restart()
	n = r.rolled(false)
	if !r.payer.snap.Legs[1].Left {
		r.t.Fatalf("the payer did not leave leg 1: %+v", r.payer.Info().Legs)
	}
	return n
}

// The same with the next leg agreed and signed on: its base stands, both
// sides count what was never paid, no credit is claimed for it, and the
// close goes through. The audits of both sides say what was not paid.
func TestRolledSettlementLost(t *testing.T) {
	t.Parallel()
	for i, leg2 := range []uint32{60, 60, 14} {
		old := i == 1
		r := newRig(t, nil)
		n := r.rollLost(leg2) // 14: the refund takes leg 2 as well
		r.payerAlone(1)
		if old {
			r.sv.Close()
			r.editPayee(oldRecord)
		}
		r.pcfg.Policy.RefundBlocks = 60
		r.restart()
		r.idle(4)
		r.period(n, 2_000_000, 10_000)
		r.closesLost()
	}
}

// closesLost closes a channel with a lost settlement the next leg rests on.
func (r *rig) closesLost() {
	t := r.t
	t.Helper()
	for i := 0; i < 60 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		_ = r.payer.Close(r.ctx, "test")
		r.idle(1)
	}
	r.idle(8)
	pi, qi := r.payer.Info(), r.payee().Info()
	q, p := r.payee(), r.payer
	if !pi.Closed || !qi.Closed || pi.Results["credit_short"] != 0 || q.snap.LostSat == 0 || q.snap.LostSat != p.snap.TakenSat {
		t.Fatalf("closed %v %v, lost %d, taken %d; payer %+v\npayee %+v\nevents %v\n%v", pi.Closed, qi.Closed, q.snap.LostSat, p.snap.TakenSat, pi, qi, p.Events(), q.Events())
	}
	for _, path := range []string{r.payeeState(), r.pcfg.StatePath} {
		rep := r.audit(path)
		if len(rep.Findings) != 1 || !strings.Contains(rep.Findings[0], "was never paid") {
			t.Fatalf("%s: paid %d, floor %d, findings %v", path, rep.PaidSat, rep.FloorSat, rep.Findings)
		}
		if rep.PaidSat+q.snap.LostSat < rep.FloorSat {
			t.Fatalf("paid %d and lost %d of %d metered", rep.PaidSat, q.snap.LostSat, rep.FloorSat)
		}
	}
	r.replayAgree()
}

// A chain view that says nothing of spent outputs proves nothing: the payee
// waits, tells its operator what to do, and goes on once the operator
// writes the settlement off. Before the lock time, and while the chain has
// the settlement, that is refused.
func TestWriteOffSettlement(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	n := r.rollLost(60)
	if _, err := r.payee().WriteOffSettlement(r.ctx, 1, WriteOff{Why: "test", Force: true}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("written off before the lock time: %v", err)
	}
	r.payerAlone(1)
	r.sv.Close()
	r.editPayee(oldRecord)
	r.qcfg.Chain = struct{ Chain }{r.qcfg.Chain} // no SpendView
	r.pcfg.Policy.RefundBlocks = 60
	r.restart()
	r.idle(20)
	q := r.payee()
	if q.snap.LostSat != 0 || !hasEvent(q.Events(), "settlement_unmined", "bflow-claim -write-off-settlement 1") {
		t.Fatalf("lost %d; events %v", q.snap.LostSat, q.Events())
	}
	if _, err := q.WriteOffSettlement(r.ctx, 1, WriteOff{Force: true}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("no reason: %v", err)
	}
	if _, err := q.WriteOffSettlement(r.ctx, 2, WriteOff{Why: "test", Force: true}); !errors.Is(err, ErrPolicy) {
		t.Fatalf("leg 2: %v", err)
	}
	refund := r.payer.snap.Legs[1].RefundTxid
	for _, w := range []WriteOff{{Why: "test"}, {Why: "test", RefundTxid: refund[:10]}, {Why: "test", RefundTxid: q.snap.Legs[2].FundingTxid}} {
		if _, err := q.WriteOffSettlement(r.ctx, 1, w); !errors.Is(err, ErrPolicy) || q.snap.LostSat != 0 {
			t.Fatalf("written off on %+v: %v", w, err)
		}
	}
	sat, err := q.WriteOffSettlement(r.ctx, 1, WriteOff{Why: "refund seen in an explorer", RefundTxid: refund})
	if err != nil || sat == 0 || q.snap.LostSat != sat {
		t.Fatalf("%d, lost %d: %v", sat, q.snap.LostSat, err)
	}
	r.period(n, 2_000_000, 10_000)
	for i := 0; i < 60 && (!r.payer.Info().Closed || !q.Info().Closed); i++ {
		_ = r.payer.Close(r.ctx, "test")
		r.idle(1)
	}
	if pi := r.payer.Info(); !pi.Closed || pi.Results["credit_short"] != 0 || q.snap.LostSat != r.payer.snap.TakenSat {
		t.Fatalf("payer %+v; events %v\n%v", pi, r.payer.Events(), q.Events())
	}
	r.replayAgree()
}

// A settlement that can still be mined is not written off: not when the
// chain view says that the leg is unspent, and not when it does not answer.
// Forced, the state file says so.
func TestWriteOffWhileLive(t *testing.T) {
	t.Parallel()
	for name, view := range map[string]func(Chain) Chain{
		"unspent":   func(c Chain) Chain { return blindChain{notMinedChain{c}, nil} },
		"no answer": func(c Chain) Chain { return blindChain{notMinedChain{c}, errors.New("spend index: 502 bad gateway")} },
		"no view":   func(c Chain) Chain { return notMinedChain{c} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.rollLost(60)
			r.link.Close()
			q := r.payee()
			for h := uint32(0); h < q.snap.Legs[1].RefundLockTime; {
				r.mine()
				h, _ = r.client.CurrentHeight(r.ctx)
			}
			tx, err := transaction.NewTransactionFromHex(q.snap.Settlements[0].Raw)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.chain.Submit(tx); err != nil { // taken by the network, not mined
				t.Fatal(err)
			}
			q.mu.Lock()
			q.cfg.Chain = view(r.client)
			q.mu.Unlock()
			if sat, err := q.WriteOffSettlement(r.ctx, 1, WriteOff{Why: "test"}); !errors.Is(err, ErrPolicy) || sat != 0 || q.snap.LostSat != 0 || q.snap.Settlements[0].Lost != "" {
				t.Fatalf("written off %d while it can be mined: %v", sat, err)
			}
			if name == "no view" {
				if sat, err := q.WriteOffSettlement(r.ctx, 1, WriteOff{Why: "test", Force: true}); err != nil || sat == 0 || !hasEvent(q.Events(), "settlement_lost", "without proof") {
					t.Fatalf("forced: %d, %v; events %v", sat, err, q.Events())
				}
				return
			}
			r.mine()
			q.mu.Lock()
			q.cfg.Chain = r.client
			q.mu.Unlock()
			if _, err := q.WriteOffSettlement(r.ctx, 1, WriteOff{Why: "test", Force: true}); !errors.Is(err, ErrPolicy) {
				t.Fatalf("a mined settlement is written off: %v", err)
			}
		})
	}
}

// silentView answers the tip and nothing else.
type silentView struct {
	Chain
	err error
}

func (c silentView) AtomicBEEF(context.Context, chainhash.Hash) ([]byte, error) { return nil, c.err }

func (c silentView) SpentBy(context.Context, transaction.Outpoint) (*transaction.Transaction, error) {
	return nil, c.err
}

// A settlement that was mined while the chain view does not answer is not
// written off, forced or not.
func TestWriteOffNoAnswer(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.rollLost(60)
	r.link.Close()
	q := r.payee()
	for h := uint32(0); h < q.snap.Legs[1].RefundLockTime; h, _ = r.client.CurrentHeight(r.ctx) {
		r.mine()
	}
	tx, err := transaction.NewTransactionFromHex(q.snap.Settlements[0].Raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.chain.SubmitAndMine(tx); err != nil {
		t.Fatal(err)
	}
	for _, silent := range []error{ErrNotAnswered, errors.New("502 bad gateway"), errors.New("404 page not found")} {
		q.mu.Lock()
		q.cfg.Chain = silentView{r.client, silent}
		q.mu.Unlock()
		for _, force := range []bool{false, true} {
			if sat, err := q.WriteOffSettlement(r.ctx, 1, WriteOff{Why: "test", Force: force}); !errors.Is(err, ErrPolicy) || sat != 0 || q.snap.LostSat != 0 || q.snap.Settlements[0].Lost != "" {
				t.Fatalf("%v, force %v: a mined settlement is written off: %d, %v", silent, force, sat, err)
			}
		}
	}
}

// A spender that is not the payer's refund, or a refund not at depth yet,
// proves nothing.
func TestLostOnlyOnProof(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.rollLost(60)
	r.link.Close()
	q := r.payee()
	id := q.Info().Settlements[0].Txid
	for i := 0; !r.payer.snap.Legs[1].RefundDeep; i++ {
		if by := q.refundTookLocked(r.ctx, 1, id); by != "" {
			if rf := r.payer.Info().Legs[0]; by != rf.RefundTxid || !q.atDepthLocked(r.ctx, by) {
				t.Fatalf("given up on %s: %+v", by, rf)
			}
		}
		if i > 60 {
			t.Fatal("no refund")
		}
		r.payer.cfg.Policy.MineOnBroadcast = false
		r.payer.Step(r.ctx)
		if h, _ := r.client.CurrentHeight(r.ctx); r.payer.Info().Legs[0].RefundTxid != "" && h < r.payer.Info().Legs[0].RefundLockTime {
			t.Fatal("refund before its lock time")
		}
		if r.payer.Info().Legs[0].RefundTxid != "" && !r.payer.snap.Legs[1].RefundDeep && q.refundTookLocked(r.ctx, 1, id) != "" &&
			!q.atDepthLocked(r.ctx, r.payer.Info().Legs[0].RefundTxid) {
			t.Fatal("given up on a refund not at depth")
		}
		r.mine()
	}
	by := q.refundTookLocked(r.ctx, 1, id)
	if by != r.payer.Info().Legs[0].RefundTxid {
		t.Fatalf("not given up: %q", by)
	}
	if q.refundTookLocked(r.ctx, 1, by) != "" || q.refundTookLocked(r.ctx, 2, id) != "" {
		t.Fatal("given up with no other spender")
	}
}

// TestEndedLegModel runs random channels: traffic, quiet blocks, either side
// away past lock times, restarts, and settlements the network drops or the
// payee cannot send. Whatever happened, the channel closes, both journals
// replay, no commitment is refused for its signature, the payer pays no more
// than was metered (and what it took back of settlements the payee had
// named, the payee has on record), and every sat of credit returned is the
// payer's once. All of it is checked on the coin (coinWatch), not only on
// what the two sides say. Some payees also lie in LEG_SETTLED: the payer then
// still never has more at stake than it signed for.
func TestEndedLegModel(t *testing.T) {
	t.Parallel()
	seeds := uint64(12)
	if raceOn {
		seeds = 2
	}
	if v, err := strconv.ParseUint(os.Getenv("BFLOW_ENDED_SEEDS"), 10, 64); err == nil {
		seeds = v
	}
	base := uint64(1)
	if v, err := strconv.ParseUint(os.Getenv("BFLOW_ENDED_BASE"), 10, 64); err == nil {
		base = v
	}
	var run []uint64
	if os.Getenv("BFLOW_ENDED_BASE") == "" {
		run = append(run, 30377) // TestEmptyLegBehindUnannounced
	}
	for seed := base; seed < base+seeds; seed++ {
		run = append(run, seed)
	}
	for _, seed := range run {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()
			endedLegRun(t, seed)
		})
	}
}

// lie tells the payer a random LEG_SETTLED: of any leg, by any seq, with a
// settlement and a credit refund that are made up, or that are some other
// transaction.
func (r *rig) lie(x *rand.Rand) string {
	r.t.Helper()
	p := r.payer
	leg := uint32(1 + x.IntN(len(p.snap.Legs)))
	id := func() chainhash.Hash {
		var h chainhash.Hash
		if l := p.Info().Legs[x.IntN(len(p.snap.Legs))]; x.IntN(2) == 0 {
			if g, err := chainhash.NewHashFromHex([]string{l.FundingTxid, l.SettleTxid, l.RefundTxid}[x.IntN(3)]); err == nil {
				return *g
			}
		}
		h[0], h[1] = 1, byte(x.IntN(256))
		return h
	}
	m := &channel.LegSettled{Leg: leg}
	if x.IntN(6) != 0 {
		m.Seq, m.Txid = 1+uint32(x.IntN(len(p.snap.Signed)+1)), id()
	}
	if x.IntN(3) != 0 {
		m.RefundTxid, m.RefundSat = id(), 1+uint64(x.IntN(20_000))
	}
	r.told(m)
	return fmt.Sprintf("lie: leg %d seq %d refund %d", m.Leg, m.Seq, m.RefundSat)
}

func endedLegRun(t *testing.T, seed uint64) {
	x := rand.New(rand.NewPCG(seed, 388))
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12 + uint32(x.IntN(16))
	r.payeeWallet()
	c := &dropChain{Chain: r.client, lost: map[string]bool{}, fund: map[string]bool{}}
	r.qcfg.Chain = c
	w := r.watch()
	r.start()
	n := uint64(1)
	up := true
	back := func() {
		if !up {
			r.reconnect(w)
			up = true
		}
	}
	liar := x.IntN(4) == 0 // the payee says what is not so
	var did []string
	for i := 0; i < 14; i++ {
		did = append(did, "")
		say := &did[len(did)-1]
		switch k := x.IntN(11); k {
		case 0, 1, 2:
			back()
			for j := 1 + x.IntN(3); j > 0; j-- {
				r.period(n, 2_000_000, 10_000)
				n++
			}
			*say = "traffic"
		case 3:
			back()
			m := x.IntN(20)
			r.idle(m)
			*say = fmt.Sprintf("idle %d", m)
		case 4, 5: // one side away
			r.link.Close()
			up = false
			m := 1 + x.IntN(24)
			for j := 0; j < m; j++ {
				if k == 4 {
					r.payer.Step(r.ctx)
				} else {
					r.payee().Step(r.ctx)
				}
				r.mine()
			}
			*say = fmt.Sprintf("%d alone %d", k, m)
		case 6:
			m := 1 + x.IntN(3)
			for j := 0; j < m; j++ {
				r.reconnect(w)
			}
			up = true
			*say = fmt.Sprintf("restart %d", m)
		case 7: // the settlements of the open leg, or of none, are lost from here
			back()
			clear(c.fund)
			if li := r.payer.Info(); x.IntN(3) != 0 && li.ActiveLeg != 0 {
				c.fund[li.Legs[li.ActiveLeg-1].FundingTxid] = true
				c.say = x.IntN(2) == 0
				*say = fmt.Sprintf("lose leg %d, %v", li.ActiveLeg, c.say)
			}
		case 8, 9: // the next leg is agreed early, and not yet funded for the payee
			back()
			r.openNext(false)
			*say = "next leg"
			if k == 9 { // and the payee settles this one itself, for nothing
				if li := r.payer.Info(); li.ActiveLeg != 0 {
					c.fund[li.Legs[li.ActiveLeg-1].FundingTxid], c.say = true, true
				}
				_, err := r.payee().Claim(r.ctx)
				*say = fmt.Sprintf("next leg, claim lost (%v)", err)
			}
			r.link.Close()
			up = false
			for j := x.IntN(24); j > 0; j-- {
				r.payer.Step(r.ctx)
				r.mine()
			}
		case 10:
			if liar {
				back()
				*say = r.lie(x)
			}
		}
		w.check(fmt.Sprintf("did %q", did))
	}
	r.pcfg.Policy.RefundBlocks = 90 // the close is not in a race with a lock time
	r.reconnect(w)
	log := func() string {
		return fmt.Sprintf("did %q\npayer %+v\npayee %+v\npayer events %v\npayee events %v", did, r.payer.Info(), r.payee().Info(), r.payer.Events(), r.payee().Events())
	}
	r.period(n, 2_000_000, 10_000) // a payer heard from: the payee resends on its first message
	r.idle(30)
	w.check(fmt.Sprintf("did %q", did))
	if liar {
		t.Logf("lied to, signed for %d: %q", w.most, did)
		return // what such a payee is paid in the end is its own loss
	}
	for i := 0; i < 150 && (!r.payer.Info().Closed || !r.payee().Info().Closed); i++ {
		_ = r.payer.Close(r.ctx, "test")
		r.idle(1)
	}
	r.idle(40)
	pi, qi := r.payer.Info(), r.payee().Info()
	if hasEvent(r.payer.Events(), "credit_return_refused", "holds commitments signed on the old base") {
		// Known: the payee returned owed credit while it had not heard that
		// the next leg was funded, and the payer had signed on it. They do
		// not agree on the base from there. The coin is right (checked).
		w.check(log())
		t.Logf("owed credit returned under a signed leg: closed %v %v; %q", pi.Closed, qi.Closed, did)
		return
	}
	if !pi.Closed || !qi.Closed || pi.CreditDueSat != 0 {
		t.Fatalf("closed %v %v, credit due %d; %s", pi.Closed, qi.Closed, pi.CreditDueSat, log())
	}
	if bad := channel.Reason(channel.ErrSignature); pi.Results[bad] != 0 || qi.Results[bad] != 0 {
		t.Fatalf("commitments refused %v %v; %s", pi.Results, qi.Results, log())
	}
	lost, taken := r.payee().snap.LostSat, r.payer.snap.TakenSat
	if lost != taken {
		t.Fatalf("lost %d, taken back %d; %s", lost, taken, log())
	}
	w.check(log())
	rep := r.audit(r.payeeState())
	most := qi.Floor + channel.CloseTokenSat
	for _, cr := range qi.Credits {
		most += cr.DustSat + cr.UnreturnedSat
	}
	if rep.PaidSat > most {
		t.Fatalf("paid %d of %d metered, findings %v; %s", rep.PaidSat, qi.Floor, rep.Findings, log())
	}
	var got uint64
	for _, cr := range pi.Credits {
		if cr.Sent {
			got += cr.RefundSat
		}
	}
	if got != rep.ReturnedSat {
		t.Fatalf("the payer has %d sat of credit back, the payee returned %d; %s", got, rep.ReturnedSat, log())
	}
	// The coin, not what either side says of it. What was metered is paid,
	// less what the payee lost (and its close, when that was lost too).
	paid, _, came := w.coins()
	if net := paid - came; net > most || (net+lost < qi.Floor && !slices.ContainsFunc(qi.Settlements, func(s Settlement) bool { return s.Lost != "" && s.Seq == settle.SeqClose }) && !hasEvent(r.payee().Events(), "settlement_lost", "channel is closed")) {
		t.Fatalf("on chain %d paid, %d back, for %d metered, lost %d; %s", paid, came, qi.Floor, lost, log())
	}
	r.replayAgree()
	ag := r.agentFollowing()
	for k := range qi.Legs {
		leg := uint32(k + 1)
		want, ok := r.payee().payee.Net(leg)
		if got, have := ag.payee.Net(leg); ok && leg < uint32(len(qi.Legs)) && (!have || got != want) {
			t.Fatalf("leg %d ends at %d, the agent has %d (%v); agent %v; %s", leg, want, got, have, ag.events, log())
		}
	}
	t.Logf("paid %d of %d, lost %d, findings %v", rep.PaidSat, qi.Floor, lost, rep.Findings)
}
