package station

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/summary"
)

// moodyChain is a chain over a broadcaster whose answers say nothing of what
// it did: it takes a transaction that pays one of scripts, or does not, and
// answers an error or nothing either way. Its view of spends fails at times,
// and, as on a real chain, a transaction not mined has no Atomic BEEF.
type moodyChain struct {
	Chain
	lab     *labchain.Chain
	scripts [][]byte
	x       *rand.Rand
	on      bool
	refuse  bool // takes none
	ids     []chainhash.Hash
}

var moodyAnswers = append([]error{errRefusedTest}, tookBut...)

func (c *moodyChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return chainhash.Hash{}, err
	}
	id := *tx.TxID()
	pays := slices.ContainsFunc(c.scripts, func(s []byte) bool { return string(*tx.Outputs[0].LockingScript) == string(s) })
	if pays && !slices.Contains(c.ids, id) {
		c.ids = append(c.ids, id)
	}
	if !pays || !c.on {
		return c.Chain.Submit(ctx, raw)
	}
	if !c.refuse && c.x.IntN(3) == 0 {
		if _, err := c.Chain.Submit(ctx, raw); err != nil && !chainHolds(err) {
			return id, err
		}
	}
	return id, moodyAnswers[c.x.IntN(len(moodyAnswers))]
}

func (c *moodyChain) AtomicBEEF(ctx context.Context, id chainhash.Hash) ([]byte, error) {
	if c.lab.TxStatus(id).Height == 0 {
		return nil, errors.New("not mined yet")
	}
	return c.Chain.AtomicBEEF(ctx, id)
}

func (c *moodyChain) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	if c.on {
		switch c.x.IntN(4) {
		case 0:
			return nil, ErrNotAnswered
		case 1:
			return nil, errors.New("the node does not say whether the output is spent")
		case 2:
			return nil, nil // behind
		}
	}
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// paid is what the transactions the chain mined pay to scripts.
func (c *moodyChain) paid() (sat uint64) {
	for _, id := range c.ids {
		if c.lab.TxStatus(id).Height == 0 {
			continue
		}
		if tx, err := c.lab.Transaction(id); err == nil {
			sat += tx.Outputs[0].Satoshis
		}
	}
	return sat
}

// TestCreditPaidOnce: whatever the broadcaster answers for a credit refund or
// an owed return, and whatever it did with it, the chain never pays the payer
// more than its credit; once the services work again it has paid all of it.
func TestCreditPaidOnce(t *testing.T) {
	t.Parallel()
	seeds := uint64(12)
	if raceOn {
		seeds = 4
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			creditPaidOnce(t, seed)
		})
	}
}

func creditPaidOnce(t *testing.T, seed uint64) {
	x := rand.New(rand.NewPCG(seed, 0x6f6e6365))
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	c := &moodyChain{Chain: r.qcfg.Chain, lab: r.chain, x: x}
	r.qcfg.Chain = c
	r.payeeWallet()
	r.start()
	r.rolled(false)
	q := r.payee()
	c.scripts = r.returnScripts(2, true)
	q.mu.Lock()
	q.cfg.Policy.MineOnBroadcast = false
	q.mu.Unlock()
	c.on, c.refuse = true, seed%2 == 0
	closes := seed%4 >= 2
	if closes {
		if err := r.payer.Close(r.ctx, "test"); err != nil {
			t.Fatal(err)
		}
	} else {
		r.link.Close() // the payer is gone
		r.mineUntil(2)
	}
	sweepAt, steps := x.IntN(60), 20+x.IntN(40)
	if c.refuse {
		steps = maxReturnWaitBlocks + x.IntN(maxReturnWaitBlocks+40)
	}
	swept := false
	run := func(n int) {
		for i := 0; i < n; i++ {
			if closes {
				r.step()
			} else {
				q.Step(r.ctx)
			}
			if x.IntN(3) > 0 || c.refuse {
				r.mine()
			}
			if roll := q.Info().Settlements[0].Txid; i == sweepAt && !swept && seed%3 == 0 {
				id, _ := chainhash.NewHashFromHex(roll)
				if by, _ := c.Chain.(SpendView).SpentBy(r.ctx, transaction.Outpoint{Txid: *id}); by == nil {
					r.sweepRoll()
					swept = true
				}
			}
			if cr := q.Info().Credits; len(cr) > 0 && c.paid() > cr[0].DueSat {
				t.Fatalf("seed %d step %d: %d sat paid for %d sat of credit; %+v, returns %+v", seed, i, c.paid(), cr[0].DueSat, cr, q.Info().OwedReturns)
			}
		}
	}
	run(steps)
	c.on = false
	run(40)
	cr := q.Info().Credits
	if len(cr) != 1 || cr[0].OwedSat != 0 || c.paid()+cr[0].DustSat != cr[0].DueSat {
		t.Fatalf("seed %d: %d sat paid; %+v, returns %+v, events %v", seed, c.paid(), cr, q.Info().OwedReturns, q.Events())
	}
}

// TestGivenUpRefundMined: a credit refund the broadcaster refused for
// maxReturnWaitBlocks is given up, and is mined after all: the credit is
// returned by it and the owed return built to take its place is dropped. The
// payer, back, is told by LEG_SETTLED, the next leg opens on the lower net
// and the channel closes at the floor; with told, it had taken the first
// LEG_SETTLED, which named no refund.
func TestGivenUpRefundMined(t *testing.T) {
	t.Parallel()
	for _, told := range []bool{false, true} {
		t.Run(fmt.Sprintf("told %v", told), func(t *testing.T) {
			t.Parallel()
			givenUpRefundMined(t, told)
		})
	}
}

func givenUpRefundMined(t *testing.T, told bool) {
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	rc := &refuseReturns{Chain: r.qcfg.Chain}
	r.qcfg.Chain = rc
	r.payeeWallet()
	r.start()
	r.rolled(false)
	q := r.payee()
	rc.scripts = r.returnScripts(2, true)
	r.link.Close()
	r.mineUntil(2)
	run := func(n int) {
		for i := 0; i < n; i++ {
			q.Step(r.ctx)
			r.mine()
		}
	}
	run(maxReturnWaitBlocks + 4)
	qi := q.Info()
	if len(qi.Credits) != 1 || qi.Credits[0].Open == nil || len(qi.OwedReturns) != 1 {
		t.Fatalf("credits %+v, returns %+v", qi.Credits, qi.OwedReturns)
	}
	r.pcfg.Policy.RefundBlocks = 60
	if told {
		r.restart()
		for i := 0; i < 3; i++ {
			r.step()
			r.mine()
		}
		if pi := r.payer.Info(); pi.Legs[1].State != "settled" || len(pi.Credits) != 1 || pi.Credits[0].Sent || len(r.payee().Info().Legs) != 2 {
			t.Fatalf("payer legs %+v, credits %+v; payee legs %+v", pi.Legs, pi.Credits, r.payee().Info().Legs)
		}
		q = r.payee()
	}
	raw, err := hex.DecodeString(qi.Credits[0].Open.Raw)
	if err != nil {
		t.Fatal(err)
	}
	id, err := r.chain.SubmitRaw(raw)
	if err != nil {
		t.Fatal(err)
	}
	r.mine()
	run(12)
	qi = q.Info()
	cr := qi.Credits[0]
	if cr.OwedSat != 0 || cr.Txid != id.String() || cr.RefundSat+cr.DustSat != cr.DueSat || len(qi.OwedReturns) != 0 {
		t.Fatalf("credit %+v, returns %+v, events %v", cr, qi.OwedReturns, q.Events())
	}
	if !told {
		r.restart()
	}
	for i := 0; i < 20 && r.payer.Info().ActiveLeg != 3; i++ {
		r.step()
		r.mine()
	}
	pi := r.payer.Info()
	if pi.ActiveLeg != 3 || pi.Legs[1].BaseAfter != r.payee().Info().Legs[1].BaseAfter || pi.Legs[2].Base != pi.Legs[1].BaseAfter {
		t.Fatalf("payer %+v; payee %+v; events %v", pi.Legs, r.payee().Info().Legs, r.payer.Events())
	}
	rc.scripts = nil
	r.closesAtTheFloor()
}

// noSubmit is a chain that, once on, takes nothing.
type noSubmit struct {
	Chain
	on bool
}

func (c *noSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if c.on {
		return chainhash.Hash{}, errModelDown
	}
	return c.Chain.Submit(ctx, raw)
}

// TestRefundGivenUpBehindADeadLeg: a credit refund refused for good is given
// up though the next leg was counter-signed, once that leg can never be
// funded; not before.
func TestRefundGivenUpBehindADeadLeg(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	rc := &refuseReturns{Chain: r.qcfg.Chain}
	r.qcfg.Chain = rc
	pc := &noSubmit{Chain: r.pcfg.Chain}
	r.pcfg.Chain = pc
	r.payeeWallet()
	r.start()
	n := r.rolled(false)
	pc.on = true // leg 3 is never funded
	q := r.payee()
	for i := 0; i < 16 && legStateOf(q.Info(), 3) != "acked"; i++ {
		r.period(n, 2_000_000, 10_000)
		n++
	}
	if st := legStateOf(q.Info(), 3); st != "acked" {
		t.Fatalf("leg 3 %q", st)
	}
	lock := q.Info().Legs[2].RefundLockTime
	rc.scripts = r.returnScripts(2, true)
	r.link.Close()
	r.mineUntil(2)
	for i := 0; i < 2*maxReturnWaitBlocks; i++ {
		q.Step(r.ctx)
		cr := q.Info().Credits
		if len(cr) == 1 && cr[0].Open != nil {
			if h := r.chain.Height(); h < lock {
				t.Fatalf("given up at %d, leg 3 can be funded until %d", h, lock)
			}
			return
		}
		r.mine()
	}
	t.Fatalf("never given up: legs %+v, credits %+v; %v", q.Info().Legs, q.Info().Credits, q.Events())
}

// TestOwedMinedNotLapsed: a return mined while the station was away does not
// lapse because its chain view has not answered yet.
func TestOwedMinedNotLapsed(t *testing.T) {
	t.Parallel()
	r, v, _, _ := owedSlow(t)
	q := r.payee()
	q.mu.Lock()
	q.cfg.Policy.MineOnBroadcast = false
	q.mu.Unlock()
	q.Step(r.ctx)
	if o := q.Info().OwedReturns; len(o) != 1 || !o[0].Sent {
		t.Fatalf("%+v", o)
	}
	for i := 0; i < maxReturnWaitBlocks+2; i++ { // the station is away
		r.mine()
	}
	v.set(func() { v.on = true })
	q.Step(r.ctx)
	if o := q.Info().OwedReturns[0]; o.Lapsed {
		t.Fatalf("lapsed though mined: %+v", o)
	}
}

// TestCloseOfALegSettledAlready: the payer, cut off, signs a close on a leg
// the payee settled by itself. That close can never be taken. Asked again, the
// channel closes: with no leg funded, or on the next leg if it opened first.
func TestCloseOfALegSettledAlready(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.payeeWallet()
	r.start()
	r.rolled(false)
	r.link.Close()
	r.mineUntil(2)
	_ = r.payer.Close(r.ctx, "test") // signed, and not sent: no connection
	if r.payer.Info().Closed {
		t.Fatal("closed before the payer learned of the settlement")
	}
	r.pcfg.Policy.RefundBlocks = 60
	r.restart()
	for i := 0; i < 10; i++ {
		r.step()
		if !r.payer.Info().Closed {
			// asked again as bflow-payer does: leg 3 may have opened first
			_ = r.payer.Close(r.ctx, "test")
		}
		r.mine()
	}
	if pi, qi := r.payer.Info(), r.payee().Info(); !pi.Closed || !qi.Closed {
		t.Fatalf("payer closed %v, payee %v; %v", pi.Closed, qi.Closed, r.payer.Events())
	}
	r.closesAtTheFloor()
}

// TestCreditSettledOnce: credit owed back on leg 2, in an owed return or in a
// refund the broadcaster refuses, while the payer opens, funds and uses the
// next legs and closes at a random time; service goes on after the last
// settlement too. Whatever pays credit back is mined at random points of
// that, or only after it, and a settlement is dropped by the network at times. The payer pays the floor in
// all, both sides agree on what was returned, and every channel closes.
// BFLOW_CREDIT_SEEDS runs more seeds.
func TestCreditSettledOnce(t *testing.T) {
	t.Parallel()
	seeds := uint64(40)
	if raceOn {
		seeds = 2
	}
	if v, err := strconv.ParseUint(os.Getenv("BFLOW_CREDIT_SEEDS"), 10, 64); err == nil {
		seeds = v
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			creditSettledOnce(t, seed)
		})
	}
}

func creditSettledOnce(t *testing.T, seed uint64) {
	x := rand.New(rand.NewPCG(seed, 0x6c617465))
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	c := &moodyChain{Chain: r.qcfg.Chain, lab: r.chain, x: x}
	r.qcfg.Chain = c
	r.payeeWallet()
	var n uint64
	if seed%2 == 0 {
		n, _, _, _ = r.stuckReturn()
	} else {
		r.start()
		n = r.rolled(false)
		r.qcfg.Policy.MineOnBroadcast, r.pcfg.Policy.MineOnBroadcast = false, false
		r.link.Close()
	}
	for leg := uint32(2); leg < 20; leg++ {
		c.scripts = append(c.scripts, r.returnScripts(leg, true)...)
	}
	for _, o := range r.payee().Info().OwedReturns {
		id, _ := chainhash.NewHashFromHex(o.Txid)
		c.ids = append(c.ids, *id)
	}
	for _, cr := range r.payee().Info().Credits {
		if cr.Txid != "" {
			id, _ := chainhash.NewHashFromHex(cr.Txid)
			c.ids = append(c.ids, *id)
		}
	}
	r.pcfg.Policy.RefundBlocks = []uint32{30, 60, 200}[x.IntN(3)] // an open goes stale, or not
	c.on, c.refuse = true, x.IntN(2) == 0
	if seed%2 == 1 {
		r.mineUntil(2)
	}
	r.restart()
	// evict keeps what pays credit back out of the next block.
	evict := func() {
		for _, o := range r.payee().Info().OwedReturns {
			if o.Bump != nil && o.Bump.Txid != "" {
				id, _ := chainhash.NewHashFromHex(o.Bump.Txid)
				_ = r.chain.Evict(*id)
			}
		}
		for _, id := range c.ids {
			_ = r.chain.Evict(id)
		}
		qi := r.payee().Info()
		for _, st := range qi.Settlements { // in time to be sent again
			if x.IntN(3) == 0 && !st.Verified && r.chain.Height()+2 < qi.Legs[st.Leg-1].RefundLockTime {
				id, _ := chainhash.NewHashFromHex(st.Txid)
				_ = r.chain.Evict(*id)
			}
		}
	}
	free, closeAt, steps := x.IntN(120), x.IntN(100), 40+x.IntN(80)
	for i := 0; i < steps; i++ {
		if i < free && x.IntN(20) > 0 {
			evict()
		}
		// No leg runs into its refund lock time: a deposit taken back is not
		// what this is about.
		idle, near := true, false
		for _, l := range r.payer.Info().Legs {
			if l.State != "settled" && l.State != "opened" {
				idle = false
				near = near || (legStateOf(r.payee().Info(), l.Index) != "settled" && r.chain.Height()+15 > l.RefundLockTime)
			}
		}
		switch {
		case i < free && idle && x.IntN(6) == 0:
			for k := 0; k < 30; k++ {
				evict()
				r.mine()
			}
		case !near && x.IntN(4) > 0:
			r.mine()
		}
		if x.IntN(12) == 0 {
			c.on, c.refuse = x.IntN(4) > 0, x.IntN(2) == 0
		}
		if x.IntN(25) == 0 {
			r.restart()
		}
		pi := r.payer.Info()
		if !pi.Closed && !r.payee().Info().Closed && i < closeAt && x.IntN(4) == 0 {
			n++
			r.period(n, 500_000+uint64(x.IntN(2_000_000)), 10_000)
		} else {
			r.step()
		}
		if i >= closeAt && !pi.Closed {
			_ = r.payer.Close(r.ctx, "test") // refused while a leg is on its way
		}
	}
	c.on, c.refuse = false, false
	r.closesSettled() // credit the next leg settled stays recorded short at the payer
	if rep := r.audit(r.payeeState()); c.paid() != rep.ReturnedSat {
		t.Fatalf("%d sat returned on chain, %d on file; %+v; %+v", c.paid(), rep.ReturnedSat, r.payee().Info().Credits, r.payee().Info().OwedReturns)
	}
}

// TestIdleCloseCountsNoReturn: service metered after leg 2 settled uses up
// credit whose return is on its way. The payer does not close on it, however
// much it was: the next leg pays for it.
func TestIdleCloseCountsNoReturn(t *testing.T) {
	t.Parallel()
	for _, kb := range []uint64{0, 1000, 4060, 4076} {
		t.Run(fmt.Sprint(kb), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			n, _, _, hold := r.stuckReturn()
			r.pcfg.Policy.RefundBlocks = 60
			r.restart()
			r.step()
			if kb > 0 {
				r.period(n+1, kb*1000, 10_000)
			}
			for i := 0; i < 40; i++ {
				_ = r.payer.Close(r.ctx, "test")
				r.step()
				hold()
				r.mine()
			}
			if pi := r.payer.Info(); pi.Closed != (kb == 0) || (kb == 0) != (pi.CreditDueSat != 0) {
				t.Fatalf("closed %v with %d sat due back", pi.Closed, pi.CreditDueSat)
			}
			if kb == 0 { // the closed file is taken again for the credit
				if err := RefuseClosedState(r.pcfg.StatePath); err != nil {
					t.Fatal(err)
				}
				due := r.payer.Info().CreditDueSat
				if ns, err := StateNet(r.pcfg.StatePath); err != nil || !ns.Closed || ns.CreditDue != due {
					t.Fatalf("the file says %+v, %v; %d sat due back", ns, err, due)
				}
				r.restart()
			}
			r.closesAtTheFloor()
			if due := r.payer.Info().CreditDueSat; due != 0 {
				t.Fatalf("%d sat due back after all was returned", due)
			}
			if err := RefuseClosedState(r.pcfg.StatePath); !errors.Is(err, ErrChannelClosed) {
				t.Fatal(err)
			}
		})
	}
}

// TestDroppedSettlementSentAgain: the network drops a settlement after it took
// it; it is sent again, also once the channel is closed or the payee has
// restarted, and is mined before the payer's refund can be.
func TestDroppedSettlementSentAgain(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{"roll", "restart", "close"} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 14
			r.qcfg.Policy.MineOnBroadcast = false
			r.payeeWallet()
			r.start()
			last := func() (st Settlement) {
				if all := r.payee().Info().Settlements; len(all) > 0 {
					st = all[len(all)-1]
				}
				return st
			}
			for n := uint64(1); n < 16 && last().Txid == ""; n++ {
				r.period(n, 2_000_000, 10_000)
				if tc == "close" && n == 2 {
					if err := r.payer.Close(r.ctx, "test"); err != nil {
						t.Fatal(err)
					}
					// before another period asks for leg 2, whose wallet coin
					// mines a block on the lab chain
					r.step()
				}
			}
			st := last()
			if st.Txid == "" || st.Verified {
				t.Fatalf("settlement %+v", st)
			}
			id, err := chainhash.NewHashFromHex(st.Txid)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.chain.Evict(*id); err != nil {
				t.Fatal(err)
			}
			if tc == "restart" {
				r.restart()
			}
			for i := 0; i < 20; i++ {
				r.step()
				r.mine()
			}
			if r.chain.TxStatus(*id).Height == 0 {
				t.Fatalf("lost: payer %+v, payee %v", r.payer.Info().Legs, r.payee().Events())
			}
		})
	}
}

// TestDroppedFundingAndRefundSentAgain: the payer's funding, and its refund
// of a leg the payee never settled, are sent again when the network drops
// them.
func TestDroppedFundingAndRefundSentAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.pcfg.Policy.MineOnBroadcast = false
	r.start()
	r.step()
	drop := func(s string) chainhash.Hash {
		t.Helper()
		id, err := chainhash.NewHashFromHex(s)
		if err == nil {
			err = r.chain.Evict(*id)
		}
		if err != nil {
			t.Fatal(err)
		}
		return *id
	}
	if st := legStateOf(r.payer.Info(), 1); st != "broadcast" {
		t.Fatalf("leg 1 %q", st)
	}
	drop(r.payer.Info().Legs[0].FundingTxid)
	for i := 0; i < 3; i++ {
		r.step()
		r.mine()
	}
	if st := legStateOf(r.payer.Info(), 1); st != "funded" {
		t.Fatalf("leg 1 %q", st)
	}
	r.link.Close()
	for i := 0; i < 20 && legStateOf(r.payer.Info(), 1) != "refunded"; i++ {
		r.mine()
		r.payer.Step(r.ctx)
	}
	id := drop(r.payer.Info().Legs[0].RefundTxid)
	for i := 0; i < 3; i++ {
		r.payer.Step(r.ctx)
		r.mine()
	}
	if r.chain.TxStatus(id).Height == 0 {
		t.Fatal("the refund is lost")
	}
}

// TestNoRefundBeforeTheSettlement: a credit refund that does not spend the
// settlement it goes with is not sent before that settlement is at depth.
func TestNoRefundBeforeTheSettlement(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.payeeWallet()
	r.start()
	r.rolled(false)
	q := r.payee()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.snap.Settlements[0].DepthAt, q.snap.Settlements[0].Verified = "", false
	txid := q.snap.Settlements[0].Txid
	if !q.settledDeepLocked(r.ctx, 1, nil) {
		t.Fatal("mined, and not deep")
	}
	q.snap.Settlements[0].Txid = strings.Repeat("ab", 32) // one the chain does not have
	if q.settledDeepLocked(r.ctx, 2, []string{txid}) || !q.settledDeepLocked(r.ctx, 2, []string{q.snap.Settlements[0].Txid}) {
		t.Fatal("credit paid back on a settlement that may never be mined")
	}
}

// TestAgentCountsNoReturn: the verify-only agent does not count credit on its
// way back as paid: with the return of leg 2 not mined and service used after
// its settlement, its gate reads what the payee's does, less than is owed.
func TestAgentCountsNoReturn(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	n, _, _, _ := r.stuckReturn()
	r.pcfg.Policy.RefundBlocks = 60
	r.restart()
	r.period(n+1, 500_000, 10_000) // within the credit
	q := r.payee()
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
	ag.mu.Lock()
	ag.evaluateLocked(r.clock.Now(), true)
	ag.mu.Unlock()
	if ag.payee.ActiveLeg() != 0 {
		t.Fatal("a leg is active")
	}
	qg, g := q.Info().Gate, ag.Info().Gate
	if qg.Inputs.BestSat != g.Inputs.BestSat || g.Inputs.BestSat >= qg.Inputs.OwedSat {
		t.Fatalf("payee %+v\nagent %+v", qg, g)
	}
}

// TestAskedAgainCountsAsLastSaid: a broadcaster asked again and not yet heard
// counts as it answered last: a refusal refuses, and an error of its own, or
// none, leaves the transaction held as far as anyone knows. Taken as it is,
// it is never an answer.
func TestAskedAgainCountsAsLastSaid(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		errRefusedTest, nil, ErrNotAnswered,
		errors.New("realchain: submit x: publish: arcade answered 409: Transaction could not be processed"),
		errors.New("realchain: submit x: publish: arcade answered 503: unavailable"),
	} {
		again := fmt.Errorf("realchain: broadcaster: %w", ErrAskedAgain{Last: err})
		if !errors.Is(again, ErrNotAnswered) || chainRefuses(again) || chainHolds(again) {
			t.Errorf("%v: asked again passes for an answer", err)
		}
		if got := chainRefuses(lastSaid(again)); got != (err == errRefusedTest) {
			t.Errorf("%v: refused %v", err, got)
		}
	}
}
