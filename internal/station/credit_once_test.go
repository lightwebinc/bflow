package station

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/labchain"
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
	for seed := uint64(1); seed <= 12; seed++ {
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
// returned by it, the owed return built to take its place is dropped, and no
// next leg opens on a net the payer was not told of.
func TestGivenUpRefundMined(t *testing.T) {
	t.Parallel()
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
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.openRefundLocked(2) {
		t.Fatal("a next leg may open on a net the payer was not told of")
	}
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
