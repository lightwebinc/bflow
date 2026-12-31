package station

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/settle"
)

// slowView is a chain view slower than a step waits (realchain.Paced): the
// step that asks a question gets ErrNotAnswered, the next one the answer.
type slowView struct {
	Chain
	mu    sync.Mutex
	on    bool
	mute  bool // SpentBy never answers
	asked map[string]bool
}

func (c *slowView) set(f func()) { c.mu.Lock(); defer c.mu.Unlock(); f() }

func (c *slowView) out(q string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.on || c.asked[q] {
		delete(c.asked, q)
		return false
	}
	c.asked[q] = true
	return true
}

func (c *slowView) AtomicBEEF(ctx context.Context, id chainhash.Hash) ([]byte, error) {
	if c.out("beef " + id.String()) {
		return nil, ErrNotAnswered
	}
	return c.Chain.AtomicBEEF(ctx, id)
}

func (c *slowView) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	c.mu.Lock()
	mute := c.mute
	c.mu.Unlock()
	if mute || c.out("spent "+op.Txid.String()) {
		return nil, ErrNotAnswered
	}
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// lateWallet keeps its user's coins and answers after some more asks, as
// realchain.Wallet does with a user who takes his time.
type lateWallet struct {
	w     Wallet
	after int
	left  int
	out   uint64
	asks  []uint64
	coins []uint64
}

func (u *lateWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if u.out != 0 {
		if u.left--; u.left > 0 {
			return nil, nil, ErrNotAnswered
		}
		u.coins, u.out = append(u.coins, u.out), 0
	}
	for i, c := range u.coins {
		if c >= sats {
			u.coins = append(u.coins[:i], u.coins[i+1:]...)
			return u.w.Inputs(ctx, c)
		}
	}
	u.out, u.left = sats, u.after
	u.asks = append(u.asks, sats)
	return nil, nil, ErrNotAnswered
}

// owedSlow is a payee that owes credit it could not return before, its chain
// view healthy from here on and slow when set, with wallet u.
func owedSlow(t *testing.T) (r *rig, v *slowView, u *lateWallet, owed uint64) {
	t.Helper()
	r = newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	v = &slowView{Chain: r.qcfg.Chain, asked: map[string]bool{}}
	fl := &flakyBEEF{Chain: v}
	r.qcfg.Chain = fl
	r.start()
	_, _, owed = r.owedLater(fl)
	u = &lateWallet{w: &LabWallet{D: r.qcfg.Deriver, F: r.pcfg.Wallet.(*LabWallet).F}, after: 6}
	q := r.payee()
	q.mu.Lock()
	q.cfg.Wallet = u
	q.mu.Unlock()
	fl.on.Store(false)
	return r, v, u, owed
}

// TestOwedReturnSlowView: a chain view that has not answered yet for a
// token is no word that the token is gone: the wallet is not asked for what
// the token holds.
func TestOwedReturnSlowView(t *testing.T) {
	t.Parallel()
	r, v, u, owed := owedSlow(t)
	v.set(func() { v.on = true })
	q := r.payee()
	for i := 0; i < 12; i++ {
		q.Step(r.ctx)
		r.mine()
	}
	qi := q.Info()
	if len(u.asks) != 0 || len(qi.OwedReturns) != 1 || qi.OwedReturns[0].RefundSat != owed || !qi.OwedReturns[0].Announced || qi.Credits[0].OwedSat != 0 {
		t.Fatalf("owed %d: the wallet was asked for %v, returns %+v, still owed %d", owed, u.asks, qi.OwedReturns, qi.Credits[0].OwedSat)
	}
}

// TestOwedReturnWaitsForWallet: the token holds less than the credit and
// the fee, and the wallet's user takes his time: nothing is returned
// meanwhile, and the coin asked for is used. A wallet that cannot be
// reached holds up nothing: what the token holds is returned.
func TestOwedReturnWaitsForWallet(t *testing.T) {
	t.Parallel()
	for _, down := range []bool{false, true} {
		r, _, u, owed := owedSlow(t)
		q := r.payee()
		q.mu.Lock()
		q.cfg.Policy.CreditFeePerKB = 24_000
		if down {
			q.cfg.Wallet = errWallet{ErrNotReached}
		}
		q.mu.Unlock()
		q.Step(r.ctx)
		if n := len(q.Info().OwedReturns); (n != 0) != down {
			t.Fatalf("wallet down %v: %d returns built before it answered", down, n)
		}
		if down {
			continue
		}
		for i := 0; i < 12; i++ {
			q.Step(r.ctx)
			r.mine()
		}
		qi := q.Info()
		if len(u.asks) != 1 || len(u.coins) != 0 || u.out != 0 || len(qi.OwedReturns) != 1 || len(qi.OwedReturns[0].Coins) != 1 || qi.OwedReturns[0].RefundSat != owed {
			t.Fatalf("owed %d: asked %v, coins left %v, out %d, returns %+v", owed, u.asks, u.coins, u.out, qi.OwedReturns)
		}
	}
}

type errWallet struct{ err error }

func (w errWallet) Inputs(context.Context, uint64) ([]settle.WalletInput, *script.Script, error) {
	return nil, nil, w.err
}

// TestOwedRefusedSlowView: the chain refuses an owed return while the view
// does not say which of its inputs are spent: the return stays on file and
// no input is given up until it does.
func TestOwedRefusedSlowView(t *testing.T) {
	t.Parallel()
	r, _, _, _ := owedSlow(t)
	q := r.payee()
	rf := &refuseFirst{Chain: q.cfg.Chain, scripts: r.returnScripts(2, false)}
	rf.left.Store(-1)
	setChain(q, func(Chain) Chain { return rf })
	q.Step(r.ctx) // built, refused, dropped: the view answers
	if qi := q.Info(); qi.Credits[0].OwedRebuilds == 0 {
		t.Fatalf("not refused: %+v", qi)
	}
	r, v, _, _ := owedSlow(t)
	q = r.payee()
	rf = &refuseFirst{Chain: q.cfg.Chain, scripts: r.returnScripts(2, false)}
	rf.left.Store(-1)
	setChain(q, func(c Chain) Chain { return muteLater{rf, v} })
	for i := 0; i < 5; i++ {
		q.Step(r.ctx)
	}
	qi := q.Info()
	if len(qi.OwedReturns) != 1 || qi.Credits[0].OwedRebuilds != 0 || len(qi.Credits[0].OwedTried) != 0 {
		t.Fatalf("a slow view gave inputs up: returns %+v, credits %+v", qi.OwedReturns, qi.Credits)
	}
}

// muteLater is a chain whose view stops answering SpentBy at the first
// transaction sent.
type muteLater struct {
	*refuseFirst
	v *slowView
}

func (c muteLater) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	c.v.set(func() { c.v.mute = true })
	return c.refuseFirst.Submit(ctx, raw)
}

// noTip is a chain whose header source cannot be read.
type noTip struct{ Chain }

func (noTip) CurrentHeight(context.Context) (uint32, error) { return 0, ErrNotAnswered }

// TestNetGateNeedsTip: a payee that cannot read its header tip checks
// nothing, so its gate input grows old: past the stale hold the gate
// throttles, under version 4 too. It is funded again once the tip is read.
func TestNetGateNeedsTip(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, netV4)
	l.step()
	q := l.stA.Paid
	gate := func() enforce.Action { return q.Info().Gate.Action }
	if g := gate(); g != enforce.ActionFunded {
		t.Fatalf("at the start: %s", g)
	}
	live := setChain(q, func(c Chain) Chain { return noTip{c} })
	hold := enforce.TermsOf(q.Contract()).StaleHold()
	from := l.clock.Now()
	for l.clock.Now().Before(from.Add(hold / 2)) {
		l.clock.Set(l.clock.Now().Add(10 * time.Second))
		l.stA.control(l.ctx)
	}
	if g := gate(); g != enforce.ActionFunded {
		t.Fatalf("within the stale hold: %s", g)
	}
	for l.clock.Now().Before(from.Add(hold + 2*enforce.TermsOf(q.Contract()).CreditWindow())) {
		l.clock.Set(l.clock.Now().Add(10 * time.Second))
		l.stA.control(l.ctx)
	}
	if g := gate(); g == enforce.ActionFunded {
		t.Fatal("funded with no tip read past the stale hold")
	}
	setChain(q, func(Chain) Chain { return live })
	l.stA.control(l.ctx)
	if g := gate(); g != enforce.ActionFunded {
		t.Fatalf("with the tip back: %s", g)
	}
}

// TestBaseAt: a deadline base comes down only when the tip is below it by
// more than the whole distance.
func TestBaseAt(t *testing.T) {
	for _, tc := range []struct{ h, tip, want uint32 }{
		{100, 100, 100}, {100, 130, 100}, {100, 99, 100}, {100, 88, 100}, {100, 87, 87}, {1_000_100, 100, 100},
	} {
		if got := baseAt(tc.h, tc.tip, 12); got != tc.want {
			t.Errorf("base %d at tip %d: %d, want %d", tc.h, tc.tip, got, tc.want)
		}
	}
}

// verdicts is a chain that answers the first broadcast with a conflict and
// every other one with next.
type verdicts struct {
	Chain
	n    *int
	next error
}

func (c verdicts) Submit(context.Context, []byte) (chainhash.Hash, error) {
	if *c.n++; *c.n == 1 {
		return chainhash.Hash{}, errors.New("an input is spent by another transaction")
	}
	return chainhash.Hash{}, c.next
}

// TestNetConflictWithoutVerdict: the chain refuses the current version as a
// conflict and does not answer for the other one, which it may hold: that
// is no refusal of the payment. Refused both, it is.
func TestNetConflictWithoutVerdict(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if l.stA.Pays.Contract().Version != contract.Version5 {
		t.Fatal("version 5 link")
	}
	s := l.stA.Pays
	refused := errors.New("an input is spent by another transaction")
	for _, tc := range []struct{ next, want error }{{ErrNotAnswered, ErrNotAnswered}, {refused, nil}} {
		n := 0
		live := setChain(s, func(c Chain) Chain { return verdicts{c, &n, tc.next} })
		r := &netRec{Period: 9, Self: true, State: netSent, Txid: "aa", Vers: []netTx{{Txid: "aa", Raw: "00"}, {Txid: "bb", Raw: "01"}}}
		s.mu.Lock()
		err := s.submitCurrentLocked(l.ctx, r)
		s.mu.Unlock()
		setChain(s, func(Chain) Chain { return live })
		if n != 2 || (tc.want != nil && !errors.Is(err, tc.want)) || chainRefuses(err) != (tc.want == nil) {
			t.Errorf("the other version's %v: %d broadcasts, %v", tc.next, n, err)
		}
	}
}
