package station

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// countWallet counts what a wallet was asked for and keeps what it paid.
type countWallet struct {
	Wallet
	mu    sync.Mutex
	calls int
	paid  []*transaction.Transaction
	after func() // runs once a payment is made, before it is handed back
}

func (w *countWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	w.mu.Lock()
	w.calls++
	w.mu.Unlock()
	ins, change, err := w.Wallet.Inputs(ctx, sats)
	if err == nil {
		w.mu.Lock()
		w.paid = append(w.paid, ins[0].Tx)
		w.mu.Unlock()
		if w.after != nil {
			w.after()
		}
	}
	return ins, change, err
}

func (w *countWallet) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls
}

// tipChain is a chain whose header source can be made to fail, and that may
// say it cannot show the blocks it counts yet.
type tipChain struct {
	Chain
	mu      sync.Mutex
	tipErr  error
	unshown error
	kept    map[string]bool
}

func (c *tipChain) CurrentHeight(ctx context.Context) (uint32, error) {
	c.mu.Lock()
	err := c.tipErr
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return c.Chain.CurrentHeight(ctx)
}

func (c *tipChain) ProveDepth(context.Context, uint32, uint32, chainhash.Hash) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.unshown
}

func (c *tipChain) Remember(tx *transaction.Transaction) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kept == nil {
		c.kept = map[string]bool{}
	}
	c.kept[tx.TxID().String()] = true
}

func (c *tipChain) set(f func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f()
}

// legDeriver is a deriver that can be made unable to derive a leg's funding
// keys: a leg then cannot be built, whatever coin is at hand.
type legDeriver struct {
	keys.Deriver
	mu   sync.Mutex
	fail bool
	only string // "" for every leg, or the end of one leg's key id (" fund 2")
	// onFund runs when a leg's funding key is derived.
	onFund func()
}

// SessionWallet passes the wrapped deriver's session wallet through.
func (d *legDeriver) SessionWallet() (wallet.Interface, error) {
	return d.Deriver.(SessionWalleter).SessionWallet()
}

func (d *legDeriver) match() string {
	if d.only != "" {
		return d.only
	}
	return " fund "
}

func (d *legDeriver) DerivePublicKey(id string, cp wallet.Counterparty, forSelf bool) (*ec.PublicKey, error) {
	d.mu.Lock()
	fail := d.fail
	d.mu.Unlock()
	if d.onFund != nil && strings.Contains(id, " fund ") {
		d.onFund()
	}
	if fail && strings.Contains(id, d.match()) {
		return nil, errors.New("key holder unreachable (injected)")
	}
	return d.Deriver.DerivePublicKey(id, cp, forSelf)
}

func (d *legDeriver) set(fail bool) {
	d.mu.Lock()
	d.fail = fail
	d.mu.Unlock()
}

// events collects a station's log by kind.
type events struct {
	mu sync.Mutex
	n  map[string]int
}

func (e *events) log(role contract.Role, _ string, ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.n == nil {
		e.n = map[string]int{}
	}
	e.n[string(role)+" "+ev.Kind]++
}

func (e *events) count(key string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.n[key]
}

// TestWalletNotAskedWithoutATip: the refund lock time is counted from the
// tip, so with no tip the wallet is not asked: a coin paid for a leg the
// payee must refuse would be stuck.
func TestWalletNotAskedWithoutATip(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	tc := &tipChain{Chain: r.client, tipErr: errors.New("header source down (injected)")}
	var ev events
	r.pcfg.Wallet, r.pcfg.Chain, r.pcfg.Log = w, tc, ev.log
	r.start()
	r.step()
	r.step()
	if w.count() != 0 || len(r.payer.Info().Legs) != 0 {
		t.Fatalf("with no tip: wallet asked %d times, legs %+v", w.count(), r.payer.Info().Legs)
	}
	if got := ev.count("payer open_deferred"); got != 1 {
		t.Fatalf("open_deferred logged %d times, want once", got)
	}
	tc.set(func() { tc.tipErr = nil })
	r.step()
	pi := r.payer.Info()
	if w.count() != 1 || len(pi.Legs) != 1 || pi.ActiveLeg != 1 {
		t.Fatalf("with a tip: wallet asked %d times, %+v", w.count(), pi)
	}
	// What was said while it could not open is forgotten once it has: the
	// next failure of the same kind is said again.
	r.payer.mu.Lock()
	_, still := r.payer.said["open tip"]
	r.payer.mu.Unlock()
	if still {
		t.Fatal("the deferral is still remembered after the leg opened")
	}
	tip, _ := r.client.CurrentHeight(r.ctx)
	if lt := pi.Legs[0].RefundLockTime; lt <= r.pcfg.Policy.RefundBlocks || lt > tip+144 {
		t.Fatalf("refund lock time %d at tip %d", lt, tip)
	}
}

// TestPolicyCheckedBeforeTheWallet: numbers no leg can be built from are
// refused before the wallet is asked.
func TestPolicyCheckedBeforeTheWallet(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	r.pcfg.Wallet = w
	r.pcfg.Policy.RefundFeeSat = r.pcfg.Policy.SettleFeeSat + 1 // refused by channel.OpenParams.Check
	r.start()
	r.step()
	if w.count() != 0 || len(r.payer.Info().Legs) != 0 {
		t.Fatalf("bad policy: wallet asked %d times", w.count())
	}
}

// TestWalletPaysOncePerLeg: a coin the wallet handed over is on file before
// a leg is built from it. A leg that cannot be built does not ask the wallet
// again, on any later step or after a restart, and is built from that coin
// once it can be.
func TestWalletPaysOncePerLeg(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		r := newRig(t, nil)
		d := &legDeriver{Deriver: r.pcfg.Deriver}
		w := &countWallet{Wallet: r.pcfg.Wallet}
		// The key holder goes away between the payment and the leg.
		w.after = func() { d.set(true) }
		var ev events
		r.pcfg.Deriver, r.pcfg.Wallet, r.pcfg.Log = d, w, ev.log
		r.start()
		for i := 0; i < 4; i++ {
			r.step()
		}
		if w.count() != 1 || len(r.payer.Info().Legs) != 0 {
			t.Fatalf("restart %v: leg not buildable: wallet asked %d times, legs %+v", restart, w.count(), r.payer.Info().Legs)
		}
		if got := ev.count("payer error"); got != 1 {
			t.Fatalf("restart %v: the failure was logged %d times, want once", restart, got)
		}
		coin := w.paid[0].TxID().String()
		if restart {
			// The coin is in the state file: a new process finds it there,
			// and tells the chain of it.
			raw, err := os.ReadFile(r.pcfg.StatePath)
			if err != nil || !strings.Contains(string(raw), `"wallet_coin":{`) {
				t.Fatalf("the coin is not on file: %v", err)
			}
			r.link.Close()
			r.sv.Close()
			tc := &tipChain{Chain: r.client}
			r.pcfg.Chain = tc
			if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
				t.Fatal(err)
			}
			if !tc.kept[coin] {
				t.Fatal("the chain was not told of the coin on file after the restart")
			}
			// Each start says which coin is on file: one that can never
			// build a leg needs the operator.
			if got := ev.count("payer wallet_coin"); got != 2 {
				t.Fatalf("the coin on file was announced %d times, want at the payment and at the restart", got)
			}
		}
		d.set(false)
		w.after = nil
		if restart {
			r.start()
		}
		r.step()
		pi := r.payer.Info()
		if w.count() != 1 || len(pi.Legs) != 1 || pi.ActiveLeg != 1 {
			t.Fatalf("restart %v: after the key holder is back: wallet asked %d times, %+v", restart, w.count(), pi)
		}
		// The leg's funding spends that coin, and no coin is left on file.
		ftx, err := r.payer.payer.FundingTx(1)
		if err != nil || ftx.Inputs[0].SourceTXID.String() != coin {
			t.Fatalf("restart %v: the funding does not spend the coin on file: %v", restart, err)
		}
		r.payer.mu.Lock()
		left := r.payer.snap.WalletCoin
		r.payer.mu.Unlock()
		if left != nil {
			t.Fatalf("restart %v: a coin stays on file after its leg", restart)
		}
	}
}

// TestNoLegFromACoinNotOnFile: when the state cannot be saved, the coin
// stays in memory, no leg is built from it, and the wallet is not asked
// again; once the state saves, the leg is built from that coin.
func TestNoLegFromACoinNotOnFile(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	gone := filepath.Join(r.dir, "gone")
	r.pcfg.Wallet, r.pcfg.StatePath = w, filepath.Join(gone, "payer.json")
	if err := os.Mkdir(gone, 0o700); err != nil {
		t.Fatal(err)
	}
	// The proposal goes out only once it is on file, so the directory goes
	// when the payee has accepted it.
	r.pcfg.Log = func(_ contract.Role, _ string, e Event) {
		if e.Kind == "contract" && strings.HasPrefix(e.Detail, "payee accepted") {
			if err := os.Rename(gone, gone+"-away"); err != nil {
				t.Error(err)
			}
		}
	}
	r.start()
	r.step()
	if w.count() != 1 || len(r.payer.Info().Legs) != 0 || !r.payer.Info().SaveFailing {
		t.Fatalf("state not saved: wallet asked %d times, %+v", w.count(), r.payer.Info())
	}
	if err := os.Mkdir(gone, 0o700); err != nil {
		t.Fatal(err)
	}
	r.step()
	if pi := r.payer.Info(); w.count() != 1 || len(pi.Legs) != 1 || pi.SaveFailing {
		t.Fatalf("state saved: wallet asked %d times, %+v", w.count(), pi)
	}
}

// TestRestoreTellsTheChainOfItsCoins: after a restart the chain is told
// again of every wallet coin a leg was built from, so that a funding
// transaction still to be sent has its parent at hand.
func TestRestoreTellsTheChainOfItsCoins(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	r.pcfg.Wallet = w
	r.start()
	if len(w.paid) != 1 {
		t.Fatalf("%d payments", len(w.paid))
	}
	r.link.Close()
	r.sv.Close()
	tc := &tipChain{Chain: r.client}
	r.pcfg.Chain = tc
	if _, err := Restore(r.ctx, r.pcfg); err != nil {
		t.Fatal(err)
	}
	if !tc.kept[w.paid[0].TxID().String()] {
		t.Fatalf("the chain was told of %v", tc.kept)
	}
}

// TestWalletBudgetBelowOneLeg: a budget that cannot fund one leg is refused
// when the station is made.
func TestWalletBudgetBelowOneLeg(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	need := r.pcfg.Policy.LegNeedSat()
	if need != 100_000+100+ChangeFloorSat {
		t.Fatalf("one leg needs %d", need)
	}
	r.pcfg.WalletBudgetSat = need - 1
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "wallet budget") {
		t.Fatalf("budget one below a leg: %v", err)
	}
	r.pcfg.WalletBudgetSat = need
	if _, err := NewPayer(r.pcfg); err != nil {
		t.Fatalf("budget of exactly one leg: %v", err)
	}
	// The defaults count too: no deposit named is the default deposit.
	r.pcfg.Policy.DepositSat, r.pcfg.WalletBudgetSat = 0, 50_000
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("budget below the default leg: %v", err)
	}
}

// TestFundingEvidenceExpires: funding evidence the payee cannot check yet is
// kept, said once, and dropped at the leg's refund lock time.
func TestFundingEvidenceExpires(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 8
	// The payee's header source counts the blocks and cannot show them.
	tc := &tipChain{Chain: r.client, unshown: errors.New("the source does not hold that height (injected)")}
	var ev events
	r.qcfg.Chain, r.qcfg.Log = tc, ev.log
	r.start()
	for i := 0; i < 3; i++ {
		r.step()
	}
	q := r.payee()
	q.mu.Lock()
	waiting := len(q.snap.PendingFunded)
	q.mu.Unlock()
	if waiting != 1 || ev.count("payee funding_waits") != 1 || ev.count("payee leg_funded") != 0 {
		t.Fatalf("evidence waiting: %d kept, said %d times, funded %d", waiting, ev.count("payee funding_waits"), ev.count("payee leg_funded"))
	}
	lock := r.payer.Info().Legs[0].RefundLockTime
	for {
		h, err := r.client.CurrentHeight(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if h >= lock {
			break
		}
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	r.sv.Step(r.ctx)
	q.mu.Lock()
	waiting = len(q.snap.PendingFunded)
	q.mu.Unlock()
	if waiting != 0 || ev.count("payee funding_expired") != 1 || ev.count("payee leg_funded") != 0 {
		t.Fatalf("at the refund lock time: %d kept, expired said %d times", waiting, ev.count("payee funding_expired"))
	}
	// Shown in time, the same evidence funds the leg.
	r2 := newRig(t, nil)
	tc2 := &tipChain{Chain: r2.client, unshown: errors.New("not yet (injected)")}
	var ev2 events
	r2.qcfg.Chain, r2.qcfg.Log = tc2, ev2.log
	r2.start()
	if ev2.count("payee leg_funded") != 0 {
		t.Fatal("funded before the blocks were shown")
	}
	tc2.set(func() { tc2.unshown = nil })
	r2.step()
	if ev2.count("payee leg_funded") != 1 {
		t.Fatal("not funded once the blocks were shown")
	}
}

// capChain is a chain seen through a header source that holds headers only
// up to a height (0: all of them).
type capChain struct {
	Chain
	mu  sync.Mutex
	cap uint32
}

func (c *capChain) limit() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cap
}

func (c *capChain) setCap(h uint32) {
	c.mu.Lock()
	c.cap = h
	c.mu.Unlock()
}

func (c *capChain) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	if l := c.limit(); l != 0 && h > l {
		return false, nil
	}
	return c.Chain.IsValidRootForHeight(ctx, root, h)
}

func (c *capChain) CurrentHeight(ctx context.Context) (uint32, error) {
	h, err := c.Chain.CurrentHeight(ctx)
	if l := c.limit(); err == nil && l != 0 && h > l {
		h = l
	}
	return h, err
}

func legStateOf(i Info, leg uint32) string {
	for _, l := range i.Legs {
		if l.Index == leg {
			return l.State
		}
	}
	return ""
}

// TestSuccessorFundingHealsAfterAFinalRefusal: a payee whose header source
// is more than settle.MaxProofAhead blocks behind refuses a successor leg's
// CHANNEL_FUNDED for good. The payer sends it again, at most once per
// FundedResend, until the payee settles the leg before; once the payee has
// caught up it takes the funding and the channel moves to the new leg.
func TestSuccessorFundingHealsAfterAFinalRefusal(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	qc := &capChain{Chain: r.client}
	var ev events
	r.pcfg.Wallet, r.qcfg.Chain, r.qcfg.Log = w, qc, ev.log
	r.pcfg.Policy.RollMarginSat = 10 * r.pcfg.Policy.DepositSat // roll at once: leg 2 opens as soon as leg 1 is funded
	// When the wallet pays for leg 2, the payee's header source stops where
	// it is and the chain moves four blocks on: leg 2's funding block is
	// then more than the margin above the payee's tip.
	w.after = func() {
		if w.count() != 2 {
			return
		}
		r.payer.cfg.Policy.RollMarginSat = 0 // one roll (the station's lock is held here)
		qc.setCap(r.chain.Height())
		if err := r.chain.MineEmpty(4); err != nil {
			t.Error(err)
		}
	}
	r.start()
	for i := 0; i < 3; i++ {
		r.step()
	}
	if got := legStateOf(r.payer.Info(), 2); got != "funded" {
		t.Fatalf("payer leg 2: %q (%+v)", got, r.payer.Info().Legs)
	}
	if got := legStateOf(r.payee().Info(), 2); got == "funded" || ev.count("payee funding_refused") != 1 {
		t.Fatalf("payee leg 2 %q, refused %d times; want a final refusal of evidence above its tip", got, ev.count("payee funding_refused"))
	}
	// The payee catches up. Nothing is sent again before the resend time.
	qc.setCap(0)
	for i := 0; i < 3; i++ {
		r.step()
	}
	if got := legStateOf(r.payee().Info(), 2); got == "funded" {
		t.Fatal("the payee took funding nobody sent again")
	}
	r.clock.Set(r.clock.Now().Add(FundedResend))
	r.step()
	r.step()
	pi, qi := r.payer.Info(), r.payee().Info()
	if legStateOf(qi, 2) != "funded" || ev.count("payee funding_refused") != 1 {
		t.Fatalf("after the resend: payee leg 2 %q, refusals %d", legStateOf(qi, 2), ev.count("payee funding_refused"))
	}
	if pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || legStateOf(pi, 1) != "settled" {
		t.Fatalf("the channel did not move to leg 2: payer %+v payee %+v", pi, qi)
	}
	// Once the leg before is settled nothing is sent again, and a resend
	// that does arrive for a funded leg is not a refusal.
	sent := r.payer.Info().Sent
	r.clock.Set(r.clock.Now().Add(FundedResend))
	r.payer.mu.Lock()
	r.payer.resendFundedLocked()
	_ = r.payer.sendLocked(channel.TypeFunded, r.payer.snap.Legs[2].FundedBody)
	r.payer.mu.Unlock()
	r.quiesce()
	if got := r.payer.Info().Sent; got != sent+1 {
		t.Fatalf("%d messages sent, want only the one this test sent", got-sent)
	}
	if ev.count("payee funding_refused") != 1 {
		t.Fatal("a resend for a funded leg was logged as a refusal")
	}
}

// TestLaterLegBuiltFromTheCoinOnFile: a later leg that could not be built
// after the wallet paid is built from that coin at a later step.
func TestLaterLegBuiltFromTheCoinOnFile(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	d := &legDeriver{Deriver: r.pcfg.Deriver, only: " fund 2"}
	w := &countWallet{Wallet: r.pcfg.Wallet}
	w.after = func() {
		d.set(true)
		if w.count() == 2 {
			r.payer.cfg.Policy.RollMarginSat = 0 // one roll (the station's lock is held here)
		}
	}
	r.pcfg.Deriver, r.pcfg.Wallet = d, w
	r.pcfg.Policy.RollMarginSat = 10 * r.pcfg.Policy.DepositSat
	r.start()
	for i := 0; i < 3; i++ {
		r.step()
	}
	if w.count() != 2 || len(r.payer.Info().Legs) != 1 {
		t.Fatalf("leg 2 not buildable: wallet asked %d times, legs %+v", w.count(), r.payer.Info().Legs)
	}
	d.set(false)
	w.after = nil
	r.step()
	if pi := r.payer.Info(); w.count() != 2 || len(pi.Legs) != 2 {
		t.Fatalf("after the key holder is back: wallet asked %d times, legs %+v", w.count(), pi.Legs)
	}
	ftx, err := r.payer.payer.FundingTx(2)
	if err != nil || ftx.Inputs[0].SourceTXID.String() != w.paid[1].TxID().String() {
		t.Fatalf("leg 2 does not spend the coin on file: %v", err)
	}
}

// TestFinalRefusalDropsWaitingEvidence: funding evidence that waited and
// then fails for good is dropped, and refused once.
func TestFinalRefusalDropsWaitingEvidence(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	tc := &tipChain{Chain: r.client, unshown: errors.New("not yet (injected)")}
	var ev events
	r.qcfg.Chain, r.qcfg.Log = tc, ev.log
	r.start()
	q := r.payee()
	waiting := func() int {
		q.mu.Lock()
		defer q.mu.Unlock()
		return len(q.snap.PendingFunded)
	}
	if waiting() != 1 {
		t.Fatalf("%d waiting", waiting())
	}
	tc.set(func() {
		tc.unshown = fmt.Errorf("%w: header 9 names another parent (injected)", settle.ErrDepthRefuted)
	})
	for i := 0; i < 3; i++ {
		r.sv.Step(r.ctx)
	}
	if waiting() != 0 || ev.count("payee funding_refused") != 1 {
		t.Fatalf("after a final refusal: %d waiting, refused %d times", waiting(), ev.count("payee funding_refused"))
	}
}

// TestFirstLegWindow: the first leg is tried again at each step, but only
// with a live connection and only within Policy.FirstLegWindow of the
// acceptance. Past it the contract is dead: the wallet is never asked, and
// a coin already paid is named once.
func TestFirstLegWindow(t *testing.T) {
	t.Parallel()
	// No connection: not asked.
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	tc := &tipChain{Chain: r.client, tipErr: errors.New("header source down (injected)")}
	var ev events
	r.pcfg.Wallet, r.pcfg.Chain, r.pcfg.Log = w, tc, ev.log
	r.start()
	if got := r.pcfg.Policy.FirstLegWindow; got != 0 {
		t.Fatalf("window preset to %s", got)
	}
	tc.set(func() { tc.tipErr = nil })
	r.link.Close()
	for i := 0; i < 3; i++ {
		r.payer.Step(r.ctx)
	}
	if w.count() != 0 || ev.count("payer open_deferred") != 2 {
		t.Fatalf("no connection: wallet asked %d times, deferred said %d times (want once for the tip, once for the connection)", w.count(), ev.count("payer open_deferred"))
	}
	// Connected again, inside the window: asked, once.
	r.clock.Set(r.clock.Now().Add(DefaultUnfundedTTL/2 - time.Minute))
	var err error
	if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.link.Close)
	r.step()
	if w.count() != 1 || len(r.payer.Info().Legs) != 1 {
		t.Fatalf("inside the window: wallet asked %d times, %+v", w.count(), r.payer.Info())
	}

	// Past the window with no leg: dead, never asked.
	r = newRig(t, nil)
	w = &countWallet{Wallet: r.pcfg.Wallet}
	tc = &tipChain{Chain: r.client, tipErr: errors.New("header source down (injected)")}
	ev = events{}
	r.pcfg.Wallet, r.pcfg.Chain, r.pcfg.Log = w, tc, ev.log
	r.start()
	r.clock.Set(r.clock.Now().Add(DefaultUnfundedTTL / 2))
	tc.set(func() { tc.tipErr = nil })
	for i := 0; i < 3; i++ {
		r.step()
	}
	if pi := r.payer.Info(); w.count() != 0 || pi.Status != StatusDead || ev.count("payer contract_dead") != 1 || ev.count("payer wallet_coin_stranded") != 0 {
		t.Fatalf("past the window: wallet asked %d times, status %s, dead said %d times", w.count(), pi.Status, ev.count("payer contract_dead"))
	}
	if DefaultUnfundedTTL/2 >= (&Limits{}).unfundedTTL() {
		t.Fatal("the first leg's window is not below the payee's unfunded TTL")
	}

	// Past the window with a coin paid and no leg built: dead, and the coin
	// is named once. A restart keeps it dead.
	r = newRig(t, nil)
	d := &legDeriver{Deriver: r.pcfg.Deriver}
	w = &countWallet{Wallet: r.pcfg.Wallet}
	w.after = func() { d.set(true) }
	ev = events{}
	var lines []string
	r.pcfg.Deriver, r.pcfg.Wallet = d, w
	r.pcfg.Log = func(role contract.Role, ch string, e Event) {
		ev.log(role, ch, e)
		if e.Kind == "wallet_coin_stranded" {
			lines = append(lines, e.Detail)
		}
	}
	r.start()
	d.set(false)
	r.clock.Set(r.clock.Now().Add(DefaultUnfundedTTL / 2))
	for i := 0; i < 3; i++ {
		r.step()
	}
	if pi := r.payer.Info(); w.count() != 1 || pi.Status != StatusDead || len(pi.Legs) != 0 || len(lines) != 1 {
		t.Fatalf("coin on file past the window: wallet asked %d times, status %s, legs %d, stranded said %d times", w.count(), pi.Status, len(pi.Legs), len(lines))
	}
	coin := w.paid[0]
	for _, want := range []string{coin.TxID().String(), "output 0", "bflow lab wallet ", fmt.Sprintf("%d sat", coin.Outputs[0].Satoshis)} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("the stranded coin's line lacks %q: %s", want, lines[0])
		}
	}
	r.link.Close()
	r.sv.Close()
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.step()
	if pi := r.payer.Info(); w.count() != 1 || pi.Status != StatusDead || len(pi.Legs) != 0 {
		t.Fatalf("after a restart: wallet asked %d times, status %s", w.count(), pi.Status)
	}
}

// recWallet is a wallet that keeps a record in the station's state, as a
// wallet that costs something does.
type recWallet struct {
	Wallet
	rec   WalletRecord
	keep  func(WalletRecord, bool) error
	fail  error
	onAsk func()
	calls int
}

func (w *recWallet) Record(rec WalletRecord, keep func(WalletRecord, bool) error) {
	w.rec, w.keep = rec, keep
}

func (w *recWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w.rec.Hold != nil {
		return nil, nil, errors.New("held")
	}
	w.rec.AskedSat += sats
	w.rec.Hold = &WalletHold{KeyID: "k1", Sat: sats, At: "2026-09-28T00:00:00Z", Why: "asked"}
	if err := w.keep(w.rec, true); err != nil {
		return nil, nil, err
	}
	w.calls++
	if w.onAsk != nil {
		w.onAsk()
	}
	if w.fail != nil {
		return nil, nil, w.fail
	}
	ins, change, err := w.Wallet.Inputs(ctx, sats)
	if err != nil {
		return nil, nil, err
	}
	w.rec.Hold = nil
	_ = w.keep(w.rec, false)
	return ins, change, nil
}

// TestWalletRecordOutlivesARestart: what a wallet was asked for, and a hold,
// are in the state file before the wallet is asked, come back at a restart,
// and a hold goes only when the operator says so.
func TestWalletRecordOutlivesARestart(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	need := r.pcfg.Policy.LegNeedSat()
	w := &recWallet{Wallet: r.pcfg.Wallet}
	onFile := func() string {
		raw, err := os.ReadFile(r.pcfg.StatePath)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	var atAsk string
	w.onAsk = func() { atAsk = onFile() }
	var ev events
	r.pcfg.Wallet, r.pcfg.Log = w, ev.log
	r.start()
	if !strings.Contains(atAsk, `"hold":{"key_id":"k1"`) || !strings.Contains(atAsk, fmt.Sprintf(`"asked_sat":%d`, need)) {
		t.Fatal("the hold and the amount were not on file when the wallet was asked")
	}
	if now := onFile(); strings.Contains(now, `"hold"`) || !strings.Contains(now, fmt.Sprintf(`"asked_sat":%d`, need)) || len(r.payer.Info().Legs) != 1 {
		t.Fatal("after the payment: the hold is still on file, or the amount is not")
	}
	// A restart hands the amount back to the wallet.
	r.link.Close()
	r.sv.Close()
	w2 := &recWallet{Wallet: w.Wallet}
	r.pcfg.Wallet = w2
	var err error
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		t.Fatal(err)
	}
	if w2.rec.AskedSat != need || w2.rec.Hold != nil || w2.keep == nil {
		t.Fatalf("record after a restart: %+v", w2.rec)
	}

	// A payment that may exist: held on file, held after a restart, the
	// wallet not asked; cleared only by the operator, the amount kept.
	r = newRig(t, nil)
	w = &recWallet{Wallet: r.pcfg.Wallet, fail: errors.New("connection reset by peer (injected)")}
	ev = events{}
	r.pcfg.Wallet, r.pcfg.Log = w, ev.log
	r.start()
	r.step()
	if w.calls != 1 || !strings.Contains(onFile(), `"hold":{"key_id":"k1"`) {
		t.Fatalf("asked %d times; hold on file: %v", w.calls, strings.Contains(onFile(), `"hold"`))
	}
	r.link.Close()
	r.sv.Close()
	w2 = &recWallet{Wallet: w.Wallet}
	r.pcfg.Wallet = w2
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.step()
	if w2.calls != 0 || w2.rec.Hold == nil || w2.rec.AskedSat != need || ev.count("payer wallet_held") != 1 {
		t.Fatalf("restart with a hold: asked %d times, record %+v, said %d times", w2.calls, w2.rec, ev.count("payer wallet_held"))
	}
	r.link.Close()
	r.sv.Close()
	// The hold is cleared by its key id only: another key id is refused.
	w3 := &recWallet{Wallet: w.Wallet}
	r.pcfg.Wallet, r.pcfg.ClearWalletHold = w3, "k2"
	if _, err := Restore(r.ctx, r.pcfg); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), `"k1"`) {
		t.Fatalf("clearing another hold: %v", err)
	}
	if !strings.Contains(onFile(), `"hold":{"key_id":"k1"`) {
		t.Fatal("a refused clear changed the file")
	}
	r.pcfg.ClearWalletHold = "k1"
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		t.Fatal(err)
	}
	if w3.rec.Hold != nil || w3.rec.AskedSat != need || ev.count("payer wallet_hold_cleared") != 1 {
		t.Fatalf("hold cleared: record %+v, said %d times", w3.rec, ev.count("payer wallet_hold_cleared"))
	}
	r.start()
	r.step()
	if w3.calls != 1 || w3.rec.AskedSat != 2*need || len(r.payer.Info().Legs) != 1 {
		t.Fatalf("after the hold is cleared: asked %d times, %d sat counted, legs %d", w3.calls, w3.rec.AskedSat, len(r.payer.Info().Legs))
	}
	// With no hold on file the flag is refused: it cannot stay in a unit
	// file and clear the next hold unseen.
	r.link.Close()
	r.sv.Close()
	if _, err := Restore(r.ctx, r.pcfg); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "holds none") {
		t.Fatalf("clearing with no hold on file: %v", err)
	}
	// A start whose budget no longer covers a leg says so.
	r.pcfg.ClearWalletHold, r.pcfg.WalletBudgetSat = "", 3*need-1
	if _, err := Restore(r.ctx, r.pcfg); err != nil || ev.count("payer wallet_budget") != 1 {
		t.Fatalf("budget nearly spent: %v, said %d times", err, ev.count("payer wallet_budget"))
	}
	r.pcfg.WalletBudgetSat = 3 * need
	if _, err := Restore(r.ctx, r.pcfg); err != nil || ev.count("payer wallet_budget") != 1 {
		t.Fatalf("budget for one more leg: %v, said %d times", err, ev.count("payer wallet_budget"))
	}
}

// TestOpenOnFileBeforeItIsSent: CHANNEL_OPEN goes out only once the leg is
// in the state file, so a payee never holds a counter-signed refund for a
// leg the payer would not find after a crash.
func TestOpenOnFileBeforeItIsSent(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	var err error
	if r.payer, err = NewPayer(r.pcfg); err != nil {
		t.Fatal(err)
	}
	var opens, onFile int
	r.payer.sendHook = func(typ string) {
		if typ != channel.TypeOpen {
			return
		}
		opens++
		raw, err := os.ReadFile(r.pcfg.StatePath)
		if err == nil && strings.Contains(string(raw), `"k":"`+opOpen+`"`) && !strings.Contains(string(raw), `"wallet_coin":{`) {
			onFile++
		}
	}
	r.start()
	if opens == 0 || onFile != opens || len(r.payer.Info().Legs) != 1 {
		t.Fatalf("CHANNEL_OPEN sent %d times, %d with the leg on file", opens, onFile)
	}
}

// TestLogOnce: a line is said once per site until the site is forgotten.
func TestLogOnce(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	var ev events
	r.pcfg.Log = ev.log
	s, err := NewPayer(r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logOnceLocked("open tip", "x", "no tip")
	s.logOnceLocked("open tip", "x", "no tip")
	s.logOnceLocked("open conn", "x", "no tip") // another site, the same words
	s.logOnceLocked("other", "x", "no tip")
	if ev.count("payer x") != 3 {
		t.Fatalf("said %d times", ev.count("payer x"))
	}
	s.forgetLocked("open ")
	s.logOnceLocked("open tip", "x", "no tip")
	s.logOnceLocked("other", "x", "no tip")
	if ev.count("payer x") != 4 {
		t.Fatalf("after forgetting the open sites: said %d times", ev.count("payer x"))
	}
}

// TestCloseNamesACoinLeftOnFile: a channel that closes with a wallet coin
// on file says so once, with the coin's details.
func TestCloseNamesACoinLeftOnFile(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	d := &legDeriver{Deriver: r.pcfg.Deriver, only: " fund 2"}
	w := &countWallet{Wallet: r.pcfg.Wallet}
	w.after = func() {
		d.set(true)
		if w.count() == 2 {
			r.payer.cfg.Policy.RollMarginSat = 0
		}
	}
	var ev events
	r.pcfg.Deriver, r.pcfg.Wallet, r.pcfg.Log = d, w, ev.log
	r.pcfg.Policy.RollMarginSat = 10 * r.pcfg.Policy.DepositSat
	r.start()
	r.period(1, 2_000_000, 10_000)
	if w.count() != 2 || len(r.payer.Info().Legs) != 1 || ev.count("payer wallet_coin_stranded") != 0 {
		t.Fatalf("before the close: wallet asked %d times, legs %d", w.count(), len(r.payer.Info().Legs))
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	for i := 0; i < 3; i++ {
		r.step()
	}
	if !r.payer.Info().Closed || ev.count("payer wallet_coin_stranded") != 1 || w.count() != 2 {
		t.Fatalf("after the close: closed %v, stranded said %d times, wallet asked %d times", r.payer.Info().Closed, ev.count("payer wallet_coin_stranded"), w.count())
	}
}

// TestDeadContractSendsNoFunding: a first leg that was opened and never
// counter-signed inside the window dies with the contract. Its coin is
// named, and a counter-signature that arrives afterwards releases nothing.
func TestDeadContractSendsNoFunding(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	// The payee cannot read its tip, so it does not counter-sign yet.
	tc := &tipChain{Chain: r.client, tipErr: errors.New("header source down (injected)")}
	var ev events
	r.pcfg.Wallet, r.pcfg.Log, r.qcfg.Chain = w, ev.log, tc
	r.start()
	if got := legStateOf(r.payer.Info(), 1); got != "opened" || w.count() != 1 {
		t.Fatalf("leg 1 %q, wallet asked %d times", got, w.count())
	}
	r.clock.Set(r.clock.Now().Add(DefaultUnfundedTTL / 2))
	r.payer.Step(r.ctx)
	if pi := r.payer.Info(); pi.Status != StatusDead || ev.count("payer wallet_coin_stranded") != 1 {
		t.Fatalf("status %s, stranded said %d times", pi.Status, ev.count("payer wallet_coin_stranded"))
	}
	// The payee can counter-sign now, and is asked to.
	tc.set(func() { tc.tipErr = nil })
	r.payer.mu.Lock()
	_ = r.payer.sendLocked(channel.TypeOpen, r.payer.snap.Legs[1].OpenBody)
	r.payer.mu.Unlock()
	r.quiesce()
	r.step()
	if got := legStateOf(r.payer.Info(), 1); got != "opened" || ev.count("payer funding") != 0 || w.count() != 1 {
		t.Fatalf("after a late counter-signature: leg 1 %q, funding sent %d times", got, ev.count("payer funding"))
	}
	if got := legStateOf(r.payee().Info(), 1); got != "acked" {
		t.Fatalf("the payee did not counter-sign (leg 1 %q): the test proves nothing", got)
	}
}

// fundChain is a payer's chain whose answers to the funding transaction's
// submission the test sets: refuse it without taking it, or take it and
// give no verdict.
type fundChain struct {
	Chain
	t         *testing.T
	statePath string
	mu        sync.Mutex
	refuse    int  // refuse this many submissions of the funding, not taking it
	noVerdict bool // take the funding (once) and answer every submission with no verdict
	funding   chainhash.Hash
	took      bool
	tries     int
	onFile    int // submissions of the funding made with funding_tried and the ack on file
}

func (f *fundChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return chainhash.Hash{}, err
	}
	id := *tx.TxID()
	f.mu.Lock()
	if f.funding == (chainhash.Hash{}) {
		f.funding = id // the first thing a payer submits is its first leg's funding
	}
	if id != f.funding {
		f.mu.Unlock()
		return f.Chain.Submit(ctx, raw)
	}
	f.tries++
	if b, err := os.ReadFile(f.statePath); err == nil && strings.Contains(string(b), `"funding_tried":true`) && strings.Contains(string(b), `"k":"`+opOpenAck+`"`) {
		f.onFile++
	}
	refuse, noVerdict, took := f.refuse > 0, f.noVerdict, f.took
	if refuse {
		f.refuse--
	}
	f.took = f.took || !refuse
	f.mu.Unlock()
	switch {
	case refuse:
		return id, errors.New("broadcaster down (injected)")
	case took && !noVerdict:
		return id, nil // already taken: the broadcaster says so
	}
	if !took {
		if _, err := f.Chain.Submit(ctx, raw); err != nil {
			return id, err
		}
	}
	if noVerdict {
		return id, errors.New("no verdict within the wait (injected)")
	}
	return id, nil
}

func (f *fundChain) counts() (tries, onFile int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tries, f.onFile
}

func (f *fundChain) set(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

// TestFundingSentUntilItIsOut: a counter-signed leg's funding that the chain
// did not take, or gave no verdict on, is sent again at each step; that a
// send was attempted, and the payee's counter-signature, are on file before
// the first attempt.
func TestFundingSentUntilItIsOut(t *testing.T) {
	t.Parallel()
	// Refused twice, then taken.
	r := newRig(t, nil)
	fc := &fundChain{Chain: r.client, t: t, statePath: r.pcfg.StatePath, refuse: 2}
	var ev events
	r.pcfg.Chain, r.pcfg.Log = fc, ev.log
	r.start()
	r.step()
	pi := r.payer.Info()
	if tries, onFile := fc.counts(); legStateOf(pi, 1) != "funded" || tries != 3 || onFile != 3 || ev.count("payer error") != 1 {
		t.Fatalf("leg 1 %q after %d tries (%d with the attempt on file), failure said %d times", legStateOf(pi, 1), tries, onFile, ev.count("payer error"))
	}

	// Taken with no verdict, then a verdict: funded, and sent to the chain
	// once.
	r = newRig(t, nil)
	fc = &fundChain{Chain: r.client, t: t, statePath: r.pcfg.StatePath, noVerdict: true}
	r.pcfg.Chain = fc
	r.start()
	if got := legStateOf(r.payer.Info(), 1); got != "acked" {
		t.Fatalf("leg 1 with no verdict: %q", got)
	}
	fc.set(func() { fc.noVerdict = false })
	r.step()
	if got := legStateOf(r.payer.Info(), 1); got != "funded" || legStateOf(r.payee().Info(), 1) != "funded" {
		t.Fatalf("leg 1 after the verdict: payer %q payee %q", got, legStateOf(r.payee().Info(), 1))
	}
}

// TestNoVerdictFundingKeepsTheContractAlive: a funding that may be on chain
// keeps the contract alive past the first leg's window, and its refund is
// taken once it matures.
func TestNoVerdictFundingKeepsTheContractAlive(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 8
	fc := &fundChain{Chain: r.client, t: t, statePath: r.pcfg.StatePath, noVerdict: true}
	var ev events
	r.pcfg.Chain, r.pcfg.Log = fc, ev.log
	r.start()
	// Only the payer is stepped from here on: what the payee does with a
	// contract this old is its own business.
	r.clock.Set(r.clock.Now().Add(DefaultUnfundedTTL/2 + time.Second))
	for i := 0; i < 3; i++ {
		r.payer.Step(r.ctx)
	}
	pi := r.payer.Info()
	if pi.Status != StatusAccepted || legStateOf(pi, 1) != "acked" || ev.count("payer contract_dead") != 0 || ev.count("payer wallet_coin_stranded") != 0 {
		t.Fatalf("past the window with a funding that may be out: status %s, leg 1 %q, dead said %d times", pi.Status, legStateOf(pi, 1), ev.count("payer contract_dead"))
	}
	// The funding is in fact in the chain's hands: it mines, and at the
	// refund lock time the payer takes the deposit back.
	lock := pi.Legs[0].RefundLockTime
	for {
		h, err := r.client.CurrentHeight(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if h >= lock {
			break
		}
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	tries, _ := fc.counts()
	r.payer.Step(r.ctx)
	pi = r.payer.Info()
	if legStateOf(pi, 1) != "refunded" || ev.count("payer refund") != 1 {
		t.Fatalf("at the refund lock time: leg 1 %q, refunds %d (%+v)", legStateOf(pi, 1), ev.count("payer refund"), pi.Legs)
	}
	if after, _ := fc.counts(); after != tries {
		t.Fatal("the funding was sent again after its refund had matured")
	}
}

// TestLiveLegKeepsTheContractAlive: a contract whose leg's funding is out
// does not die at the first leg's window.
func TestLiveLegKeepsTheContractAlive(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.clock.Set(r.clock.Now().Add(2 * DefaultUnfundedTTL))
	r.payer.Step(r.ctx)
	if pi := r.payer.Info(); pi.Status != StatusAccepted || legStateOf(pi, 1) != "funded" {
		t.Fatalf("funded leg past the window: status %s, leg 1 %q", pi.Status, legStateOf(pi, 1))
	}
	// And one that is broadcast and not yet funded.
	r.payer.mu.Lock()
	r.payer.snap.Legs[1].State = "broadcast"
	late := r.payer.firstLegLateLocked()
	r.payer.snap.Legs[1].State = "funded"
	r.payer.mu.Unlock()
	if late {
		t.Fatal("a contract with a broadcast leg was marked dead")
	}
}

// TestNoOpenWhileTheLegIsNotOnFile: when the leg cannot be saved, no
// CHANNEL_OPEN leaves, at the open or at any later step, until a save
// succeeds.
func TestNoOpenWhileTheLegIsNotOnFile(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	home := filepath.Join(r.dir, "payer-home")
	away := home + ".away"
	if err := os.Mkdir(home, 0o700); err != nil {
		t.Fatal(err)
	}
	r.pcfg.StatePath = filepath.Join(home, "payer.json")
	// The state directory goes away after the coin is saved and before the
	// leg is: the leg's keys are derived in between.
	d := &legDeriver{Deriver: r.pcfg.Deriver}
	moved := false
	d.onFund = func() {
		if !moved {
			moved = true
			if err := os.Rename(home, away); err != nil {
				t.Error(err)
			}
		}
	}
	r.pcfg.Deriver = d
	var err error
	if r.payer, err = NewPayer(r.pcfg); err != nil {
		t.Fatal(err)
	}
	opens := 0
	r.payer.sendHook = func(typ string) {
		if typ == channel.TypeOpen {
			opens++
		}
	}
	r.start()
	for i := 0; i < 4; i++ {
		r.step()
	}
	pi := r.payer.Info()
	if !moved || opens != 0 || !pi.SaveFailing || legStateOf(pi, 1) != "opened" {
		t.Fatalf("saves failing: moved %v, CHANNEL_OPEN sent %d times, save failing %v, leg 1 %q", moved, opens, pi.SaveFailing, legStateOf(pi, 1))
	}
	if err := os.Rename(away, home); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		r.step()
	}
	if pi := r.payer.Info(); opens == 0 || pi.SaveFailing || legStateOf(pi, 1) != "funded" {
		t.Fatalf("saves working again: CHANNEL_OPEN sent %d times, leg 1 %q", opens, legStateOf(pi, 1))
	}
}
