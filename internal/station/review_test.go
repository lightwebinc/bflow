package station

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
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

func (c *tipChain) ProveDepth(context.Context, uint32, uint32) error {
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
}

func (d *legDeriver) DerivePublicKey(id string, cp wallet.Counterparty, forSelf bool) (*ec.PublicKey, error) {
	d.mu.Lock()
	fail := d.fail
	d.mu.Unlock()
	if fail && strings.Contains(id, " fund ") {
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
	tip, _ := r.client.CurrentHeight(r.ctx)
	if lt := pi.Legs[0].RefundLockTime; lt <= r.pcfg.Policy.RefundBlocks || lt > tip+144 {
		t.Fatalf("refund lock time %d at tip %d", lt, tip)
	}
}

// TestPolicyCheckedBeforeTheWallet: numbers no leg can be built from are
// refused before the wallet is asked.
func TestPolicyCheckedBeforeTheWallet(t *testing.T) {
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
			if err != nil || !strings.Contains(string(raw), `"wallet_coin"`) {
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
	r := newRig(t, nil)
	w := &countWallet{Wallet: r.pcfg.Wallet}
	gone := filepath.Join(r.dir, "gone")
	r.pcfg.Wallet, r.pcfg.StatePath = w, filepath.Join(gone, "payer.json")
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
