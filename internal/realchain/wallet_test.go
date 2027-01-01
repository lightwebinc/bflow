package realchain

import (
	"context"
	"errors"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	sdkwallet "github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

func TestWalletFundsALeg(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 21)
	d := keys.LabDeriver("payer")
	fw := &fakeWallet{c: n.c}
	var kept []*transaction.Transaction
	var notes []string
	w := &Wallet{D: d, W: fw, Budget: 20_000, Keep: func(tx *transaction.Transaction) { kept = append(kept, tx) },
		Note: func(f string, a ...any) { notes = append(notes, f) }}

	ins, change, err := w.Inputs(ctx, 7_100)
	if err != nil {
		t.Fatal(err)
	}
	if len(ins) != 1 || ins[0].Vout != 0 || !strings.HasPrefix(ins[0].KeyID, KeyIDPrefix) || change == nil {
		t.Fatalf("inputs: %+v", ins)
	}
	if ins[0].Tx.Outputs[0].Satoshis != 7_100 || len(kept) != 1 || len(notes) != 1 || w.Asked() != 7_100 {
		t.Fatalf("payment: %d sat, kept %d, notes %d, asked %d", ins[0].Tx.Outputs[0].Satoshis, len(kept), len(notes), w.Asked())
	}
	// The output is the payer's own: the funding builder takes and signs it.
	tx := transaction.NewTransaction()
	total, pubs, err := settle.AddWalletInputs(tx, d, ins)
	if err != nil || total != 7_100 {
		t.Fatalf("add: %v", err)
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 7_000, LockingScript: change})
	if err := settle.SignWalletInputs(tx, d, ins, pubs); err != nil {
		t.Fatal(err)
	}
	// Another payer's deriver does not own it.
	if _, _, err := settle.AddWalletInputs(transaction.NewTransaction(), keys.LabDeriver("mallory"), ins); !errors.Is(err, settle.ErrWalletInput) {
		t.Fatalf("foreign deriver: %v", err)
	}
	// Each payment has a key of its own.
	ins2, _, err := w.Inputs(ctx, 7_100)
	if err != nil || ins2[0].KeyID == ins[0].KeyID {
		t.Fatalf("second payment: %v", err)
	}
	// The budget is a hard stop, and the wallet is not asked.
	calls := fw.callCount()
	if _, _, err := w.Inputs(ctx, 7_100); !errors.Is(err, ErrBudget) || fw.callCount() != calls {
		t.Fatalf("over budget: %v", err)
	}
	if _, _, err := (&Wallet{D: d, W: fw}).Inputs(ctx, 1); !errors.Is(err, ErrBudget) {
		t.Fatalf("no budget: %v", err)
	}
	if _, _, err := w.Inputs(ctx, 0); !errors.Is(err, ErrPayment) {
		t.Fatalf("zero: %v", err)
	}
	for _, bad := range []*Wallet{nil, {W: fw, Budget: 1}, {D: d, Budget: 1}} {
		if _, _, err := bad.Inputs(ctx, 1); !errors.Is(err, ErrConfig) {
			t.Fatalf("unconfigured: %v", err)
		}
	}
}

func TestWalletRefusesThenWaits(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 22)
	fw := &fakeWallet{c: n.c, err: errors.New("user denied the spend")}
	now := time.Unix(1_800_000_000, 0)
	w := &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 10_000, Now: func() time.Time { return now }}
	if _, _, err := w.Inputs(ctx, 5_000); err == nil || errors.Is(err, ErrWalletHeld) || !strings.Contains(err.Error(), "denied") {
		t.Fatalf("refusal: %v", err)
	}
	// A refusal took nothing, and the wallet is not asked again at once (a
	// station steps every second).
	if w.Asked() != 0 {
		t.Fatalf("asked %d after a refusal", w.Asked())
	}
	fw.mu.Lock()
	fw.err = nil
	fw.mu.Unlock()
	if _, _, err := w.Inputs(ctx, 5_000); !errors.Is(err, ErrWalletWait) || fw.callCount() != 1 {
		t.Fatalf("asked again at once: %v, %d calls", err, fw.callCount())
	}
	now = now.Add(DefaultWalletRetry)
	if _, _, err := w.Inputs(ctx, 5_000); err != nil || fw.callCount() != 2 {
		t.Fatalf("after the wait: %v", err)
	}
}

// TestWalletAsksOnceWhenTheAnswerIsLost: a wallet that answers with a broken
// connection may have paid. The amount stays counted and the wallet is not
// asked again, however often the station steps.
func TestWalletAsksOnceWhenTheAnswerIsLost(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 24)
	fw := &fakeWallet{c: n.c, err: errors.New("read tcp 127.0.0.1:50000->127.0.0.1:3321: read: connection reset by peer")}
	now := time.Unix(1_800_000_000, 0)
	w := &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 5_000, Now: func() time.Time { return now }}
	for i := 0; i < 10; i++ {
		if _, _, err := w.Inputs(ctx, 1_000); !errors.Is(err, ErrWalletHeld) {
			t.Fatalf("ask %d: %v", i, err)
		}
		now = now.Add(DefaultWalletRetry)
	}
	if fw.callCount() != 1 || w.Asked() != 1_000 {
		t.Fatalf("the wallet was asked %d times, %d sat counted; want 1 and 1000", fw.callCount(), w.Asked())
	}
	// Only an answer known to come before any spend gives the amount back.
	for text, denied := range map[string]bool{
		"user denied the spend": true, "User Denied": true, "WERR_INSUFFICIENT_FUNDS: 12 more needed": true,
		"connection reset by peer": false, "EOF": false, "the wallet refused the call": false, "500 internal error": false,
		// "denied" alone is not a denial, nor is another party's refusal.
		"denied": false, "permission denied": false, "access denied": false, "request denied by policy": false,
		"open /run/wallet.sock: permission denied": false, "createAction: 403 denied": false,
		// The code is matched as the wallet spells it, and only that code.
		"werr_insufficient_funds": false, "WERR_INSUFFICIENT": false, "WERR_REVIEW_ACTIONS": false, "insufficient funds": false,
	} {
		if Denied(errors.New(text)) != denied {
			t.Errorf("Denied(%q) = %v", text, !denied)
		}
	}
	if Denied(nil) {
		t.Error("Denied(nil)")
	}
}

func TestWalletHoldsWhenAPaymentMayExist(t *testing.T) {
	ctx := context.Background()
	const txid = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11"
	for name, fw := range map[string]*fakeWallet{
		"made, not sent":      {err: errors.New("WERR_REVIEW_ACTIONS: undelayed results require review, txid " + txid)},
		"wait ended":          {block: true},
		"no transaction":      {noBEEF: true},
		"unreadable":          {garbage: true},
		"one satoshi too few": {short: true},
		"another lock":        {otherLock: true},
		"another txid":        {otherTxid: true},
		"connection lost":     {err: errors.New("connection reset by peer")},
	} {
		n := newNetwork(t, 23)
		fw.c = n.c
		var notes int
		w := &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 100_000, Timeout: 50 * time.Millisecond, Note: func(string, ...any) { notes++ }}
		_, _, err := w.Inputs(ctx, 5_000)
		if !errors.Is(err, ErrWalletHeld) || notes != 1 || w.Asked() != 5_000 {
			t.Fatalf("%s: %v, %d notes, %d sat counted", name, err, notes, w.Asked())
		}
		if !strings.Contains(err.Error(), KeyIDPrefix) {
			t.Fatalf("%s: the error does not name the key the coin is at: %v", name, err)
		}
		// Nothing more is asked of the wallet, whatever it would answer.
		fw.mu.Lock()
		fw.err, fw.block, fw.noBEEF, fw.garbage, fw.short, fw.otherLock, fw.otherTxid = nil, false, false, false, false, false, false
		fw.mu.Unlock()
		calls := fw.callCount()
		if _, _, err := w.Inputs(ctx, 5_000); !errors.Is(err, ErrWalletHeld) || fw.callCount() != calls {
			t.Fatalf("%s: asked again: %v", name, err)
		}
	}
}

// TestWalletBacksOffFromADenyingUser: each denial in a row doubles the wait
// before the wallet's user is asked again, up to MaxWalletRetry; a payment
// starts it over.
func TestWalletBacksOffFromADenyingUser(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 25)
	fw := &fakeWallet{c: n.c, err: errors.New("user denied the spend")}
	now := time.Unix(1_800_000_000, 0)
	w := &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 100_000, Now: func() time.Time { return now }}
	want := DefaultWalletRetry
	for i := 1; i <= 8; i++ {
		if _, _, err := w.Inputs(ctx, 1_000); err == nil || errors.Is(err, ErrWalletWait) || errors.Is(err, ErrWalletHeld) || fw.callCount() != i {
			t.Fatalf("denial %d: %v, %d calls", i, err, fw.callCount())
		}
		// One second short of the wait: left alone. At the wait: asked.
		now = now.Add(want - time.Second)
		if _, _, err := w.Inputs(ctx, 1_000); !errors.Is(err, ErrWalletWait) || fw.callCount() != i {
			t.Fatalf("after denial %d, %s later: %v, %d calls", i, want-time.Second, err, fw.callCount())
		}
		now = now.Add(time.Second)
		if want *= 2; want > MaxWalletRetry {
			want = MaxWalletRetry
		}
	}
	if want != MaxWalletRetry || w.Asked() != 0 {
		t.Fatalf("wait %s, %d sat counted", want, w.Asked())
	}
	// A payment, then a denial: the wait is the first one again.
	fw.mu.Lock()
	fw.err = nil
	fw.mu.Unlock()
	if _, _, err := w.Inputs(ctx, 1_000); err != nil {
		t.Fatal(err)
	}
	fw.mu.Lock()
	fw.err = errors.New("user denied the spend")
	fw.mu.Unlock()
	if _, _, err := w.Inputs(ctx, 1_000); err == nil {
		t.Fatal("denied payment passed")
	}
	now = now.Add(DefaultWalletRetry)
	calls := fw.callCount()
	if _, _, err := w.Inputs(ctx, 1_000); errors.Is(err, ErrWalletWait) || fw.callCount() != calls+1 {
		t.Fatalf("the wait did not start over after a payment: %v", err)
	}
}

// TestWalletRecord: the amount asked and the hold go to the station's state
// before the wallet is asked, so that a process that dies while the wallet
// answers comes back held; a wallet given a record with a hold asks nothing.
func TestWalletRecord(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 26)
	d := keys.LabDeriver("payer")
	type kept struct {
		rec     station.WalletRecord
		durable bool
		calls   int // wallet calls made when the record was kept
	}
	var log []kept
	var saveErr error
	fw := &fakeWallet{c: n.c}
	keep := func(rec station.WalletRecord, durable bool) error {
		log = append(log, kept{rec, durable, fw.calls}) // fw.mu is not held here: Inputs runs on this goroutine
		if durable {
			return saveErr
		}
		return nil
	}
	w := &Wallet{D: d, W: fw, Budget: 100_000}
	w.Record(station.WalletRecord{AskedSat: 40_000}, keep)
	if w.Asked() != 40_000 {
		t.Fatalf("asked %d", w.Asked())
	}
	// A payment: held on file before the wallet is called, lifted (not yet
	// saved: the station saves it with the coin) after.
	if _, _, err := w.Inputs(ctx, 7_000); err != nil {
		t.Fatal(err)
	}
	if len(log) != 2 || !log[0].durable || log[0].calls != 0 || log[0].rec.Hold == nil || log[0].rec.Hold.Sat != 7_000 ||
		!strings.HasPrefix(log[0].rec.Hold.KeyID, KeyIDPrefix) || log[0].rec.AskedSat != 47_000 ||
		log[1].durable || log[1].rec.Hold != nil || log[1].rec.AskedSat != 47_000 {
		t.Fatalf("records kept around a payment: %+v", log)
	}
	// The record cannot be saved: the wallet is not asked, nothing counted.
	log, saveErr = nil, errors.New("disk full")
	calls := fw.callCount()
	if _, _, err := w.Inputs(ctx, 7_000); err == nil || fw.callCount() != calls || w.Asked() != 47_000 || w.Held() != nil {
		t.Fatalf("record not saved: %v, %d calls, asked %d", err, fw.callCount()-calls, w.Asked())
	}
	saveErr = nil
	// A denial: counted and held while asked, both undone on file after.
	log = nil
	fw.err = errors.New("user denied the spend")
	if _, _, err := w.Inputs(ctx, 7_000); err == nil {
		t.Fatal("denied")
	}
	if len(log) != 2 || log[0].rec.Hold == nil || !log[1].durable || log[1].rec.Hold != nil || log[1].rec.AskedSat != 47_000 {
		t.Fatalf("records kept around a denial: %+v", log)
	}
	// A lost answer: the hold stays on file with its reason, and the budget
	// counts the amount.
	log = nil
	w.failed = time.Time{}
	fw.err = errors.New("connection reset by peer")
	_, _, err := w.Inputs(ctx, 7_000)
	last := log[len(log)-1]
	if !errors.Is(err, ErrWalletHeld) || !last.durable || last.rec.Hold == nil || last.rec.AskedSat != 54_000 || !strings.Contains(last.rec.Hold.Why, "connection reset") {
		t.Fatalf("records kept around a lost answer: %v %+v", err, log)
	}
	// A new process: the record on file holds it, whatever the wallet would
	// answer now, and the budget still counts what was asked before.
	fw2 := &fakeWallet{c: n.c}
	w2 := &Wallet{D: d, W: fw2, Budget: 100_000}
	w2.Record(last.rec, keep)
	if _, _, err := w2.Inputs(ctx, 7_000); !errors.Is(err, ErrWalletHeld) || fw2.callCount() != 0 || !strings.Contains(err.Error(), last.rec.Hold.KeyID) {
		t.Fatalf("held after a restart: %v, %d calls", err, fw2.callCount())
	}
	// The operator cleared the hold: asked again, within what is left.
	w3 := &Wallet{D: d, W: fw2, Budget: 60_000}
	w3.Record(station.WalletRecord{AskedSat: last.rec.AskedSat}, keep)
	if _, _, err := w3.Inputs(ctx, 7_000); !errors.Is(err, ErrBudget) || fw2.callCount() != 0 {
		t.Fatalf("budget across a restart: %v", err)
	}
	if _, _, err := w3.Inputs(ctx, 6_000); err != nil || w3.Asked() != 60_000 {
		t.Fatalf("within the budget: %v", err)
	}
}

// TestWalletDown: a wallet nothing listens for was asked nothing: no amount
// is counted, no hold is kept, and the station waits for it
// (station.ErrNotAnswered), so a period it was to pay is not given up. A
// connection that broke later may have carried the request, and holds.
func TestWalletDown(t *testing.T) {
	w, err := OpenWallet("json+http://127.0.0.1:1", false, keys.LabDeriver("payer"), 5_000, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := OpenWallet("http://127.0.0.1:1", false, keys.LabDeriver("payer"), 5_000, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range []*Wallet{w, wire} {
		for i := 0; i < 2; i++ {
			if _, _, err := w.Inputs(t.Context(), 1_000); !errors.Is(err, ErrWalletDown) || !errors.Is(err, station.ErrNotAnswered) {
				t.Fatal(err)
			}
		}
		if w.Asked() != 0 || w.Held() != nil {
			t.Fatalf("%d sat counted, hold %+v", w.Asked(), w.Held())
		}
	}
	n := newNetwork(t, 27)
	fw := &fakeWallet{c: n.c, err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}
	w = &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 5_000}
	if _, _, err := w.Inputs(t.Context(), 1_000); !errors.Is(err, ErrWalletHeld) || errors.Is(err, station.ErrNotAnswered) {
		t.Fatal(err)
	}
}

// TestWalletNetwork: no payment is asked of a wallet that has not named the
// chain's network. At start a wrong answer is refused; a wallet that does
// not answer is not, and is asked again before its first payment, once for
// all channels.
func TestWalletNetwork(t *testing.T) {
	for _, tc := range []struct {
		network sdkwallet.Network
		err     error
		want    sdkwallet.Network
		start   bool  // CheckNetwork takes it
		pay     error // what Inputs answers
	}{
		{sdkwallet.NetworkTestnet, nil, sdkwallet.NetworkTestnet, true, nil},
		{sdkwallet.NetworkMainnet, nil, sdkwallet.NetworkTestnet, false, ErrWalletNetwork},
		{sdkwallet.NetworkMainnet, nil, sdkwallet.NetworkMainnet, true, nil},
		{sdkwallet.NetworkTestnet, nil, sdkwallet.NetworkMainnet, false, ErrWalletNetwork},
		{"", nil, sdkwallet.NetworkTestnet, true, ErrWalletDown},
		{sdkwallet.NetworkTestnet, errors.New("locked"), sdkwallet.NetworkTestnet, true, ErrWalletDown},
	} {
		fw := &fakeWallet{c: newNetwork(t, 28).c, network: tc.network, err: tc.err}
		w := &Wallet{D: keys.LabDeriver("payer"), W: fw, Budget: 5_000, net: &walletNetwork{want: tc.want}}
		if err := w.CheckNetwork(t.Context()); (err == nil) != tc.start {
			t.Errorf("%q (%v), want %s: at start %v", tc.network, tc.err, tc.want, err)
		}
		if _, _, err := w.Inputs(t.Context(), 1_000); !errors.Is(err, tc.pay) {
			t.Errorf("%q (%v), want %s: a payment: %v", tc.network, tc.err, tc.want, err)
		}
		if tc.pay == nil {
			continue
		}
		if fw.calls != 0 || w.Asked() != 0 || w.Held() != nil {
			t.Fatalf("%q: %d payments asked, %d sat counted, hold %+v", tc.network, fw.calls, w.Asked(), w.Held())
		}
		// Right by now: the next payment is made, on every channel.
		fw.mu.Lock()
		fw.network, fw.err = tc.want, nil
		fw.mu.Unlock()
		for _, x := range []*Wallet{w, w.ForChannel()} {
			if _, _, err := x.Inputs(t.Context(), 1_000); err != nil {
				t.Fatalf("once it answers: %v", err)
			}
		}
	}
	w := &Wallet{D: keys.LabDeriver("payer"), Budget: 5, Life: t.Context()}
	w.rec.AskedSat = 3
	if x := w.ForChannel(); x.Budget != 5 || x.Life == nil || x.Asked() != 0 {
		t.Errorf("another channel's wallet: %+v", x)
	}
}

// muteWallet takes the connection and does not answer getNetwork (locked).
type muteWallet struct{ sdkwallet.Interface }

func (muteWallet) GetNetwork(ctx context.Context, _ any, _ string) (*sdkwallet.GetNetworkResult, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestWalletMute: one step that asks a mute wallet for many payments waits
// once, not once for each.
func TestWalletMute(t *testing.T) {
	w := &Wallet{D: keys.LabDeriver("payer"), W: muteWallet{}, Budget: 1 << 40, Life: t.Context(), net: &walletNetwork{want: sdkwallet.NetworkMainnet}}
	from := time.Now()
	for i := 0; i < 40; i++ {
		if _, _, err := w.Inputs(t.Context(), 1_000); !errors.Is(err, ErrWalletNoNetwork) || !errors.Is(err, station.ErrNotAnswered) {
			t.Fatal(err)
		}
	}
	if d := time.Since(from); d > 8*callWait {
		t.Fatalf("40 asks in one step held the caller %s", d)
	}
}
