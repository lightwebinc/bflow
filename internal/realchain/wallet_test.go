package realchain

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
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
