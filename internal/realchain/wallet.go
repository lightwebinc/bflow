package realchain

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	sdkwallet "github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/walletfund"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// Originator names bflow to a wallet.
const Originator = "bflow"

// MaxPaymentBytes bounds the Atomic BEEF a wallet answers a payment with.
const MaxPaymentBytes = 4 << 20

// DefaultWalletTimeout bounds one payment: a wallet may wait on its user.
const DefaultWalletTimeout = 2 * time.Minute

// DefaultWalletRetry is the wait after a payment the wallet denied before it
// is asked again. Each denial in a row doubles the wait, up to
// MaxWalletRetry; a payment starts it over.
const DefaultWalletRetry = 30 * time.Second

// MaxWalletRetry caps the wait between two requests a wallet's user keeps
// denying.
const MaxWalletRetry = 10 * time.Minute

// Wallet refusals, testable with errors.Is.
var (
	// ErrBudget refuses a payment that would take more from the wallet than
	// the operator allowed.
	ErrBudget = errors.New("realchain: wallet budget reached")
	// ErrWalletWait refuses to ask a wallet again so soon after it said no.
	ErrWalletWait = errors.New("realchain: waiting before asking the wallet again")
	// ErrWalletHeld is a wallet that may have paid without this process
	// holding the payment. Nothing more is asked of it until an operator has
	// looked: asking again could pay twice.
	ErrWalletHeld = errors.New("realchain: the wallet may have paid and the payment is not held; not asking again")
	// ErrPayment is a payment that is not what was asked for.
	ErrPayment = errors.New("realchain: the wallet's payment is not the one asked for")
)

// KeyIDPrefix starts the key id of every coin a Wallet asks for. The coin is
// a P2PKH output to the payer's own key derived under that id with
// counterparty anyone; funding change goes to the id followed by " change".
const KeyIDPrefix = "bflow wallet "

// Wallet is station.Wallet over a BRC-100 wallet: for each leg it has the
// wallet pay one output to a fresh key of the payer's own derivation
// (walletfund.Pay: createAction, the wallet picks its coins, pays its fee
// and keeps its change), and hands that output to the leg as its input.
//
// The wallet is asked for at most Budget satoshis. Every request counts
// against the budget before the wallet is asked, and the amount is given
// back only when the wallet's answer is one known to come before any spend
// (Denied). Any other failure (a payment the wallet could not finish
// sending, a wait that ended, a connection that broke, an answer that is
// not the payment asked for, an error this package does not know) may have
// left a payment behind: the amount stays counted and a hold stops every
// later request.
//
// The amount asked and the hold are a station.WalletRecord. A station that
// keeps state gives the record on file and the way to keep it (Record);
// the hold is then written before the wallet is asked, so that a process
// that dies while the wallet answers comes back held, and both outlive a
// restart. Only an operator clears a hold (station.Config.ClearWalletHold).
type Wallet struct {
	// D derives the payer's keys.
	D keys.Deriver
	// W is the wallet (jsonwallet.Open).
	W sdkwallet.Interface
	// Budget is the most satoshis the wallet is asked for; zero refuses
	// every payment.
	Budget uint64
	// Keep, when set, is given each payment so its spender can be sent in
	// Extended Format (Chain.Remember).
	Keep func(*transaction.Transaction)
	// Note receives a line an operator should see: each payment with its
	// txid and key id (optional).
	Note func(format string, args ...any)
	// Timeout and Retry default to DefaultWalletTimeout and
	// DefaultWalletRetry.
	Timeout, Retry time.Duration
	// Now is the clock (default time.Now).
	Now func() time.Time

	mu      sync.Mutex
	rec     station.WalletRecord
	keep    func(rec station.WalletRecord, durable bool) error
	failed  time.Time
	denials int // in a row
}

var _ station.RecordedWallet = (*Wallet)(nil)

// Record implements station.RecordedWallet: rec is what the state file
// holds, keep puts a new record there.
func (w *Wallet) Record(rec station.WalletRecord, keep func(rec station.WalletRecord, durable bool) error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rec, w.keep = copyRecord(rec), keep
}

func copyRecord(r station.WalletRecord) station.WalletRecord {
	if r.Hold != nil {
		h := *r.Hold
		r.Hold = &h
	}
	return r
}

// put hands the record to the station; durable asks for it to be on disk
// before put returns.
func (w *Wallet) put(durable bool) error {
	if w.keep == nil {
		return nil
	}
	return w.keep(copyRecord(w.rec), durable)
}

// heldErr is the refusal a hold answers every request with.
func (w *Wallet) heldErr() error {
	h := w.rec.Hold
	return fmt.Errorf("%w: %s (asked at %s for %d sat to key id %q)", ErrWalletHeld, h.Why, h.At, h.Sat, h.KeyID)
}

// wait is how long after a denial the wallet is left alone: doubling with
// each denial in a row, capped.
func (w *Wallet) wait() time.Duration {
	d := orDefault(w.Retry, DefaultWalletRetry)
	for i := 1; i < w.denials && d < MaxWalletRetry; i++ {
		d *= 2
	}
	return min(d, MaxWalletRetry)
}

func (w *Wallet) note(format string, args ...any) {
	if w.Note != nil {
		w.Note(format, args...)
	}
}

func (w *Wallet) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

// A wallet's transports carry no error code of their own (a status and a
// text), so a denial is told by its text, and narrowly: the wallet
// toolbox's code for "not enough funds", exactly as it spells it, and the
// two phrasings of a user's own "no". Anything else that merely says
// "denied" (an operating system's "permission denied", a gate's "access
// denied") is not on the list: an answer that is not on it is treated as a
// payment that may exist.
const codeInsufficientFunds = "WERR_INSUFFICIENT_FUNDS"

var userDenials = []string{"user denied", "denied by the user"}

// Denied reports whether a wallet's error is one known to come before any
// spend.
func Denied(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, codeInsufficientFunds) {
		return true
	}
	msg = strings.ToLower(msg)
	for _, d := range userDenials {
		if strings.Contains(msg, d) {
			return true
		}
	}
	return false
}

// Asked is how many satoshis count against the budget: what the wallet
// paid, and what it may have paid.
func (w *Wallet) Asked() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.rec.AskedSat
}

// Held is the hold, if any.
func (w *Wallet) Held() *station.WalletHold {
	w.mu.Lock()
	defer w.mu.Unlock()
	return copyRecord(w.rec).Hold
}

// Inputs has the wallet pay sats to a fresh key of the payer and returns
// that output, with a change script under the same derivation.
func (w *Wallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w == nil || w.D == nil || w.W == nil {
		return nil, nil, fmt.Errorf("%w: wallet", ErrConfig)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.rec.Hold != nil:
		return nil, nil, w.heldErr()
	case sats == 0 || sats > contract.MaxMoneySat:
		return nil, nil, fmt.Errorf("%w: %d sat", ErrPayment, sats)
	case sats > w.Budget || w.rec.AskedSat > w.Budget-sats:
		return nil, nil, fmt.Errorf("%w: %d sat asked, %d of %d already taken", ErrBudget, sats, w.rec.AskedSat, w.Budget)
	case !w.failed.IsZero() && w.now().Sub(w.failed) < w.wait():
		return nil, nil, ErrWalletWait
	}
	var r [8]byte
	if _, err := rand.Read(r[:]); err != nil {
		return nil, nil, err
	}
	id := KeyIDPrefix + hex.EncodeToString(r[:])
	pub, err := w.D.DerivePublicKey(id, keys.Anyone(), true)
	if err != nil {
		return nil, nil, err
	}
	lock, err := settle.P2PKH(pub)
	if err != nil {
		return nil, nil, err
	}
	cpub, err := w.D.DerivePublicKey(id+" change", keys.Anyone(), true)
	if err != nil {
		return nil, nil, err
	}
	change, err := settle.P2PKH(cpub)
	if err != nil {
		return nil, nil, err
	}

	// Counted, and held, before the wallet is asked, and on file before it
	// is asked when a station keeps the record: from here on the amount is
	// given back, and the hold lifted, only on an answer known to come
	// before any spend or on the payment asked for. A process that dies in
	// between comes back held.
	w.rec.AskedSat += sats
	w.rec.Hold = &station.WalletHold{KeyID: id, Sat: sats, At: w.now().UTC().Format(time.RFC3339), Why: "the wallet was asked and no answer is on file"}
	if err := w.put(true); err != nil {
		w.rec.AskedSat -= sats
		w.rec.Hold = nil
		_ = w.put(false)
		return nil, nil, fmt.Errorf("realchain: the wallet is not asked: its record could not be saved: %w", err)
	}
	pctx, cancel := context.WithTimeout(ctx, orDefault(w.Timeout, DefaultWalletTimeout))
	defer cancel()
	pay, err := walletfund.Pay(pctx, w.W, Originator, lock, sats, "bflow channel deposit")
	if err != nil {
		var pending *walletfund.PendingError
		switch {
		case errors.As(err, &pending):
			return nil, nil, w.hold("the wallet made payment %s of %d sat to key id %q and could not finish sending it: %v", pending.Txid, sats, id, err)
		case pctx.Err() != nil:
			// The wallet may still pay after the wait ended.
			return nil, nil, w.hold("the wait for the wallet ended (%v); if it paid, %d sat is at key id %q", pctx.Err(), sats, id)
		case Denied(err):
			w.rec.AskedSat -= sats
			w.rec.Hold = nil
			_ = w.put(true) // if this save fails, the file still says held
			w.failed = w.now()
			w.denials++
			return nil, nil, fmt.Errorf("realchain: wallet (asked again in %s at the earliest): %w", w.wait(), err)
		}
		// A broken connection, or an error not known to come before a
		// spend: the request may have reached the wallet and been paid.
		return nil, nil, w.hold("the wallet did not answer with a payment (%v); if it paid, %d sat is at key id %q", err, sats, id)
	}
	// The wallet has paid: anything wrong with what it answered leaves coin
	// at the key and stops further payments.
	if len(pay.BEEF) == 0 {
		return nil, nil, w.hold("the wallet made payment %s of %d sat to key id %q and answered no transaction", pay.Txid, sats, id)
	}
	if err := guard.CheckBEEF(pay.BEEF, MaxPaymentBytes); err != nil {
		return nil, nil, w.hold("the wallet's payment %s to key id %q: %v", pay.Txid, id, err)
	}
	tx, err := transaction.NewTransactionFromBEEF(pay.BEEF)
	if err != nil {
		return nil, nil, w.hold("the wallet's payment %s to key id %q does not parse: %v", pay.Txid, id, err)
	}
	if tx.TxID().String() != pay.Txid || len(tx.Outputs) == 0 || tx.Outputs[0].LockingScript == nil ||
		!bytes.Equal(*tx.Outputs[0].LockingScript, *lock) || tx.Outputs[0].Satoshis != sats {
		return nil, nil, w.hold("%v: transaction %s, asked for %d sat to key id %q at output 0", ErrPayment, pay.Txid, sats, id)
	}
	// The payment is held. The record goes to the station unsaved: the
	// station saves it together with the coin, so the file never shows the
	// hold lifted without the coin.
	w.rec.Hold = nil
	_ = w.put(false)
	w.failed, w.denials = time.Time{}, 0
	if w.Keep != nil {
		w.Keep(tx)
	}
	w.note("wallet paid %d sat in %s output 0, key id %q (change of the funding goes to %q)", sats, pay.Txid, id, id+" change")
	return []settle.WalletInput{{Tx: tx, Vout: 0, KeyID: id, Counterparty: keys.Anyone()}}, change, nil
}

// hold stops every later payment and returns why. The hold was set before
// the wallet was asked; this gives it its reason and saves it.
func (w *Wallet) hold(format string, args ...any) error {
	w.rec.Hold.Why = fmt.Sprintf(format, args...)
	_ = w.put(true)
	err := w.heldErr()
	w.note("%v", err)
	return err
}
