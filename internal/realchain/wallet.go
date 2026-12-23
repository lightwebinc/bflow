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
)

// Originator names bflow to a wallet.
const Originator = "bflow"

// MaxPaymentBytes bounds the Atomic BEEF a wallet answers a payment with.
const MaxPaymentBytes = 4 << 20

// DefaultWalletTimeout bounds one payment: a wallet may wait on its user.
const DefaultWalletTimeout = 2 * time.Minute

// DefaultWalletRetry is the wait after a payment the wallet refused before
// it is asked again.
const DefaultWalletRetry = 30 * time.Second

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
// The wallet is asked for at most Budget satoshis over this value's life.
// Every request counts against the budget before the wallet is asked, and
// the amount is given back only when the wallet's answer is one known to
// come before any spend (Denied). Any other failure (a payment the wallet
// could not finish sending, a wait that ended, a connection that broke, an
// answer that is not the payment asked for, an error this package does not
// know) may have left a payment behind: the amount stays counted and no
// later payment is asked for until the process is restarted.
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

	mu     sync.Mutex
	asked  uint64
	held   error
	failed time.Time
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

// denials are the answers taken as "the wallet spent nothing": its user
// said no, or it does not hold the coin. They are matched in the error's
// text, lower case. The list is short on purpose: an answer that is not on
// it is treated as a payment that may exist.
var denials = []string{"user denied", "denied by the user", "permission denied", "werr_insufficient_funds"}

// Denied reports whether a wallet's error is one known to come before any
// spend.
func Denied(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, d := range denials {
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
	return w.asked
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
	case w.held != nil:
		return nil, nil, w.held
	case sats == 0 || sats > contract.MaxMoneySat:
		return nil, nil, fmt.Errorf("%w: %d sat", ErrPayment, sats)
	case sats > w.Budget || w.asked > w.Budget-sats:
		return nil, nil, fmt.Errorf("%w: %d sat asked, %d of %d already taken", ErrBudget, sats, w.asked, w.Budget)
	case !w.failed.IsZero() && w.now().Sub(w.failed) < orDefault(w.Retry, DefaultWalletRetry):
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

	// Counted before the wallet is asked: from here on the amount is given
	// back only on an answer known to come before any spend.
	w.asked += sats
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
			w.asked -= sats
			w.failed = w.now()
			return nil, nil, fmt.Errorf("realchain: wallet: %w", err)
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
	if w.Keep != nil {
		w.Keep(tx)
	}
	w.note("wallet paid %d sat in %s output 0, key id %q (change of the funding goes to %q)", sats, pay.Txid, id, id+" change")
	return []settle.WalletInput{{Tx: tx, Vout: 0, KeyID: id, Counterparty: keys.Anyone()}}, change, nil
}

// hold stops every later payment and returns why.
func (w *Wallet) hold(format string, args ...any) error {
	w.held = fmt.Errorf("%w: %s", ErrWalletHeld, fmt.Sprintf(format, args...))
	w.note("%v", w.held)
	return w.held
}
