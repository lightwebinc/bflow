package realchain

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"slices"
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
	// ErrWalletAsked is a payment the wallet was asked for and has not
	// answered yet. Ask again.
	ErrWalletAsked = fmt.Errorf("realchain: the wallet was asked: %w", station.ErrNotAnswered)
	// ErrWalletDown is a wallet that could not be reached, or did not say
	// which network it is on: no payment was asked of it. Ask again.
	ErrWalletDown = fmt.Errorf("realchain: the wallet cannot be reached: %w", station.ErrNotReached)
	// ErrWalletNetwork is a wallet that says it is on another network than
	// the chain's. Nothing is asked of it.
	ErrWalletNetwork = errors.New("wallet: it is on the wrong network")
	// ErrWalletNoNetwork is a wallet that has not said yet which network it
	// is on. No payment was asked of it. Ask again.
	ErrWalletNoNetwork = fmt.Errorf("realchain: the wallet has not said which network it is on: %w", station.ErrNotAnswered)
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
// (Denied), or no connection to it could be made (ErrWalletDown). Any other failure (a payment the wallet could not finish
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

	// Life, when set, is the daemon's own context: the wallet is asked on
	// its own until Life or Timeout ends, and Inputs does not wait for it.
	// Without it Inputs waits, until its caller's context or Timeout ends.
	Life context.Context

	// net is the wallet's network, asked before its first payment
	// (OpenWallet sets it; nil asks nothing).
	net *walletNetwork

	mu      sync.Mutex
	ask     *walletAsk // the payment out, or answered and not taken yet
	rec     station.WalletRecord
	keep    func(rec station.WalletRecord, durable bool) error
	told    func() // OnAnswer
	failed  time.Time
	denials int // in a row
}

var _ station.AnsweringWallet = (*Wallet)(nil)

// OnAnswer implements station.AnsweringWallet. It is not called once Life has
// ended: a daemon that stops collects its wallets itself.
func (w *Wallet) OnAnswer(answered func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.told = answered
}

// Record implements station.RecordedWallet: rec is what the state file
// holds, keep puts a new record there.
func (w *Wallet) Record(rec station.WalletRecord, keep func(rec station.WalletRecord, durable bool) error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rec, w.keep = copyRecord(rec), keep
	for _, c := range w.rec.Coins {
		if tx, _, err := readCoin(c); err == nil && w.Keep != nil {
			w.Keep(tx)
		}
	}
}

func copyRecord(r station.WalletRecord) station.WalletRecord {
	if r.Hold != nil {
		h := *r.Hold
		r.Hold = &h
	}
	r.Coins = slices.Clone(r.Coins)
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

// unreached reports whether a wallet's error is this host's own failure to
// connect to it (nothing listens): the request never left. A dial inside
// the wallet comes back as text and is not one.
func unreached(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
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

// walletAsk is a payment the wallet was asked for.
type walletAsk struct {
	id     string
	sats   uint64
	lock   *script.Script
	change *script.Script
	done   chan struct{} // closed once pay, err and ended are set
	pay    *walletfund.Payment
	err    error
	ended  error // the wait for the wallet ended (its context's error)
}

func (a *walletAsk) answered(wait time.Duration) bool {
	select {
	case <-a.done:
		return true
	default:
	}
	if wait <= 0 {
		return false
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-a.done:
		return true
	case <-t.C:
		return false
	}
}

// walletCheck is how long a wallet has to name its network.
const walletCheck = 15 * time.Second

// walletNetwork is the check that a wallet is on the chain's network, one
// for all channels over the wallet.
type walletNetwork struct {
	want sdkwallet.Network

	mu  sync.Mutex
	ok  bool          // it named want: not asked again
	out chan struct{} // the question out, closed when it has ended; nil for none
	err error         // how it ended
}

// ready is nil once the wallet has named the chain's network. It asks when
// no question is out, and waits as Inputs does: with w.Life set callWait at
// most, else until the answer. With w.Life set only the caller that asks
// waits: the others, one for each payment of a step, do not. A question that
// ended badly is reported once and then asked again: the wallet may be up, or
// on its network, by then.
func (n *walletNetwork) ready(ctx context.Context, w *Wallet) error {
	if n == nil {
		return nil
	}
	n.mu.Lock()
	if n.ok {
		n.mu.Unlock()
		return nil
	}
	life, wait := ctx, walletCheck
	if w.Life != nil {
		life, wait = w.Life, callWait
	}
	switch {
	case n.out == nil:
		n.out = make(chan struct{})
		go n.ask(life, w.W, n.out)
	case w.Life != nil:
		wait = 0
	}
	out := n.out
	n.mu.Unlock()
	if wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-out:
		case <-t.C:
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	select {
	case <-out:
		if n.out == out {
			n.out = nil
		}
		return n.err
	default:
		return ErrWalletNoNetwork
	}
}

func (n *walletNetwork) ask(ctx context.Context, w sdkwallet.Interface, out chan struct{}) {
	ctx, cancel := context.WithTimeout(ctx, walletCheck)
	defer cancel()
	r, err := w.GetNetwork(ctx, nil, Originator)
	n.mu.Lock()
	defer n.mu.Unlock()
	defer close(out)
	switch {
	case err != nil:
		n.err = fmt.Errorf("%w: %w: %w", ErrWalletDown, ErrWalletNoNetwork, err)
	case r == nil || r.Network == "":
		n.err = fmt.Errorf("%w: %w", ErrWalletDown, ErrWalletNoNetwork)
	case r.Network != n.want:
		n.err = fmt.Errorf("%w: it says %s, and this chain is paid from a %s wallet only", ErrWalletNetwork, r.Network, n.want)
	default:
		n.ok, n.err = true, nil
	}
}

// CheckNetwork asks the wallet for its network, at start, and refuses one
// that is on another than the chain's. One that does not answer is noted
// and asked again before the first payment (Inputs): no payment is asked of
// a wallet that has not named the right network.
func (w *Wallet) CheckNetwork(ctx context.Context) error {
	err := w.net.ready(ctx, &Wallet{W: w.W}) // no Life: wait for the answer
	if err == nil || errors.Is(err, ErrWalletNetwork) {
		return err
	}
	w.note("%v; it is asked again before the first payment (start it, and unlock it if it is locked)", err)
	return nil
}

// Inputs has the wallet pay sats to a fresh key of the payer and returns
// that output, with a change script under the same derivation. A coin the
// wallet paid before that no payment took, and that covers sats, is used
// first (it may hold more).
//
// With Life set, Inputs waits for the wallet callWait at most and then
// returns ErrWalletAsked: the wallet has until its timeout, and a later
// Inputs or Collect takes the answer. One payment at most is out.
func (w *Wallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w == nil || w.D == nil || w.W == nil {
		return nil, nil, fmt.Errorf("%w: wallet", ErrConfig)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	// A caller that is stopping: nothing is counted, held or asked.
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if w.ask != nil {
		if !w.ask.answered(0) {
			return nil, nil, fmt.Errorf("%w (%d sat to key id %q)", ErrWalletAsked, w.ask.sats, w.ask.id)
		}
		if err := w.answer(); err != nil {
			return nil, nil, err
		}
		_ = w.put(false) // saved with the coin taken below, or by the step
	}
	if sats == 0 || sats > contract.MaxMoneySat {
		return nil, nil, fmt.Errorf("%w: %d sat", ErrPayment, sats)
	}
	if ins, change, err := w.take(sats); ins != nil || err != nil {
		return ins, change, err
	}
	switch {
	case w.rec.Hold != nil:
		return nil, nil, w.heldErr()
	case sats > w.Budget || w.rec.AskedSat > w.Budget-sats:
		return nil, nil, fmt.Errorf("%w: %d sat asked, %d of %d already taken", ErrBudget, sats, w.rec.AskedSat, w.Budget)
	case !w.failed.IsZero() && w.now().Sub(w.failed) < w.wait():
		return nil, nil, ErrWalletWait
	}
	// Before anything is counted or held: this asks for no payment.
	if err := w.net.ready(ctx, w); err != nil {
		return nil, nil, err
	}
	var r [8]byte
	if _, err := rand.Read(r[:]); err != nil {
		return nil, nil, err
	}
	a := &walletAsk{id: KeyIDPrefix + hex.EncodeToString(r[:]), sats: sats, done: make(chan struct{})}
	pub, err := w.D.DerivePublicKey(a.id, keys.Anyone(), true)
	if err != nil {
		return nil, nil, err
	}
	if a.lock, err = settle.P2PKH(pub); err != nil {
		return nil, nil, err
	}
	cpub, err := w.D.DerivePublicKey(a.id+" change", keys.Anyone(), true)
	if err != nil {
		return nil, nil, err
	}
	if a.change, err = settle.P2PKH(cpub); err != nil {
		return nil, nil, err
	}

	// Counted, and held, before the wallet is asked, and on file before it
	// is asked when a station keeps the record: from here on the amount is
	// given back, and the hold lifted, only on an answer known to come
	// before any spend or on the payment asked for. A process that dies in
	// between comes back held.
	w.rec.AskedSat += sats
	w.rec.Hold = &station.WalletHold{KeyID: a.id, Sat: sats, At: w.now().UTC().Format(time.RFC3339), Why: "the wallet was asked and no answer is on file"}
	if err := w.put(true); err != nil {
		w.rec.AskedSat -= sats
		w.rec.Hold = nil
		_ = w.put(false)
		return nil, nil, fmt.Errorf("realchain: the wallet is not asked: its record could not be saved: %w", err)
	}
	w.ask = a
	if w.Life != nil {
		// Not the caller's context: a step or a request that ends does not
		// end the time the wallet's user has.
		go func(life context.Context, told func()) {
			w.pay(life, a)
			if told != nil && life.Err() == nil {
				told()
			}
		}(w.Life, w.told)
		if !a.answered(callWait) {
			return nil, nil, fmt.Errorf("%w (%d sat to key id %q)", ErrWalletAsked, sats, a.id)
		}
	} else {
		w.pay(ctx, a)
	}
	if err := w.answer(); err != nil {
		return nil, nil, err
	}
	return w.take(sats)
}

// pay asks the wallet for a, on its own.
func (w *Wallet) pay(ctx context.Context, a *walletAsk) {
	defer close(a.done)
	pctx, cancel := context.WithTimeout(ctx, orDefault(w.Timeout, DefaultWalletTimeout))
	defer cancel()
	a.pay, a.err = walletfund.Pay(pctx, w.W, Originator, a.lock, a.sats, "bflow channel deposit")
	a.ended = pctx.Err()
}

// Collect implements station.LateWallet.
func (w *Wallet) Collect(wait time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.ask == nil {
		return false
	}
	if !w.ask.answered(wait) {
		return true
	}
	if w.answer() == nil {
		_ = w.put(true) // the coin, and the hold lifted, in one save
	}
	return false
}

// take is the smallest coin on record that covers sats, no longer on
// record; none is nil and no error. The record goes to the station unsaved:
// the station saves it together with the coin, so the file never shows the
// hold lifted without the coin.
func (w *Wallet) take(sats uint64) ([]settle.WalletInput, *script.Script, error) {
	at := -1
	for i, c := range w.rec.Coins {
		if c.Sat >= sats && (at < 0 || c.Sat < w.rec.Coins[at].Sat) {
			at = i
		}
	}
	if at < 0 {
		return nil, nil, nil
	}
	c := w.rec.Coins[at]
	tx, change, err := readCoin(c)
	if err != nil {
		return nil, nil, fmt.Errorf("realchain: the wallet coin on file at key id %q: %w", c.KeyID, err)
	}
	w.rec.Coins = slices.Delete(w.rec.Coins, at, at+1)
	_ = w.put(false)
	return []settle.WalletInput{{Tx: tx, Vout: c.Vout, KeyID: c.KeyID, Counterparty: keys.Anyone()}}, change, nil
}

func readCoin(c station.WalletCoin) (*transaction.Transaction, *script.Script, error) {
	raw, err := hex.DecodeString(c.Tx)
	if err != nil {
		return nil, nil, err
	}
	tx, err := guard.ParseTransaction(raw, MaxPaymentBytes)
	if err != nil {
		return nil, nil, err
	}
	if int(c.Vout) >= len(tx.Outputs) || tx.Outputs[c.Vout].Satoshis != c.Sat {
		return nil, nil, fmt.Errorf("%w: output %d does not hold %d sat", ErrPayment, c.Vout, c.Sat)
	}
	change, err := script.NewFromHex(c.Change)
	return tx, change, err
}

// answer takes the wallet's answer to the payment out: the coin goes on
// record and the hold is lifted, or the reason why not is returned.
func (w *Wallet) answer() error {
	a := w.ask
	w.ask = nil
	id, sats, pay, err := a.id, a.sats, a.pay, a.err
	if err != nil {
		var pending *walletfund.PendingError
		switch {
		case errors.As(err, &pending):
			return w.hold("the wallet made payment %s of %d sat to key id %q and could not finish sending it: %v", pending.Txid, sats, id, err)
		case unreached(err):
			w.rec.AskedSat -= sats
			w.rec.Hold = nil
			_ = w.put(true) // if this save fails, the file still says held
			return fmt.Errorf("%w: %w", ErrWalletDown, err)
		case a.ended != nil:
			// The wallet may still pay after the wait ended.
			return w.hold("the wait for the wallet ended (%v); if it paid, %d sat is at key id %q", a.ended, sats, id)
		case Denied(err):
			w.rec.AskedSat -= sats
			w.rec.Hold = nil
			_ = w.put(true) // if this save fails, the file still says held
			w.failed = w.now()
			w.denials++
			return fmt.Errorf("realchain: wallet (asked again in %s at the earliest): %w", w.wait(), err)
		}
		// A broken connection, or an error not known to come before a
		// spend: the request may have reached the wallet and been paid.
		return w.hold("the wallet did not answer with a payment (%v); if it paid, %d sat is at key id %q", err, sats, id)
	}
	// The wallet has paid: anything wrong with what it answered leaves coin
	// at the key and stops further payments.
	if len(pay.BEEF) == 0 {
		return w.hold("the wallet made payment %s of %d sat to key id %q and answered no transaction", pay.Txid, sats, id)
	}
	if err := guard.CheckBEEF(pay.BEEF, MaxPaymentBytes); err != nil {
		return w.hold("the wallet's payment %s to key id %q: %v", pay.Txid, id, err)
	}
	tx, err := transaction.NewTransactionFromBEEF(pay.BEEF)
	if err != nil {
		return w.hold("the wallet's payment %s to key id %q does not parse: %v", pay.Txid, id, err)
	}
	if tx.TxID().String() != pay.Txid || len(tx.Outputs) == 0 || tx.Outputs[0].LockingScript == nil ||
		!bytes.Equal(*tx.Outputs[0].LockingScript, *a.lock) || tx.Outputs[0].Satoshis != sats {
		return w.hold("%v: transaction %s, asked for %d sat to key id %q at output 0", ErrPayment, pay.Txid, sats, id)
	}
	w.rec.Hold = nil
	w.rec.Coins = append(w.rec.Coins, station.WalletCoin{KeyID: id, Sat: sats, Tx: hex.EncodeToString(tx.Bytes()), Change: hex.EncodeToString(*a.change)})
	w.failed, w.denials = time.Time{}, 0
	if w.Keep != nil {
		w.Keep(tx)
	}
	w.note("wallet paid %d sat in %s output 0, key id %q (change of the funding goes to %q)", sats, pay.Txid, id, id+" change")
	return nil
}

// hold stops every later payment and returns why. The hold was set before
// the wallet was asked; this gives it its reason and saves it.
func (w *Wallet) hold(format string, args ...any) error {
	w.rec.Hold.Why = fmt.Sprintf(format, args...) // the hold is the one of the payment out
	_ = w.put(true)
	err := w.heldErr()
	w.note("%v", err)
	return err
}
