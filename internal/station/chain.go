package station

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Chain is what a station needs of a chain: a header source for SPV
// (chaintracker.ChainTracker, never nil: go-sdk would substitute a network
// tracker), submission, Atomic BEEF of a known transaction, and, on the lab
// chain only, mining on demand. labchain.Client implements it over loopback.
//
// This is the broadcast seam (docs/protocol.md "Broadcast and proofs").
// realchain.Chain implements it on a real chain: a broadcaster with the ARC
// interface, a chain view and a header source. The operator's fabric-native
// transaction ingress lane would attach here too. On a real chain Mine is
// refused.
type Chain interface {
	chaintracker.ChainTracker
	Submit(ctx context.Context, raw []byte) (chainhash.Hash, error)
	AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error)
	// Mine mines n blocks. Coinbase: only on the local test chain
	// (development and tests).
	Mine(ctx context.Context, n int) (uint32, error)
}

var _ Chain = (*labchain.Client)(nil)

// Funder mints a lab UTXO to a key: the lab stand-in for a wallet that holds
// coins. Coinbase: only on the local test chain (development and tests).
type Funder interface {
	FundKey(ctx context.Context, pub *ec.PublicKey, sats uint64) (*transaction.Transaction, error)
}

// ChainFunder funds from an in-process lab chain. Coinbase: only on the
// local test chain (development and tests).
type ChainFunder struct{ Chain *labchain.Chain }

// FundKey implements Funder.
func (f ChainFunder) FundKey(_ context.Context, pub *ec.PublicKey, sats uint64) (*transaction.Transaction, error) {
	return f.Chain.FundKey(pub, sats)
}

// FaucetPath is the lab faucet's path on a lab chain server.
const FaucetPath = "/v1/faucet"

// maxFaucetBody bounds a faucet request or response.
const maxFaucetBody = 64 << 10

type faucetReq struct {
	PubKey string `json:"pubkey"`
	Sats   uint64 `json:"sats"`
}

type faucetResp struct {
	Tx string `json:"tx"`
}

// LabChainHandler serves a lab chain's loopback API (labchain.Chain.Handler)
// plus a faucet, POST /v1/faucet {"pubkey":<33-byte hex>,"sats":n} returning
// {"tx":<raw hex>}: a mined lab coin to the key's P2PKH. The faucet mints a
// lab faucet transaction (labchain.Chain.Fund). Faucet: only on the
// local test chain (development and tests); bind it to loopback
// (labchain.Listen).
func LabChainHandler(c *labchain.Chain) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", c.Handler())
	mux.HandleFunc("POST "+FaucetPath, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, maxFaucetBody+1))
		if err != nil || len(body) > maxFaucetBody {
			http.Error(w, "body", http.StatusBadRequest)
			return
		}
		if _, err := canon.ParseLoose(body, canon.Limits{MaxBytes: maxFaucetBody, MaxDepth: 2, MaxMembers: 4}); err != nil {
			http.Error(w, "body", http.StatusBadRequest)
			return
		}
		var req faucetReq
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, "body", http.StatusBadRequest)
			return
		}
		pub, err := keys.ParsePubKeyHex(req.PubKey)
		if err != nil || req.Sats < 1 || req.Sats > contract.MaxMoneySat {
			http.Error(w, "pubkey or sats", http.StatusBadRequest)
			return
		}
		tx, err := c.FundKey(pub, req.Sats)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		b, _ := json.Marshal(faucetResp{Tx: hex.EncodeToString(tx.Bytes())})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	return mux
}

// FaucetClient funds keys from a lab chain server's faucet over loopback.
// Coinbase: only on the local test chain (development and tests).
type FaucetClient struct {
	base string
	hc   *http.Client
}

// NewFaucetClient refuses anything but a loopback IP literal.
func NewFaucetClient(hostport string) (*FaucetClient, error) {
	if err := labchain.CheckLoopback(hostport); err != nil {
		return nil, err
	}
	return &FaucetClient{base: "http://" + hostport, hc: &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// FundKey implements Funder.
func (f *FaucetClient) FundKey(ctx context.Context, pub *ec.PublicKey, sats uint64) (*transaction.Transaction, error) {
	b, _ := json.Marshal(faucetReq{PubKey: keys.PubKeyHex(pub), Sats: sats})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.base+FaucetPath, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxFaucetBody+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK || len(body) > maxFaucetBody {
		return nil, fmt.Errorf("station: faucet: %d %s", resp.StatusCode, bytes.TrimSpace(body))
	}
	if _, err := canon.ParseLoose(body, canon.Limits{MaxBytes: maxFaucetBody, MaxDepth: 2, MaxMembers: 4}); err != nil {
		return nil, fmt.Errorf("station: faucet: %w", err)
	}
	var out faucetResp
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	raw, err := canon.DecodeHex(out.Tx, -1)
	if err != nil {
		return nil, err
	}
	return transaction.NewTransactionFromBytes(raw)
}

// Wallet supplies a payer's funding inputs (which UTXOs to
// spend, and the change policy, are the treasury's or the station wallet's
// business; value shaping of deposits is an extension point). LabWallet is
// the lab chain's; realchain.Wallet has a BRC-100 wallet pay each leg.
type Wallet interface {
	Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error)
}

// WalletHold is a payment a wallet was asked for and that is not held: the
// wallet may have paid it. KeyID is the key the coin would be at.
type WalletHold struct {
	KeyID string `json:"key_id"`
	Sat   uint64 `json:"sat"`
	At    string `json:"at"`
	Why   string `json:"why"`
}

// WalletRecord is what a wallet that costs something keeps across restarts:
// the satoshis asked of it so far, and a hold.
type WalletRecord struct {
	AskedSat uint64      `json:"asked_sat,omitempty"`
	Hold     *WalletHold `json:"hold,omitempty"`
	// Coins the wallet paid that no payment took: what asked for one went
	// away, or asked for more, before the wallet answered. The next payment
	// one covers takes it.
	Coins []WalletCoin `json:"coins,omitempty"`
}

// WalletCoin is one coin a wallet paid: output Vout of Tx, at the payer's
// own key KeyID (counterparty anyone), its change going to Change (hex).
type WalletCoin struct {
	KeyID  string `json:"key_id"`
	Sat    uint64 `json:"sat"`
	Tx     string `json:"tx"`
	Vout   uint32 `json:"vout"`
	Change string `json:"change"`
}

// RecordedWallet is a Wallet whose record lives in the station's state
// file. The station gives it the record on file and keep, which puts a new
// record in the station's state (and, with durable, saves the state before
// it returns). keep is called from inside Inputs and LateWallet.Collect
// only.
type RecordedWallet interface {
	Wallet
	Record(rec WalletRecord, keep func(rec WalletRecord, durable bool) error)
}

// ErrNotAnswered is a wallet or a chain service that was asked and has not
// answered yet: nothing was done or refused, as far as is known, and the
// caller asks again. A period that waits for one is not given up (pay).
var ErrNotAnswered = errors.New("station: no answer yet")

// ErrNotMined is a chain view's definite answer that no block holds a
// transaction. A view that only does not know, or does not answer, does not
// return it (writeOffCheckLocked).
var ErrNotMined = errors.New("station: the chain view has the transaction in no block")

// ErrNotReached is a wallet or a chain service that could not be asked at
// all: as ErrNotAnswered, and nothing of the question is still out.
var ErrNotReached = fmt.Errorf("station: not reached: %w", ErrNotAnswered)

// ErrAskedAgain is a broadcaster that did not take a transaction, was asked
// again and has not answered yet: an ErrNotAnswered that carries what it said
// last. Only the net payments look at that (lastSaid): a payment of credit
// is never judged by it.
type ErrAskedAgain struct{ Last error }

// Error does not quote Last: its text would pass for an answer.
func (ErrAskedAgain) Error() string { return "station: asked again, no answer yet" }

// Is makes it an ErrNotAnswered. Last is not part of its chain.
func (ErrAskedAgain) Is(target error) bool { return target == ErrNotAnswered }

// lastSaid is err, or what the broadcaster said last when err is an
// ErrAskedAgain.
func lastSaid(err error) error {
	if e := (ErrAskedAgain{}); errors.As(err, &e) {
		return e.Last
	}
	return err
}

// Passer is an optional part of a Chain: one that answers from what it was
// asked in an earlier step (realchain.Paced). A Host tells it when each of
// its steps begins.
type Passer interface {
	Pass()
}

// LateWallet is a RecordedWallet that does not wait for its user: a payment
// it was asked for may be answered after Inputs has returned. Collect takes
// that answer, waiting at most wait for it, and puts it on record; it
// reports whether one is still out.
type LateWallet interface {
	RecordedWallet
	Collect(wait time.Duration) (out bool)
}

// AnsweringWallet is an optional part of a LateWallet: one that calls
// answered, on a goroutine of its own, as soon as a payment that Inputs did
// not wait for is answered, so that the answer is put on file then.
type AnsweringWallet interface {
	LateWallet
	OnAnswer(answered func())
}

// LabWallet mints one lab coin per request to a fresh key of the payer's own
// derivation (key id "bflow lab wallet <random>", counterparty anyone), and
// sends funding change to another. Its coins come from a Funder.
// Coinbase: only on the local test chain (development and tests).
type LabWallet struct {
	D keys.Deriver
	F Funder
}

// Inputs implements Wallet.
func (w *LabWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w == nil || w.D == nil || w.F == nil {
		return nil, nil, errors.New("station: lab wallet not configured")
	}
	var r [8]byte
	if _, err := rand.Read(r[:]); err != nil {
		return nil, nil, err
	}
	id := "bflow lab wallet " + hex.EncodeToString(r[:])
	pub, err := w.D.DerivePublicKey(id, keys.Anyone(), true)
	if err != nil {
		return nil, nil, err
	}
	tx, err := w.F.FundKey(ctx, pub, sats)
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
	return []settle.WalletInput{{Tx: tx, Vout: 0, KeyID: id, Counterparty: keys.Anyone()}}, change, nil
}
