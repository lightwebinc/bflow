package realchain

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// spendOf is a signed spend of a fresh lab coin of alice's, paying bob.
func spendOf(t *testing.T, n *network, label string) (*transaction.Transaction, settle.WalletInput) {
	t.Helper()
	alice := keys.LabDeriver("alice")
	pub, err := alice.DerivePublicKey(label, keys.Anyone(), true)
	if err != nil {
		t.Fatal(err)
	}
	coin, err := n.c.FundKey(pub, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	in := settle.WalletInput{Tx: coin, Vout: 0, KeyID: label, Counterparty: keys.Anyone()}
	lock, _ := settle.P2PKH(keys.LabKey("bob").PubKey())
	tx := transaction.NewTransaction()
	_, pubs, err := settle.AddWalletInputs(tx, alice, []settle.WalletInput{in})
	if err != nil {
		t.Fatal(err)
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 9_000, LockingScript: lock})
	if err := settle.SignWalletInputs(tx, alice, []settle.WalletInput{in}, pubs); err != nil {
		t.Fatal(err)
	}
	return tx, in
}

func TestSubmit(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 11)
	c := chainOver(n, &lagging{t: n.c.Tracker()})

	// The parent is read from the chain view, the transaction goes out in
	// Extended Format, and the network takes it.
	tx, _ := spendOf(t, n, "coin 1")
	id, err := c.Submit(ctx, tx.Bytes())
	if err != nil || id != *tx.TxID() {
		t.Fatalf("submit: %v", err)
	}
	if !n.c.TxStatus(id).Known {
		t.Fatal("the network does not hold the transaction")
	}
	// Sent again, it is not given to the broadcaster twice and is not an
	// error: the broadcaster already holds it as taken.
	if _, err := c.Submit(ctx, tx.Bytes()); err != nil {
		t.Fatalf("resubmit: %v", err)
	}
	if got := n.sentCount(id.String()); got != 1 {
		t.Fatalf("given to the broadcaster %d times", got)
	}

	// The broadcaster refuses.
	tx2, _ := spendOf(t, n, "coin 2")
	n.set(func() { n.submitErr = errors.New("publish: arcade refused: policy") })
	if _, err := c.Submit(ctx, tx2.Bytes()); err == nil || !strings.Contains(err.Error(), "policy") {
		t.Fatalf("refused broadcast: %v", err)
	}
	if n.c.TxStatus(*tx2.TxID()).Known {
		t.Fatal("a refused transaction reached the network")
	}
	// Held with no verdict: not submitted.
	n.set(func() {
		n.submitErr = &publish.UnresolvedError{TxID: tx2.TxID().String(), Status: "RECEIVED", After: time.Second}
	})
	if _, err := c.Submit(ctx, tx2.Bytes()); !errors.Is(err, ErrNoVerdict) || !errors.Is(err, publish.ErrUnresolved) {
		t.Fatalf("no verdict: %v", err)
	}
	// An input another transaction spent.
	n.set(func() {
		n.submitErr = fmt.Errorf("the network refused: %w", &nodeapi.SpentError{Txid: tx2.TxID().String()})
	})
	if _, err := c.Submit(ctx, tx2.Bytes()); !errors.Is(err, ErrRefused) || !errors.Is(err, nodeapi.ErrDoubleSpent) {
		t.Fatalf("double spend: %v", err)
	}
	// The broadcaster's own record says refused: never sent again.
	before := n.sentCount(tx2.TxID().String())
	n.set(func() { n.submitErr = nil; n.forced[tx2.TxID().String()] = "REJECTED" })
	if _, err := c.Submit(ctx, tx2.Bytes()); !errors.Is(err, ErrRefused) {
		t.Fatalf("recorded refusal: %v", err)
	}
	if n.sentCount(tx2.TxID().String()) != before {
		t.Fatal("a refused transaction was sent again")
	}
	// Held as received only, which is no verdict: it is given to the
	// broadcaster again, and now taken.
	n.set(func() { n.forced[tx2.TxID().String()] = "RECEIVED" })
	if _, err := c.Submit(ctx, tx2.Bytes()); err != nil {
		t.Fatalf("resend of a held transaction: %v", err)
	}
	if got := n.sentCount(tx2.TxID().String()); got != before+1 {
		t.Fatalf("a transaction held with no verdict was given to the broadcaster %d times more, want 1", got-before)
	}
	// The broadcaster holds it as taken, and the chain view shows its
	// input spent by another transaction: refused, as a fresh submission
	// of it would be.
	in0 := tx2.Inputs[0]
	other := strings.Repeat("ab", 32)
	n.set(func() {
		n.forced[tx2.TxID().String()] = "SEEN_ON_NETWORK"
		n.spentBy[fmt.Sprintf("%s.%d", in0.SourceTXID, in0.SourceTxOutIndex)] = other
	})
	if _, err := c.Submit(ctx, tx2.Bytes()); !errors.Is(err, ErrRefused) || !errors.Is(err, nodeapi.ErrDoubleSpent) || !strings.Contains(err.Error(), other) {
		t.Fatalf("taken by the broadcaster, input spent elsewhere: %v", err)
	}
	n.set(func() { delete(n.spentBy, fmt.Sprintf("%s.%d", in0.SourceTXID, in0.SourceTxOutIndex)) })
	if _, err := c.Submit(ctx, tx2.Bytes()); err != nil {
		t.Fatalf("taken, inputs unspent elsewhere: %v", err)
	}
	// An input that names an output its parent does not have is refused
	// here and never sent.
	tx4, _ := spendOf(t, n, "coin 4")
	tx4.Inputs[0].SourceTxOutIndex = 7
	if _, err := c.Submit(ctx, tx4.Bytes()); !errors.Is(err, ErrTx) || !strings.Contains(err.Error(), "output 7") {
		t.Fatalf("parent output out of range: %v", err)
	}
	if n.sentCount(tx4.TxID().String()) != 0 {
		t.Fatal("a transaction spending an output that does not exist was sent")
	}
	// The broadcaster cannot be asked: nothing is sent blind.
	tx3, _ := spendOf(t, n, "coin 3")
	n.set(func() { n.statusErr = errors.New("connection refused") })
	if _, err := c.Submit(ctx, tx3.Bytes()); err == nil || n.sentCount(tx3.TxID().String()) != 0 {
		t.Fatalf("status outage: %v", err)
	}
	n.set(func() { n.statusErr = nil })

	// A parent the chain view does not hold, and one it answers wrongly.
	fresh := chainOver(n, &lagging{t: n.c.Tracker()})
	n.set(func() { n.txErr = nodeapi.ErrTxNotFound })
	if _, err := fresh.Submit(ctx, tx3.Bytes()); !errors.Is(err, ErrParent) {
		t.Fatalf("missing parent: %v", err)
	}
	n.set(func() { n.txErr = nil; n.wrongTx = tx.Bytes() })
	if _, err := fresh.Submit(ctx, tx3.Bytes()); !errors.Is(err, ErrParent) || !strings.Contains(err.Error(), "answered") {
		t.Fatalf("wrong parent: %v", err)
	}
	n.set(func() { n.wrongTx = nil })
	// A remembered parent needs no chain view.
	n.set(func() { n.txErr = nodeapi.ErrTxNotFound })
	fresh.Remember(tx3.Inputs[0].SourceTransaction)
	if _, err := fresh.Submit(ctx, tx3.Bytes()); err != nil {
		t.Fatalf("remembered parent: %v", err)
	}
	n.set(func() { n.txErr = nil })

	// Bytes that are no transaction, and too many of them.
	if _, err := c.Submit(ctx, []byte{1, 2, 3}); !errors.Is(err, ErrTx) {
		t.Fatalf("garbage: %v", err)
	}
	if _, err := c.Submit(ctx, make([]byte, MaxTxBytes+1)); !errors.Is(err, ErrTx) {
		t.Fatalf("oversized: %v", err)
	}
	// Nothing here mines.
	if _, err := c.Mine(ctx, 1); !errors.Is(err, ErrNoMining) {
		t.Fatalf("mine: %v", err)
	}
}

// TestSpentBy: the chain view's word on what spent an output, as a
// transaction that hashes to the txid the view named.
func TestSpentBy(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 12)
	c := chainOver(n, &lagging{t: n.c.Tracker()})
	tx, _ := spendOf(t, n, "coin 1")
	op := transaction.Outpoint{Txid: *tx.Inputs[0].SourceTXID, Index: tx.Inputs[0].SourceTxOutIndex}
	if by, err := c.SpentBy(ctx, op); err != nil || by != nil {
		t.Fatalf("unspent: %v %v", by, err)
	}
	if _, err := c.Submit(ctx, tx.Bytes()); err != nil {
		t.Fatal(err)
	}
	by, err := c.SpentBy(ctx, op)
	if err != nil || by == nil || *by.TxID() != *tx.TxID() {
		t.Fatalf("spender: %v %v", by, err)
	}
	// A view that names something that is not a txid is not believed.
	n.set(func() { n.spentBy = map[string]string{fmt.Sprintf("%s.%d", op.Txid, op.Index): "not a txid"} })
	if _, err := c.SpentBy(ctx, op); !errors.Is(err, ErrTx) {
		t.Fatalf("a bad spender name: %v", err)
	}
}

func TestAtomicBEEF(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 12)
	hs := &lagging{t: n.c.Tracker()}
	c := chainOver(n, hs)
	var notes []string
	c.Note = func(f string, a ...any) { notes = append(notes, fmt.Sprintf(f, a...)) }

	tx, _ := spendOf(t, n, "coin 1")
	id, err := c.Submit(ctx, tx.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	// No proof yet.
	if _, err := c.AtomicBEEF(ctx, id); !errors.Is(err, ErrNotMined) || !errors.Is(err, station.ErrNotMined) {
		t.Fatalf("unmined: %v", err)
	}
	blk, err := n.c.Mine()
	if err != nil {
		t.Fatal(err)
	}
	// Mined, and the proof source withholds the proof.
	n.set(func() { n.hideProofs = true })
	if _, err := c.AtomicBEEF(ctx, id); !errors.Is(err, ErrNotMined) {
		t.Fatalf("proof missing: %v", err)
	}
	n.set(func() { n.hideProofs = false })
	// The proof source names one height and hands a proof of another: no
	// evidence is built from that.
	n.set(func() { n.skew = 1 })
	if _, err := c.AtomicBEEF(ctx, id); err == nil || !strings.Contains(err.Error(), "no single height") {
		t.Fatalf("proof of another height: %v", err)
	}
	n.set(func() { n.skew = 0 })
	// Mined, and the header source has not reached the block: no evidence
	// is handed on, and the answer says why.
	hs.setCap(blk.Height - 1)
	if _, err := c.AtomicBEEF(ctx, id); !errors.Is(err, ErrNotMined) || !errors.Is(err, headers.ErrNotReached) || errors.Is(err, station.ErrNotMined) {
		t.Fatalf("headers behind: %v", err)
	}
	// The header source cannot give its tip.
	hs.mu.Lock()
	hs.err = errors.New("header source down")
	hs.mu.Unlock()
	if _, err := c.AtomicBEEF(ctx, id); err == nil || errors.Is(err, ErrNotMined) {
		t.Fatalf("header source down: %v", err)
	}
	hs.mu.Lock()
	hs.err = nil
	hs.mu.Unlock()
	hs.setCap(0)

	// Evidence: Atomic BEEF that the SPV wrapper takes at depth 1 against
	// the header source, and refuses as shallow at depth 3.
	beef, err := c.AtomicBEEF(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	p, err := settle.VerifyAtomicBEEF(ctx, beef, &id, c, 1)
	if err != nil || p.BlockHeight != blk.Height || p.Confirmations != 1 {
		t.Fatalf("verify: %v %+v", err, p)
	}
	if _, err := settle.VerifyAtomicBEEF(ctx, beef, &id, c, 3); !errors.Is(err, settle.ErrDepth) || !settle.Retryable(err) {
		t.Fatalf("depth 3 of 1: %v", err)
	}
	_ = n.c.MineEmpty(2)
	if p, err := settle.VerifyAtomicBEEF(ctx, beef, &id, c, 3); err != nil || p.Confirmations != 3 {
		t.Fatalf("depth 3: %v", err)
	}
	// A verifier whose own header source is behind the block retries; one
	// on another chain (the block reorganized away, as far as it can tell)
	// refuses for good.
	behind := &lagging{t: n.c.Tracker(), cap: blk.Height - 1}
	if _, err := settle.VerifyAtomicBEEF(ctx, beef, &id, behind, 1); !errors.Is(err, settle.ErrDepth) || !settle.Retryable(err) {
		t.Fatalf("verifier behind: %v", err)
	}
	other := newNetwork(t, 13)
	_ = other.c.MineEmpty(10)
	if _, err := settle.VerifyAtomicBEEF(ctx, beef, &id, other.c.Tracker(), 1); !errors.Is(err, settle.ErrSPV) || settle.Retryable(err) {
		t.Fatalf("unknown root: %v", err)
	}

	// The network refused it after all: an error, and the operator is told.
	n.set(func() { n.proofErr = fmt.Errorf("%w: REJECTED", producer.ErrRefused) })
	if _, err := c.AtomicBEEF(ctx, id); !errors.Is(err, ErrRefused) || len(notes) != 1 {
		t.Fatalf("refused: %v, notes %v", err, notes)
	}
	// The proof source fails otherwise.
	n.set(func() { n.proofErr = errors.New("502") })
	if _, err := c.AtomicBEEF(ctx, id); err == nil || errors.Is(err, ErrNotMined) || errors.Is(err, ErrRefused) {
		t.Fatalf("proof source down: %v", err)
	}
	n.set(func() { n.proofErr = nil })
	// It hangs: the read is bounded.
	n.set(func() { n.block = make(chan struct{}) })
	c.ReadTimeout = 50 * time.Millisecond
	start := time.Now()
	if _, err := c.AtomicBEEF(ctx, id); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
		t.Fatalf("timeout: %v after %s", err, time.Since(start))
	}
	n.set(func() { n.block = nil })
	c.ReadTimeout = 0

	// A counterparty's transaction this process never held is read from
	// the chain view, which must answer the transaction asked for.
	fresh := chainOver(n, hs)
	if b, err := fresh.AtomicBEEF(ctx, id); err != nil || string(b) != string(beef) {
		t.Fatalf("from the chain view: %v", err)
	}
	tx2, _ := spendOf(t, n, "coin 2")
	fresh = chainOver(n, hs)
	n.set(func() { n.wrongTx = tx2.Bytes() })
	if _, err := fresh.AtomicBEEF(ctx, id); !errors.Is(err, ErrTx) {
		t.Fatalf("wrong transaction: %v", err)
	}
	n.set(func() { n.wrongTx = nil; n.txErr = nodeapi.ErrTxNotFound })
	if _, err := fresh.AtomicBEEF(ctx, id); !nodeapi.IsNotFound(err) {
		t.Fatalf("transaction not held: %v", err)
	}
}

func TestChainNeedsEveryPart(t *testing.T) {
	ctx := context.Background()
	n := newNetwork(t, 14)
	hs := &lagging{t: n.c.Tracker()}
	var typedNil *labchain.HeaderStore
	var nilChain *Chain
	for name, c := range map[string]*Chain{
		"nil chain":        nilChain,
		"no headers":       {Settler: n, Status: n, Proofs: n, Txs: n, Spends: n},
		"typed nil header": {Headers: typedNil, Settler: n, Status: n, Proofs: n, Txs: n, Spends: n},
		"no settler":       {Headers: hs, Status: n, Proofs: n, Txs: n, Spends: n},
		"no status":        {Headers: hs, Settler: n, Proofs: n, Txs: n, Spends: n},
		"no proofs":        {Headers: hs, Settler: n, Status: n, Txs: n, Spends: n},
		"no view":          {Headers: hs, Settler: n, Status: n, Proofs: n, Spends: n},
		"no spends":        {Headers: hs, Settler: n, Status: n, Proofs: n, Txs: n},
	} {
		if _, err := c.Submit(ctx, []byte{1}); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: submit: %v", name, err)
		}
		if _, err := c.AtomicBEEF(ctx, chainhash.Hash{}); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: beef: %v", name, err)
		}
	}
	// A chain with no header source never says a root is valid.
	for _, c := range []*Chain{nilChain, {}, {Headers: typedNil}} {
		if ok, err := c.IsValidRootForHeight(ctx, &chainhash.Hash{}, 1); ok || !errors.Is(err, ErrConfig) {
			t.Errorf("root without a header source: %v %v", ok, err)
		}
		if _, err := c.CurrentHeight(ctx); !errors.Is(err, ErrConfig) {
			t.Errorf("height without a header source: %v", err)
		}
	}
}

// nativeHeaders serves a header daemon's native tip route.
func nativeHeaders(t *testing.T, height int) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/tip" {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprintf(w, `{"hash":"%064x","height":%d,"known":true}`, 1, height)
	}))
	t.Cleanup(ts.Close)
	return ts.URL
}

// A test chain's header, as a chaintracks v2 service answers it: real
// fields that hash to the hash, at a regtest target.
const testHeader = `{"bits":545259519,"hash":"409d1e3d9f3b24609221292c0d9b9b2ecae9bc31b2619dca0246ee06deeab440","height":5,` +
	`"merkleRoot":"dac154d088a5027d78933286c5ef498e346d79d9b59bcc19ee0d69f8d15607f3","nonce":4,` +
	`"previousHash":"26e367003ad487ea7c9304cf7a860deb7868ddcdd9d56b9b0e42af84e3d0a74c","time":1794094447,"version":536870912}`

// TestOpenHeadersChecksWork: a source that serves header fields is held to
// mainnet's floor at start unless the chain is said to be a private test
// chain, and a header that does not hash to its hash is refused either way.
func TestOpenHeadersChecksWork(t *testing.T) {
	ctx := context.Background()
	serve := func(body string) string {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/height" && r.URL.Path != "/header/height/5" {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(ts.Close)
		return "chaintracks:" + ts.URL
	}
	spec := serve(testHeader)
	if _, err := OpenHeaders(ctx, spec, false); !errors.Is(err, headers.ErrProofOfWork) {
		t.Fatalf("a test chain's header at mainnet's floor: %v", err)
	}
	hc, err := OpenHeaders(ctx, spec, true)
	if err != nil {
		t.Fatalf("regtest: %v", err)
	}
	root, _ := chainhash.NewHashFromHex("dac154d088a5027d78933286c5ef498e346d79d9b59bcc19ee0d69f8d15607f3")
	if ok, err := hc.IsValidRootForHeight(ctx, root, 5); err != nil || !ok {
		t.Fatalf("the header's own root: %v %v", ok, err)
	}
	if ok, _ := hc.IsValidRootForHeight(ctx, &chainhash.Hash{1}, 5); ok {
		t.Fatal("another root was taken")
	}
	// A tip header with real work under regtest is refused; what counts as
	// real is lowered here to the easiest target of the test's header.
	if _, err := openHeaders(ctx, spec, true, difficulty(testBits)); err == nil || !strings.Contains(err.Error(), "remove regtest") {
		t.Fatalf("regtest on a chain with real work: %v", err)
	}
	if real, easy := difficulty(0x18100000), difficulty(0x1d00ffff); real < headers.MainnetMinDifficulty || easy != 1 {
		t.Fatalf("difficulty: %g and %g", real, easy)
	}
	// A native source cannot show it: a warning, and only with regtest.
	native, err := OpenHeaders(ctx, nativeHeaders(t, 900), true)
	if err != nil || native.RegtestWarning(true) == "" || native.RegtestWarning(false) != "" || hc.RegtestWarning(true) != "" {
		t.Fatalf("a native source under regtest: %v", err)
	}
	forged := serve(strings.Replace(testHeader, `"nonce":4`, `"nonce":5`, 1))
	if _, err := OpenHeaders(ctx, forged, true); err == nil {
		t.Fatal("a header that does not hash to its hash was taken")
	}
}

func TestOpen(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hs := nativeHeaders(t, 900)
	good := Config{HeaderSource: hs, Settle: "arcade:http://192.0.2.10:8080", View: "asset:http://192.0.2.11:8090"}
	c, err := Open(ctx, good)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.check(); err != nil {
		t.Fatal(err)
	}
	if h, err := c.CurrentHeight(ctx); err != nil || h != 900 {
		t.Fatalf("tip: %d %v", h, err)
	}
	// The proof reader is given the transactions this process kept, so
	// that an unmined one is held to the chain view's word on its inputs.
	pr, ok := c.Proofs.(producer.Proofs)
	if !ok || pr.Tx == nil || pr.Spends == nil || c.Spends == nil {
		t.Fatalf("proofs are read without the spend check: %+v", c.Proofs)
	}
	keptTx, _ := spendOf(t, newNetwork(t, 15), "kept")
	if _, err := pr.Tx(keptTx.TxID().String()); !errors.Is(err, ErrTx) {
		t.Fatalf("a transaction never kept: %v", err)
	}
	c.Remember(keptTx)
	if got, err := pr.Tx(keptTx.TxID().String()); err != nil || *got.TxID() != *keptTx.TxID() {
		t.Fatalf("a kept transaction: %v", err)
	}
	for name, mut := range map[string]func(*Config){
		"no header source":       func(c *Config) { c.HeaderSource = "" },
		"bad header source":      func(c *Config) { c.HeaderSource = "nope:x" },
		"header source down":     func(c *Config) { c.HeaderSource = "http://127.0.0.1:1" },
		"header source at zero":  func(c *Config) { c.HeaderSource = nativeHeaders(t, 0) },
		"public API as regtest":  func(c *Config) { c.HeaderSource = "woc:main"; c.Regtest = true },
		"test network, no floor": func(c *Config) { c.HeaderSource = "woc:test" },
		"native on another host": func(c *Config) { c.HeaderSource = "http://192.0.2.14:8090" },
		"native by name":         func(c *Config) { c.HeaderSource = strings.Replace(hs, "127.0.0.1", "localhost", 1) },
		"no broadcaster":         func(c *Config) { c.Settle = "" },
		"bad broadcaster":        func(c *Config) { c.Settle = "carrier:pigeon" },
		"leg with no answer":     func(c *Config) { c.Settle = "tcp:192.0.2.10:9000" },
		"no chain view":          func(c *Config) { c.View = "" },
		"bad chain view":         func(c *Config) { c.View = "nope:x" },
	} {
		cfg := good
		mut(&cfg)
		if _, err := Open(ctx, cfg); err == nil {
			t.Errorf("%s: opened", name)
		}
	}
	// A source that serves header fields is held to mainnet's floor unless
	// the chain is said to be a private test chain.
	hc, err := headers.NewSource("chaintracks:http://192.0.2.12/chaintracks/v2")
	if err != nil || hc.Network != headers.Mainnet {
		t.Fatalf("chaintracks implies %q, %v", hc.Network, err)
	}
	if _, err := OpenWallet("", false, keys.LabDeriver("payer"), 1, nil, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("no wallet url: %v", err)
	}
	if _, err := OpenWallet("json+http://127.0.0.1:3321", false, keys.LabDeriver("payer"), 0, nil, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("no budget: %v", err)
	}
	for _, far := range []string{
		"json+http://192.0.2.13:3321", "http://192.0.2.13:3321", "auth+https://wallet.example:3321", "auth+https://127.0.0.1:3321",
		"json+http://localhost:3321", "127.0.0.1:3321",
	} {
		if _, err := OpenWallet(far, false, keys.LabDeriver("payer"), 1, c, nil); err == nil || !strings.Contains(err.Error(), "this host only") {
			t.Fatalf("wallet %s: %v", far, err)
		}
	}
	if _, err := OpenWallet("http://[::1]:3321", false, keys.LabDeriver("payer"), 1, c, nil); err != nil {
		t.Fatalf("wallet wire on loopback: %v", err)
	}
	if w, err := OpenWallet("json+http://127.0.0.1:3321", false, keys.LabDeriver("payer"), 5, c, nil); err != nil || w.Budget != 5 || w.Keep == nil {
		t.Fatalf("wallet: %v", err)
	}
}

func TestFlagsCheck(t *testing.T) {
	parse := func(submits, pays bool, args ...string) (*Flags, *flag.FlagSet) {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		fs.String("chain", "127.0.0.1:18332", "")
		fs.Bool("lab-mine", true, "")
		var f Flags
		f.Register(fs, submits, true) // a payee may name a wallet too
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return &f, fs
	}
	real := []string{"-header-source", "http://127.0.0.1:8090", "-settle", "arcade:http://192.0.2.10", "-chain-view", "asset:http://192.0.2.11"}
	wallet := []string{"-wallet", "json+http://127.0.0.1:3321", "-wallet-budget", "1000"}
	for _, tc := range []struct {
		name          string
		submits, pays bool
		labKey        string
		args          []string
		ok, real      bool
	}{
		{"lab chain by default", true, true, "payer", nil, true, false},
		{"lab chain named", true, true, "payer", []string{"-chain", "127.0.0.1:1"}, true, false},
		{"payer on a real chain", true, true, "", append(append([]string{}, real...), wallet...), true, true},
		{"payee on a real chain", true, false, "", real, true, true},
		{"agent on a real chain", false, false, "", real[:2], true, true},
		{"settle without a header source", true, false, "", real[2:4], false, false},
		{"wallet without a header source", true, true, "", wallet, false, false},
		{"regtest without a header source", false, false, "", []string{"-regtest"}, false, false},
		{"both chains", true, false, "", append([]string{"-chain", "127.0.0.1:1"}, real...), false, true},
		{"mining on a real chain", true, false, "", append([]string{"-lab-mine=true"}, real...), false, true},
		{"mining turned off", true, false, "", append([]string{"-lab-mine=false"}, real...), true, true},
		{"lab key on a real chain", true, false, "payee", real, false, true},
		{"lab key on a private test chain", true, false, "payee", append([]string{"-regtest"}, real...), true, true},
		{"no broadcaster", true, false, "", []string{"-header-source", "http://127.0.0.1:8090", "-chain-view", "asset:http://192.0.2.11"}, false, true},
		{"no chain view", true, false, "", real[:4], false, true},
		{"payer without a wallet", true, true, "", real, false, true},
		{"budget without a wallet", true, true, "", append(append([]string{}, real...), wallet[2:]...), false, true},
		{"payee's budget without a wallet", true, false, "", append(append([]string{}, real...), wallet[2:]...), false, true},
		{"payer without a budget", true, true, "", append(append([]string{}, real...), wallet[:2]...), false, true},
	} {
		f, fs := parse(tc.submits, tc.pays, tc.args...)
		err := f.Check(fs, tc.submits, tc.pays, tc.labKey)
		if (err == nil) != tc.ok || f.Real() != tc.real {
			t.Errorf("%s: err %v, real %v", tc.name, err, f.Real())
		}
		// The same settings from a config file, where only what is set
		// counts: a chain not named and mining turned off are not given.
		set := map[string]string{}
		fs.Visit(func(x *flag.Flag) { set[x.Name] = x.Value.String() })
		if err := f.CheckConfig(tc.submits, tc.pays, tc.labKey, set["chain"], set["lab-mine"] == "true"); (err == nil) != tc.ok {
			t.Errorf("%s, from a config file: err %v", tc.name, err)
		}
	}
}
