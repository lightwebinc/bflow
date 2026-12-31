package realchain

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	sdkwallet "github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"
	"github.com/lightwebinc/bcommon/sigbackend"

	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/station"
)

func TestMain(m *testing.M) {
	sigbackend.InstallBest()
	os.Exit(m.Run())
}

var _ station.Chain = (*Chain)(nil)
var _ station.LateWallet = (*Wallet)(nil)
var _ ProofSource = producer.Proofs{}
var _ StatusSource = (*publish.Arcade)(nil)

// network is the services of a real chain, faked over a local test chain
// so that scripts, lock times, blocks and merkle paths are real: the
// broadcaster (Submit, Status), who is asked for a proof (Of) and the chain
// view's transactions (TxRaw). Each can be made to fail.
type network struct {
	c *labchain.Chain

	mu         sync.Mutex
	sent       map[string]int // txid: times given to Submit
	submitErr  error          // Submit answers this
	statusErr  error          // Status answers this
	forced     map[string]string
	proofErr   error // Of answers this
	hideProofs bool  // Of answers not mined
	txErr      error // TxRaw answers this
	wrongTx    []byte
	block      chan struct{}     // when set, Of waits for it or the context
	skew       uint32            // Of answers a height this much above the proof's
	spentBy    map[string]string // "txid.vout": the spender Spender answers
	hangSubmit chan struct{}     // Submit and Status wait for it
	hangView   chan struct{}     // Of, TxRaw and Spender wait for it
	slow       time.Duration     // every call takes this long
}

// wait is a service that takes a call and never answers: until hang is
// closed (nil: not hung) or the caller gives up.
func wait(ctx context.Context, hang chan struct{}) error {
	if hang == nil {
		return nil
	}
	select {
	case <-hang:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *network) waitFor(ctx context.Context, hang *chan struct{}) error {
	n.mu.Lock()
	h, slow := *hang, n.slow
	n.mu.Unlock()
	time.Sleep(slow)
	return wait(ctx, h)
}

// Spender is the chain view's word on what spent an output: the lab
// chain's, unless the test forces one.
func (n *network) Spender(ctx context.Context, txid string, vout uint32) (string, error) {
	if err := n.waitFor(ctx, &n.hangView); err != nil {
		return "", err
	}
	n.mu.Lock()
	by, ok := n.spentBy[fmt.Sprintf("%s.%d", txid, vout)]
	n.mu.Unlock()
	if ok {
		return by, nil
	}
	h, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return "", err
	}
	if s, ok := n.c.SpentBy(transaction.Outpoint{Txid: *h, Index: vout}); ok {
		return s.String(), nil
	}
	return "", nil
}

func newNetwork(t *testing.T, seed uint64) *network {
	t.Helper()
	c, err := labchain.New(labchain.Options{Seed: seed})
	if err != nil {
		t.Fatal(err)
	}
	return &network{c: c, sent: map[string]int{}, forced: map[string]string{}, spentBy: map[string]string{}}
}

func (n *network) Name() string { return "fake" }

func (n *network) Submit(ctx context.Context, tx *transaction.Transaction) error {
	if err := n.waitFor(ctx, &n.hangSubmit); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sent[tx.TxID().String()]++
	if n.submitErr != nil {
		return n.submitErr
	}
	// A broadcaster with the ARC interface takes Extended Format only.
	if _, err := tx.EF(); err != nil {
		return fmt.Errorf("fake broadcaster: not extended format: %w", err)
	}
	if _, err := n.c.SubmitRaw(tx.Bytes()); err != nil && !errors.Is(err, labchain.ErrKnown) {
		return fmt.Errorf("fake broadcaster refused: %w", err)
	}
	return nil
}

func (n *network) Status(ctx context.Context, txid string) (*publish.ArcadeStatus, error) {
	if err := n.waitFor(ctx, &n.hangSubmit); err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.statusErr != nil {
		return nil, n.statusErr
	}
	if s, ok := n.forced[txid]; ok {
		return &publish.ArcadeStatus{TxID: txid, TxStatus: s, ExtraInfo: "forced by the test"}, nil
	}
	h, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, err
	}
	st := n.c.TxStatus(*h)
	switch {
	case !st.Known || n.sent[txid] == 0:
		return nil, fmt.Errorf("%w: %s", publish.ErrArcadeUnknown, txid)
	case st.Height == 0:
		return &publish.ArcadeStatus{TxID: txid, TxStatus: "SEEN_ON_NETWORK"}, nil
	}
	return &publish.ArcadeStatus{TxID: txid, TxStatus: "MINED", BlockHeight: st.Height, MerklePath: "set"}, nil
}

func (n *network) Of(ctx context.Context, txid string) (*transaction.MerklePath, uint32, error) {
	if err := n.waitFor(ctx, &n.hangView); err != nil {
		return nil, 0, err
	}
	n.mu.Lock()
	perr, hide, block, skew := n.proofErr, n.hideProofs, n.block, n.skew
	n.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	if perr != nil {
		return nil, 0, perr
	}
	h, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, 0, err
	}
	if hide || n.c.TxStatus(*h).Height == 0 {
		return nil, 0, nodeapi.ErrNotMined
	}
	tx, err := n.c.Transaction(*h)
	if err != nil || tx.MerklePath == nil {
		return nil, 0, nodeapi.ErrNotMined
	}
	return tx.MerklePath, tx.MerklePath.BlockHeight + skew, nil
}

func (n *network) TxRaw(ctx context.Context, txid string) ([]byte, error) {
	if err := n.waitFor(ctx, &n.hangView); err != nil {
		return nil, err
	}
	n.mu.Lock()
	terr, wrong := n.txErr, n.wrongTx
	n.mu.Unlock()
	if terr != nil {
		return nil, terr
	}
	if wrong != nil {
		return wrong, nil
	}
	h, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, err
	}
	tx, err := n.c.Transaction(*h)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", nodeapi.ErrTxNotFound, txid)
	}
	return tx.Bytes(), nil
}

func (n *network) set(f func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	f()
}

func (n *network) sentCount(txid string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.sent[txid]
}

// lagging is a header source that holds the lab chain's headers only up to
// a height: it answers "no" above it, as a real source that is behind does.
type lagging struct {
	t   *labchain.HeaderStore
	mu  sync.Mutex
	cap uint32 // 0: no cap
	err error

	hang   chan struct{} // every call waits for it
	slow   time.Duration // every call takes this long
	above  uint32        // it names a tip this far above the chain's
	depth  error         // ProveDepth answers this
	depths int           // calls of it
}

// ProveDepth is a source that shows its headers, or answers depth.
func (l *lagging) ProveDepth(ctx context.Context, height, depth uint32, _ chainhash.Hash) error {
	tip, err := l.CurrentHeight(ctx)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.depths++
	if l.depth == nil && height+depth-1 > tip {
		return headers.ErrUnknownHeight
	}
	return l.depth
}

func (l *lagging) limit(ctx context.Context) (uint32, error) {
	l.mu.Lock()
	h, slow := l.hang, l.slow
	l.mu.Unlock()
	time.Sleep(slow)
	if err := wait(ctx, h); err != nil {
		return 0, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cap, l.err
}

func (l *lagging) setCap(h uint32) {
	l.mu.Lock()
	l.cap = h
	l.mu.Unlock()
}

func (l *lagging) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	c, err := l.limit(ctx)
	if err != nil {
		return false, err
	}
	if c != 0 && h > c {
		return false, nil
	}
	return l.t.IsValidRootForHeight(ctx, root, h)
}

func (l *lagging) CurrentHeight(ctx context.Context) (uint32, error) {
	c, err := l.limit(ctx)
	if err != nil {
		return 0, err
	}
	h, err := l.t.CurrentHeight(ctx)
	if err == nil && c != 0 && h > c {
		h = c
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return h + l.above, err
}

// chainOver is a Chain whose every service is n, with headers hs.
func chainOver(n *network, hs *lagging) *Chain {
	return &Chain{Headers: hs, Settler: n, Status: n, Proofs: n, Txs: n, Spends: n}
}

// fakeWallet is a BRC-100 wallet that pays from the lab chain's faucet
// (faucet: only on the local test chain, for development and tests).
// Only CreateAction and GetNetwork are implemented; any other call panics
// on the nil embedded interface.
type fakeWallet struct {
	sdkwallet.Interface
	c *labchain.Chain

	mu      sync.Mutex
	calls   int
	err     error
	noBEEF  bool
	short   bool // pays one satoshi less
	garbage bool
	block   bool          // waits for the context to end
	hang    chan struct{} // waits for it, or the context to end
	// otherLock pays another locking script; otherTxid answers the txid of
	// another transaction than the one in the BEEF.
	otherLock, otherTxid bool
	network              sdkwallet.Network // GetNetwork answers it, or err
	paid                 []chainhash.Hash  // every payment made
}

func (w *fakeWallet) paidTxids() []chainhash.Hash {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]chainhash.Hash(nil), w.paid...)
}

func (w *fakeWallet) GetNetwork(context.Context, any, string) (*sdkwallet.GetNetworkResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return nil, w.err
	}
	return &sdkwallet.GetNetworkResult{Network: w.network}, nil
}

func (w *fakeWallet) CreateAction(ctx context.Context, args sdkwallet.CreateActionArgs, originator string) (*sdkwallet.CreateActionResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	if originator != Originator {
		return nil, fmt.Errorf("fake wallet: originator %q", originator)
	}
	if w.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if h := w.hang; h != nil {
		w.mu.Unlock()
		err := wait(ctx, h)
		w.mu.Lock()
		if err != nil {
			return nil, err
		}
	}
	if w.err != nil {
		return nil, w.err
	}
	if len(args.Outputs) != 1 {
		return nil, errors.New("fake wallet: one output")
	}
	lock := script.Script(args.Outputs[0].LockingScript)
	sats := args.Outputs[0].Satoshis
	if w.short {
		sats--
	}
	if w.otherLock {
		lock = append(script.Script{}, lock...)
		lock[len(lock)-3] ^= 1 // one bit of the key hash
	}
	tx, err := w.c.Fund(&lock, sats)
	if err != nil {
		return nil, err
	}
	w.paid = append(w.paid, *tx.TxID())
	res := &sdkwallet.CreateActionResult{Txid: *tx.TxID()}
	if w.otherTxid {
		res.Txid[0] ^= 1
	}
	switch {
	case w.noBEEF:
	case w.garbage:
		res.Tx = []byte{1, 1, 1, 1, 0xff}
	default:
		if res.Tx, err = tx.AtomicBEEF(false); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func (w *fakeWallet) callCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls
}
