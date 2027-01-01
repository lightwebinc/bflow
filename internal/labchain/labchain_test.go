package labchain

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/spv"
	"github.com/bsv-blockchain/go-sdk/transaction"
	sighash "github.com/bsv-blockchain/go-sdk/transaction/sighash"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"

	"github.com/lightwebinc/bcommon/headerwork"
	"github.com/lightwebinc/bflow/core/keys"
)

func newChain(t *testing.T) *Chain {
	t.Helper()
	c, err := New(Options{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// spendP2PKH builds a signed spend of output 0 of parent (locked to priv)
// paying sats to lock.
func spendP2PKH(t *testing.T, parent *transaction.Transaction, vout uint32, priv *ec.PrivateKey, lock *script.Script, sats uint64) *transaction.Transaction {
	t.Helper()
	unlocker, err := p2pkh.Unlock(priv, nil)
	if err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID: parent.TxID(), SourceTxOutIndex: vout, SourceTransaction: parent,
		SequenceNumber: transaction.DefaultSequenceNumber, UnlockingScriptTemplate: unlocker,
	})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	return tx
}

func multisig2of2(a, b *ec.PublicKey) *script.Script {
	s := &script.Script{}
	_ = s.AppendOpcodes(script.Op2)
	_ = s.AppendPushData(a.Compressed())
	_ = s.AppendPushData(b.Compressed())
	_ = s.AppendOpcodes(script.Op2, script.OpCHECKMULTISIG)
	return s
}

// sign2of2 sets input 0's unlocking script to OP_0 <sig1> <sig2>, signing
// with first then second.
func sign2of2(t *testing.T, tx *transaction.Transaction, first, second *ec.PrivateKey) {
	t.Helper()
	sh, err := tx.CalcInputSignatureHash(0, sighash.AllForkID)
	if err != nil {
		t.Fatal(err)
	}
	s := &script.Script{}
	_ = s.AppendOpcodes(script.Op0)
	for _, k := range []*ec.PrivateKey{first, second} {
		sig, err := k.Sign(sh)
		if err != nil {
			t.Fatal(err)
		}
		_ = s.AppendPushData(append(sig.Serialize(), byte(sighash.AllForkID)))
	}
	tx.Inputs[0].UnlockingScript = s
}

func verifySPV(t *testing.T, beef []byte, tracker interface {
	IsValidRootForHeight(context.Context, *chainhash.Hash, uint32) (bool, error)
	CurrentHeight(context.Context) (uint32, error)
}) {
	t.Helper()
	tx, err := transaction.NewTransactionFromBEEF(beef)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := spv.Verify(context.Background(), tx, tracker, nil)
	if err != nil || !ok {
		t.Fatalf("spv.Verify: %v %v", ok, err)
	}
}

func TestFundAndSpendP2PKH(t *testing.T) {
	c := newChain(t)
	alice, bob := keys.LabKey("alice"), keys.LabKey("bob")
	parent, err := c.FundKey(alice.PubKey(), 10_000)
	if err != nil {
		t.Fatal(err)
	}
	if parent.MerklePath == nil {
		t.Fatal("funding parent carries no BUMP")
	}
	if ok, err := parent.MerklePath.Verify(context.Background(), parent.TxID(), c.Tracker()); err != nil || !ok {
		t.Fatalf("funding BUMP: %v %v", ok, err)
	}
	bobLock, _ := P2PKH(bob.PubKey())
	child := spendP2PKH(t, parent, 0, alice, bobLock, 9_000)
	txid, err := c.Submit(child)
	if err != nil {
		t.Fatal(err)
	}
	if st := c.TxStatus(txid); !st.Known || st.Height != 0 {
		t.Fatalf("pending status %+v", st)
	}
	// SPV before mining: the parent is proven, the child's script checked.
	beef, err := c.AtomicBEEF(txid)
	if err != nil {
		t.Fatal(err)
	}
	verifySPV(t, beef, c.Tracker())
	blk, err := c.Mine()
	if err != nil {
		t.Fatal(err)
	}
	if st := c.TxStatus(txid); st.Height != blk.Height || st.Confirmations != 1 {
		t.Fatalf("mined status %+v", st)
	}
	_ = c.MineEmpty(2)
	if st := c.TxStatus(txid); st.Confirmations != 3 {
		t.Fatalf("confirmations %+v", st)
	}
	beef, _ = c.AtomicBEEF(txid)
	verifySPV(t, beef, c.Tracker())
	if _, ok := c.UTXO(transaction.Outpoint{Txid: txid, Index: 0}); !ok {
		t.Fatal("child output not in the UTXO set")
	}
	if by, ok := c.SpentBy(transaction.Outpoint{Txid: *parent.TxID(), Index: 0}); !ok || by != txid {
		t.Fatal("parent output not marked spent")
	}
	if _, err := c.Submit(child); !errors.Is(err, ErrKnown) {
		t.Fatalf("resubmit: %v", err)
	}
}

// TestTwoOfTwo: a bare 2-of-2 spend verifies in go-sdk's interpreter with
// signatures in key order, and fails swapped. It also covers the refund path:
// non-final before its lock time, accepted after, and a double spend once a
// commitment is mined.
func TestTwoOfTwo(t *testing.T) {
	c := newChain(t)
	payer, payee := keys.LabKey("payer"), keys.LabKey("payee")
	lock := multisig2of2(payer.PubKey(), payee.PubKey())
	if n := len(*lock); n != 71 {
		t.Fatalf("2-of-2 locking script is %d bytes, want 71", n)
	}
	fund, err := c.Fund(lock, 100_000)
	if err != nil {
		t.Fatal(err)
	}
	payerLock, _ := P2PKH(payer.PubKey())
	payeeLock, _ := P2PKH(payee.PubKey())

	spend := func(seq, lockTime uint32, outs ...*transaction.TransactionOutput) *transaction.Transaction {
		tx := transaction.NewTransaction()
		tx.LockTime = lockTime
		tx.AddInput(&transaction.TransactionInput{
			SourceTXID: fund.TxID(), SourceTxOutIndex: 0, SourceTransaction: fund, SequenceNumber: seq,
		})
		for _, o := range outs {
			tx.AddOutput(o)
		}
		return tx
	}

	// The refund: nLockTime ahead, nSequence 0xFFFFFFFE.
	lockAt := c.Height() + 3
	refund := spend(0xFFFFFFFE, lockAt, &transaction.TransactionOutput{Satoshis: 99_000, LockingScript: payerLock})
	sign2of2(t, refund, payer, payee)
	if _, err := c.Submit(refund); !errors.Is(err, ErrNonFinal) {
		t.Fatalf("early refund: %v", err)
	}

	// A commitment: swapped signatures fail, key order passes.
	commit := spend(0xFFFFFFFF, 0,
		&transaction.TransactionOutput{Satoshis: 30_000, LockingScript: payeeLock},
		&transaction.TransactionOutput{Satoshis: 69_000, LockingScript: payerLock})
	sign2of2(t, commit, payee, payer)
	if _, err := c.Submit(commit); !errors.Is(err, ErrScript) {
		t.Fatalf("swapped signatures: %v", err)
	}
	sign2of2(t, commit, payer, payee)

	// Mine to the lock time on a copy of the state: the refund becomes final
	// exactly when the next block's height exceeds nLockTime.
	c2 := newChain(t)
	fund2, _ := c2.Fund(lock, 100_000)
	refund2 := transaction.NewTransaction()
	lockAt2 := c2.Height() + 3
	refund2.LockTime = lockAt2
	refund2.AddInput(&transaction.TransactionInput{SourceTXID: fund2.TxID(), SourceTxOutIndex: 0, SourceTransaction: fund2, SequenceNumber: 0xFFFFFFFE})
	refund2.AddOutput(&transaction.TransactionOutput{Satoshis: 99_000, LockingScript: payerLock})
	sign2of2(t, refund2, payer, payee)
	for c2.Height()+1 <= lockAt2 {
		if _, err := c2.Submit(refund2); !errors.Is(err, ErrNonFinal) {
			t.Fatalf("refund at next height %d (lock %d): %v", c2.Height()+1, lockAt2, err)
		}
		_ = c2.MineEmpty(1)
	}
	if _, err := c2.SubmitAndMine(refund2); err != nil {
		t.Fatalf("mature refund: %v", err)
	}

	// Back on the first chain: the commitment is mined, then the refund
	// is a double spend even once mature.
	blk, err := c.SubmitAndMine(commit)
	if err != nil {
		t.Fatal(err)
	}
	if len(blk.Txids) != 2 || blk.Txids[1] != *commit.TxID() {
		t.Fatal("commitment not in the block")
	}
	_ = c.MineEmpty(5)
	if _, err := c.Submit(refund); !errors.Is(err, ErrDoubleSpend) {
		t.Fatalf("refund after commitment: %v", err)
	}
	beef, _ := c.AtomicBEEF(*commit.TxID())
	verifySPV(t, beef, c.Tracker())
}

func TestSubmitRefusals(t *testing.T) {
	c := newChain(t)
	alice := keys.LabKey("alice")
	lock, _ := P2PKH(alice.PubKey())
	parent, _ := c.FundKey(alice.PubKey(), 1_000)

	if _, err := c.Submit(nil); !errors.Is(err, ErrNilTx) {
		t.Fatal(err)
	}
	if _, err := c.Submit(transaction.NewTransaction()); !errors.Is(err, ErrNoInputs) {
		t.Fatal(err)
	}
	over := spendP2PKH(t, parent, 0, alice, lock, 1_001)
	if _, err := c.Submit(over); !errors.Is(err, ErrValue) {
		t.Fatalf("overspend: %v", err)
	}
	missing := transaction.NewTransaction()
	missing.AddInput(&transaction.TransactionInput{SourceTXID: parent.TxID(), SourceTxOutIndex: 1, SequenceNumber: transaction.DefaultSequenceNumber, UnlockingScript: &script.Script{}})
	missing.AddOutput(&transaction.TransactionOutput{Satoshis: 10, LockingScript: lock})
	if _, err := c.Submit(missing); !errors.Is(err, ErrMissingInput) {
		t.Fatalf("missing output: %v", err)
	}
	wrongKey := spendP2PKH(t, parent, 0, keys.LabKey("mallory"), lock, 10)
	if _, err := c.Submit(wrongKey); !errors.Is(err, ErrScript) {
		t.Fatalf("wrong key: %v", err)
	}
	mint := c.labCoinbase(1, "forged")
	if _, err := c.Submit(mint); !errors.Is(err, ErrCoinbase) {
		t.Fatalf("minting: %v", err)
	}
	a := spendP2PKH(t, parent, 0, alice, lock, 900)
	b := spendP2PKH(t, parent, 0, alice, lock, 800)
	if _, err := c.Submit(a); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Submit(b); !errors.Is(err, ErrDoubleSpend) {
		t.Fatalf("pending double spend: %v", err)
	}
	dup := transaction.NewTransaction()
	for i := 0; i < 2; i++ {
		dup.AddInput(&transaction.TransactionInput{SourceTXID: a.TxID(), SourceTxOutIndex: 0, SequenceNumber: transaction.DefaultSequenceNumber, UnlockingScript: &script.Script{}})
	}
	dup.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	if _, err := c.Submit(dup); !errors.Is(err, ErrDoubleSpend) {
		t.Fatalf("repeated input: %v", err)
	}
	big := make([]byte, MaxTxBytes+1)
	if _, err := c.SubmitRaw(big); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized: %v", err)
	}
	if _, err := c.Transaction(chainhash.Hash{1}); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

// TestChainedPending: a child of a pending transaction submits, and its BEEF
// carries the unmined parent back to a proven ancestor.
func TestChainedPending(t *testing.T) {
	c := newChain(t)
	alice := keys.LabKey("alice")
	lock, _ := P2PKH(alice.PubKey())
	root, _ := c.FundKey(alice.PubKey(), 5_000)
	a := spendP2PKH(t, root, 0, alice, lock, 4_000)
	if _, err := c.Submit(a); err != nil {
		t.Fatal(err)
	}
	pa, _ := c.Transaction(*a.TxID())
	b := spendP2PKH(t, pa, 0, alice, lock, 3_000)
	if _, err := c.Submit(b); err != nil {
		t.Fatal(err)
	}
	beef, err := c.AtomicBEEF(*b.TxID())
	if err != nil {
		t.Fatal(err)
	}
	verifySPV(t, beef, c.Tracker())
}

// TestBlockPaths checks every BUMP of blocks with 1 to 9 transactions,
// covering odd levels that pair a node with itself.
func TestBlockPaths(t *testing.T) {
	for n := 1; n <= 9; n++ {
		ids := make([]chainhash.Hash, n)
		for i := range ids {
			ids[i] = chainhash.Hash{byte(i + 1), byte(n)}
		}
		paths, root, err := blockPaths(77, ids)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		for i, p := range paths {
			got, err := p.ComputeRoot(&ids[i])
			if err != nil || *got != root {
				t.Fatalf("n=%d i=%d: root mismatch", n, i)
			}
			// Round trip through the binary BUMP form.
			back, err := transaction.NewMerklePathFromBinary(p.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			if got, err := back.ComputeRoot(&ids[i]); err != nil || *got != root {
				t.Fatalf("n=%d i=%d: binary round trip", n, i)
			}
		}
	}
}

func TestHeadersAndTracker(t *testing.T) {
	c, err := New(Options{Seed: 2, GrindBits: 10})
	if err != nil {
		t.Fatal(err)
	}
	start := c.Height()
	if h, _ := c.Tracker().CurrentHeight(context.Background()); h != start {
		t.Fatalf("tracker height %d before any block, chain %d", h, start)
	}
	_ = c.MineEmpty(3)
	ctx := context.Background()
	var prev chainhash.Hash
	for h := start + 1; h <= start+3; h++ {
		hdr, ok := c.Tracker().Header(h)
		if !ok {
			t.Fatalf("no header at %d", h)
		}
		if headerwork.LeadingZeroBits(hdr.Hash()) < 10 {
			t.Fatal("header not ground")
		}
		if h > start+1 && hdr.PrevHash != prev {
			t.Fatal("headers not linked")
		}
		prev = hdr.Hash()
		root := hdr.MerkleRoot
		if ok, _ := c.Tracker().IsValidRootForHeight(ctx, &root, h); !ok {
			t.Fatal("own root refused")
		}
		if ok, _ := c.Tracker().IsValidRootForHeight(ctx, &root, h+10); ok {
			t.Fatal("root accepted at a height with no block")
		}
	}
	if ok, _ := c.Tracker().IsValidRootForHeight(ctx, nil, start+1); ok {
		t.Fatal("nil root accepted")
	}
	if _, err := New(Options{GrindBits: MaxGrindBits + 1}); err == nil {
		t.Fatal("grind bound not enforced")
	}
}

func TestIsFinal(t *testing.T) {
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &chainhash.Hash{1}, SequenceNumber: 0xFFFFFFFE})
	tx.LockTime = 100
	if IsFinal(tx, 100, 0) || !IsFinal(tx, 101, 0) {
		t.Fatal("height lock time")
	}
	tx.Inputs[0].SequenceNumber = transaction.DefaultSequenceNumber
	if !IsFinal(tx, 1, 0) {
		t.Fatal("final sequence overrides lock time")
	}
	tx.Inputs[0].SequenceNumber = 0
	tx.LockTime = LockTimeThreshold + 10
	if IsFinal(tx, 1_000_000, LockTimeThreshold+10) || !IsFinal(tx, 1, LockTimeThreshold+11) {
		t.Fatal("time lock time")
	}
}

func TestLoopbackAPI(t *testing.T) {
	for _, bad := range []string{"0.0.0.0:0", ":0", "localhost:0", "192.0.2.1:80", "[::]:0", "127.0.0.1"} {
		if _, err := Listen(bad); !errors.Is(err, ErrNotLoopback) {
			t.Errorf("Listen(%q): %v", bad, err)
		}
		if _, err := NewClient(bad); !errors.Is(err, ErrNotLoopback) {
			t.Errorf("NewClient(%q): %v", bad, err)
		}
	}
	c := newChain(t)
	ln, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: c.Handler()}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	cl, err := NewClient(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	alice, bob := keys.LabKey("alice"), keys.LabKey("bob")
	parent, _ := c.FundKey(alice.PubKey(), 2_000)
	bobLock, _ := P2PKH(bob.PubKey())
	child := spendP2PKH(t, parent, 0, alice, bobLock, 1_500)
	txid, err := cl.Submit(ctx, child.Bytes())
	if err != nil || txid != *child.TxID() {
		t.Fatalf("submit: %v", err)
	}
	if _, err := cl.Submit(ctx, child.Bytes()); err == nil {
		t.Fatal("resubmit over the API accepted")
	}
	h, err := cl.Mine(ctx, 2)
	if err != nil || h != c.Height() {
		t.Fatalf("mine: %d %v", h, err)
	}
	if _, err := cl.Mine(ctx, MaxMinePerCall+1); err == nil {
		t.Fatal("mine bound not enforced")
	}
	if got, err := cl.CurrentHeight(ctx); err != nil || got != c.Height() {
		t.Fatalf("height: %d %v", got, err)
	}
	st, err := cl.TxStatus(ctx, txid)
	if err != nil || st.Confirmations != 2 {
		t.Fatalf("status: %+v %v", st, err)
	}
	beef, err := cl.AtomicBEEF(ctx, txid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cl.AtomicBEEF(ctx, chainhash.Hash{9}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown transaction: %v", err)
	}
	// The client is itself a chain tracker.
	verifySPV(t, beef, cl)
	wrong := chainhash.Hash{9}
	if ok, _ := cl.IsValidRootForHeight(ctx, &wrong, c.Height()); ok {
		t.Fatal("wrong root accepted over the API")
	}
	if _, err := cl.AtomicBEEF(ctx, chainhash.Hash{7}); err == nil {
		t.Fatal("unknown txid served")
	}
	// What spent an output: the spender, mined or not; nothing for an
	// unspent output.
	by, err := cl.SpentBy(ctx, transaction.Outpoint{Txid: *parent.TxID(), Index: 0})
	if err != nil || by == nil || *by.TxID() != txid {
		t.Fatalf("spender of the parent: %v %v", by, err)
	}
	if by, err := cl.SpentBy(ctx, transaction.Outpoint{Txid: txid, Index: 0}); err != nil || by != nil {
		t.Fatalf("spender of an unspent output: %v %v", by, err)
	}
	grand := spendP2PKH(t, child, 0, bob, bobLock, 1_000)
	if _, err := cl.Submit(ctx, grand.Bytes()); err != nil {
		t.Fatal(err)
	}
	if by, err := cl.SpentBy(ctx, transaction.Outpoint{Txid: txid, Index: 0}); err != nil || by == nil || *by.TxID() != *grand.TxID() {
		t.Fatalf("spender not yet mined: %v %v", by, err)
	}
}

// TestReorgEvict: a reorg undoes blocks (their transactions pending again,
// their proofs no longer check), and an evicted pending transaction frees
// its inputs for a replacement.
func TestReorgEvict(t *testing.T) {
	c, err := New(Options{GrindBits: 1})
	if err != nil {
		t.Fatal(err)
	}
	d := keys.LabDeriver("reorg")
	priv, _ := d.DerivePrivateKey("coin", keys.Anyone())
	pub := priv.PubKey()
	fund, err := c.FundKey(pub, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	spend := func(sats uint64) *transaction.Transaction {
		t.Helper()
		lock, _ := P2PKH(pub)
		tx := transaction.NewTransaction()
		tx.AddInput(&transaction.TransactionInput{SourceTXID: fund.TxID(), SourceTxOutIndex: 0, SourceTransaction: fund, SequenceNumber: transaction.DefaultSequenceNumber})
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
		unlock, _ := p2pkh.Unlock(priv, nil)
		s, err := unlock.Sign(tx, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx.Inputs[0].UnlockingScript = s
		return tx
	}
	a := spend(9_000)
	if _, err := c.SubmitAndMine(a); err != nil {
		t.Fatal(err)
	}
	h := c.Height()
	beef, _ := c.AtomicBEEF(*a.TxID())
	old, _ := transaction.NewTransactionFromBEEF(beef)
	root, _ := old.MerklePath.ComputeRoot(a.TxID())
	if err := c.Reorg(1); err != nil {
		t.Fatal(err)
	}
	if st := c.TxStatus(*a.TxID()); !st.Known || st.Height != 0 || c.Height() != h-1 {
		t.Fatalf("after the reorg: %+v at %d", st, c.Height())
	}
	if err := c.Evict(*a.TxID()); err != nil {
		t.Fatal(err)
	}
	b := spend(8_000)
	if _, err := c.SubmitAndMine(b); err != nil {
		t.Fatalf("replacement after the evict: %v", err)
	}
	if ok, _ := c.Tracker().IsValidRootForHeight(context.Background(), root, h); ok || c.TxStatus(*a.TxID()).Known {
		t.Fatal("the undone block's proof still checks, or the evicted one is known")
	}
	if c.TxStatus(*b.TxID()).Height != h {
		t.Fatalf("replacement at %d", c.TxStatus(*b.TxID()).Height)
	}
	if err := c.Reorg(1000); !errors.Is(err, ErrReorg) {
		t.Fatalf("deep reorg: %v", err)
	}
}
