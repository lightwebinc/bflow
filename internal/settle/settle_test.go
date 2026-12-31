package settle

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/pushdrop"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
)

func TestMain(m *testing.M) {
	// Verification at volume runs on the native backend where it is compiled
	// in (-tags bdk); the pure-Go path otherwise.
	sigbackend.InstallBest()
	m.Run()
}

func h32(s string) [32]byte { return sha256.Sum256([]byte(s)) }

func examplePayload() Payload {
	return Payload{ContractHash: h32("contract"), Seq: 7, UsageRoot: h32("root"), SummaryHash: h32("summary")}
}

func TestPayloadLayout(t *testing.T) {
	p := examplePayload()
	b := p.Bytes()
	if len(b) != PayloadLen || PayloadLen != 104 {
		t.Fatalf("payload is %d bytes", len(b))
	}
	want := "4d4348" + "03" + hex.EncodeToString(p.ContractHash[:]) + "00000007" +
		hex.EncodeToString(p.UsageRoot[:]) + hex.EncodeToString(p.SummaryHash[:])
	if got := hex.EncodeToString(b); got != want {
		t.Fatalf("payload\n got %s\nwant %s", got, want)
	}
	key := keys.LabKey("token holder").PubKey()
	lock, err := TokenLock(key, p)
	if err != nil {
		t.Fatal(err)
	}
	s := []byte(*lock)
	// 0x21 <key> OP_CHECKSIG OP_PUSHDATA1 0x68 <payload> OP_DROP.
	if len(s) != TokenLockLen || TokenLockLen != 142 || s[0] != 0x21 || !bytes.Equal(s[1:34], key.Compressed()) ||
		!bytes.Equal(s[34:37], []byte{0xac, 0x4c, 0x68}) || !bytes.Equal(s[37:141], b) || s[141] != 0x75 {
		t.Fatalf("lock %x", s)
	}
	gotKey, got, err := DecodeTokenLock(s)
	if err != nil || got != p || !gotKey.IsEqual(key) {
		t.Fatalf("round trip: %v %+v", err, got)
	}
	if _, err := TokenLock(nil, p); err == nil {
		t.Fatal("nil key accepted")
	}
	closeP := p
	closeP.Seq = SeqClose
	if got, _ := DecodePayload(closeP.Bytes()); got.Seq != 0xFFFFFFFF {
		t.Fatal("close seq")
	}
}

// oldPayloadScript is the unspendable data output form, OP_FALSE OP_RETURN
// OP_PUSHDATA1 0x68 <payload>: nothing that reads a commitment accepts it.
func oldPayloadScript(payload []byte) []byte {
	return append([]byte{script.OpFALSE, script.OpRETURN, script.OpPUSHDATA1, PayloadLen}, payload...)
}

func TestTokenLockRefusals(t *testing.T) {
	key := keys.LabKey("token holder").PubKey()
	lock, _ := TokenLock(key, examplePayload())
	good := []byte(*lock)
	mut := func(f func(b []byte) []byte) []byte { return f(append([]byte(nil), good...)) }
	v2 := examplePayload().Bytes()
	v2[3] = 0x02
	cases := map[string][]byte{
		"empty":           nil,
		"short":           good[:TokenLockLen-1],
		"trailing byte":   append(append([]byte(nil), good...), 0),
		"trailing OP_1":   append(append([]byte(nil), good...), script.Op1),
		"key push 0x20":   mut(func(b []byte) []byte { b[0] = 0x20; return b }),
		"key PUSHDATA1":   mut(func(b []byte) []byte { return append([]byte{script.OpPUSHDATA1}, b...)[:TokenLockLen] }),
		"not OP_CHECKSIG": mut(func(b []byte) []byte { b[34] = script.OpCHECKSIGVERIFY; return b }),
		"direct push":     mut(func(b []byte) []byte { b[35] = 0x4b; return b }),
		"PUSHDATA2":       mut(func(b []byte) []byte { b[35] = script.OpPUSHDATA2; return b }),
		"PUSHDATA2 whole": mut(func(b []byte) []byte {
			return append(append(append([]byte(nil), b[:35]...), script.OpPUSHDATA2, 0x68, 0x00), b[37:]...)
		}),
		"push length":     mut(func(b []byte) []byte { b[36] = 0x69; return b }),
		"OP_2DROP":        mut(func(b []byte) []byte { b[141] = script.Op2DROP; return b }),
		"OP_NIP":          mut(func(b []byte) []byte { b[141] = script.OpNIP; return b }),
		"tag":             mut(func(b []byte) []byte { b[37] = 'Q'; return b }),
		"version 0x02":    mut(func(b []byte) []byte { b[40] = 0x02; return b }),
		"version 0x04":    mut(func(b []byte) []byte { b[40] = 0x04; return b }),
		"uncompressed":    mut(func(b []byte) []byte { b[1] = 0x04; return b }),
		"hybrid key":      mut(func(b []byte) []byte { b[1] = 0x06; return b }),
		"key off curve":   mut(func(b []byte) []byte { copy(b[2:34], bytes.Repeat([]byte{0xff}, 32)); return b }),
		"key x zero":      mut(func(b []byte) []byte { copy(b[2:34], make([]byte, 32)); return b }),
		"old data output": oldPayloadScript(examplePayload().Bytes()),
		"old, version 2":  oldPayloadScript(v2),
		"P2PKH":           func() []byte { l, _ := P2PKH(key); return *l }(),
	}
	for name, s := range cases {
		if _, _, err := DecodeTokenLock(s); !errors.Is(err, ErrPayload) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// An invalid key is refused by the strict key gate.
	if _, _, err := DecodeTokenLock(cases["key off curve"]); !errors.Is(err, keys.ErrKeyInvalid) {
		t.Errorf("key off curve: %v", err)
	}
	if _, _, err := DecodeTokenLock(cases["uncompressed"]); !errors.Is(err, keys.ErrKeyPrefix) {
		t.Errorf("uncompressed: %v", err)
	}
	if _, err := DecodePayload(make([]byte, 105)); !errors.Is(err, ErrPayload) {
		t.Error("105-byte payload accepted")
	}
	if _, err := DecodePayload(v2); !errors.Is(err, ErrPayload) {
		t.Error("version 0x02 payload accepted")
	}
}

func FuzzDecodeTokenLock(f *testing.F) {
	lock, _ := TokenLock(keys.LabKey("token holder").PubKey(), examplePayload())
	f.Add([]byte(*lock))
	f.Add(oldPayloadScript(examplePayload().Bytes()))
	f.Fuzz(func(t *testing.T, s []byte) {
		key, p, err := DecodeTokenLock(s)
		if err != nil {
			return
		}
		again, err := TokenLock(key, p)
		if err != nil || !bytes.Equal(*again, s) {
			t.Fatal("accepted lock does not re-encode identically")
		}
	})
}

// tokenSpend builds the payee's spend of the token at output 0 of src: one
// input, one P2PKH output of sats to the holder's identity key.
func tokenSpend(t *testing.T, d keys.Deriver, in WalletInput, sats uint64) *transaction.Transaction {
	t.Helper()
	tx := transaction.NewTransaction()
	_, i, err := AddTokenInput(tx, d, in)
	if err != nil {
		t.Fatal(err)
	}
	to, _ := P2PKH(d.IdentityKey())
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: to})
	if err := SignTokenInput(tx, d, i, in); err != nil {
		t.Fatal(err)
	}
	return tx
}

// run executes input 0 of tx against the output it spends, with the rules
// the lab chain applies.
func run(tx *transaction.Transaction, prev *transaction.TransactionOutput) error {
	return interpreter.NewEngine().Execute(
		interpreter.WithTx(tx, 0, prev),
		interpreter.WithForkID(),
		interpreter.WithAfterGenesis(),
		interpreter.WithAfterChronicle(),
	)
}

// TestTokenSpend: the commitment token is a spendable output. The payee
// spends it alone with <sig||0x41>; go-sdk's interpreter accepts the spend,
// and refuses another key's signature and a signature over another
// transaction. go-sdk's PushDrop reader reads the same key and field.
func TestTokenSpend(t *testing.T) {
	c := newChain(t, 11)
	payer, payee := keys.LabDeriver("token payer"), keys.LabDeriver("token payee")
	ch := keys.ChannelID(h32("token channel"))
	payload := Payload{ContractHash: h32("contract"), Seq: 4, UsageRoot: h32("root"), SummaryHash: h32("summary")}
	change, _ := P2PKH(payer.IdentityKey())
	coin := walletInput(t, c, payer, "token wallet 1", 20_000)
	net, err := BuildNetTx(NetParams{
		Payer: payer, Recipient: payee.IdentityKey(), Channel: ch, Period: 4, Payload: payload,
		NetSat: 7_500, FeeSat: 200, Inputs: []WalletInput{coin}, ChangeLock: change,
	})
	if err != nil {
		t.Fatal(err)
	}
	prev := net.Outputs[0]
	payeeKey, _ := keys.PayeeNetKey(payee, payer.IdentityKey(), ch, 4)

	// go-sdk's PushDrop reader: the same key, one field, the payload.
	pd := pushdrop.Decode(prev.LockingScript)
	if pd == nil || pd.LockingPublicKey == nil || !pd.LockingPublicKey.IsEqual(payeeKey) ||
		len(pd.Fields) != 1 || len(pd.Fields[0]) != PayloadLen || !bytes.Equal(pd.Fields[0], payload.Bytes()) {
		t.Fatalf("pushdrop.Decode: %+v", pd)
	}

	in := WalletInput{Tx: net, Vout: 0, KeyID: keys.NetKeyID(ch, 4), Counterparty: keys.Other(payer.IdentityKey())}
	tx := tokenSpend(t, payee, in, 7_400)
	u := *tx.Inputs[0].UnlockingScript
	// <sig||0x41> and nothing else: one push of a DER signature and the
	// sighash byte.
	if n := int(u[0]); n != len(u)-1 || u[len(u)-1] != 0x41 || u[1] != 0x30 {
		t.Fatalf("unlocking script %x", u)
	}
	if err := run(tx, prev); err != nil {
		t.Fatalf("the payee's spend: %v", err)
	}

	// Another key's signature fails: the payer's own key under the same
	// key id, and a stranger's.
	for name, d := range map[string]*keys.LocalDeriver{"payer": payer, "stranger": keys.LabDeriver("token stranger")} {
		bad, _ := transaction.NewTransactionFromBytes(tx.Bytes())
		sh, err := tx.CalcInputSignatureHash(0, SigHash)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := d.SignDigest(in.KeyID, keys.Other(payee.IdentityKey()), sh)
		if err != nil {
			t.Fatal(err)
		}
		der, _ := sig.ToDER()
		bu := &script.Script{}
		_ = bu.AppendPushData(append(der, byte(SigHash)))
		bad.Inputs[0].UnlockingScript = bu
		if err := run(bad, prev); err == nil {
			t.Fatalf("%s's signature spends the token", name)
		}
	}
	// AddTokenInput refuses a deriver whose key is not the token's.
	if _, _, err := AddTokenInput(transaction.NewTransaction(), payer, in); !errors.Is(err, ErrTokenInput) {
		t.Fatalf("wrong deriver: %v", err)
	}
	// It refuses an output that is not a token (the change, P2PKH).
	if _, _, err := AddTokenInput(transaction.NewTransaction(), payee, WalletInput{Tx: net, Vout: 1, KeyID: in.KeyID, Counterparty: in.Counterparty}); !errors.Is(err, ErrTokenInput) {
		t.Fatalf("not a token: %v", err)
	}

	// SignTokenInput refuses an input that does not spend the token named:
	// another output of the same transaction, and another transaction.
	if err := SignTokenInput(tx, payee, 0, WalletInput{Tx: net, Vout: 1, KeyID: in.KeyID, Counterparty: in.Counterparty}); !errors.Is(err, ErrTokenInput) {
		t.Fatalf("another output: %v", err)
	}
	if err := SignTokenInput(tx, payee, 0, WalletInput{Tx: coin.Tx, Vout: 0, KeyID: in.KeyID, Counterparty: in.Counterparty}); !errors.Is(err, ErrTokenInput) {
		t.Fatalf("another transaction: %v", err)
	}
	if err := SignTokenInput(tx, payee, 1, in); !errors.Is(err, ErrTokenInput) {
		t.Fatalf("no such input: %v", err)
	}
	if err := SignTokenInput(tx, payee, 0, WalletInput{Vout: 0, KeyID: in.KeyID, Counterparty: in.Counterparty}); !errors.Is(err, ErrTokenInput) {
		t.Fatalf("no source transaction: %v", err)
	}

	// The payee's signature over a different transaction fails: the same
	// unlocking script on a spend that pays another amount, or elsewhere.
	other := tokenSpend(t, payee, in, 7_399)
	moved, _ := transaction.NewTransactionFromBytes(tx.Bytes())
	moved.Inputs[0].UnlockingScript = other.Inputs[0].UnlockingScript
	if err := run(moved, prev); err == nil {
		t.Fatal("a signature over another transaction spends the token")
	}
	thief, _ := transaction.NewTransactionFromBytes(tx.Bytes())
	thief.Outputs[0].LockingScript = change
	if err := run(thief, prev); err == nil {
		t.Fatal("the spend's output was changed under the signature")
	}
	// An empty unlocking script fails.
	empty, _ := transaction.NewTransactionFromBytes(tx.Bytes())
	empty.Inputs[0].UnlockingScript = &script.Script{}
	if err := run(empty, prev); err == nil {
		t.Fatal("an empty unlocking script spends the token")
	}

	// The lab chain accepts the net settlement and then the payee's spend,
	// and refuses the altered spends.
	ctx := context.Background()
	if _, err := (ChainBroadcaster{Chain: c}).Broadcast(ctx, net); err != nil {
		t.Fatal(err)
	}
	if _, err := (ChainBroadcaster{Chain: c}).Broadcast(ctx, moved); err == nil {
		t.Fatal("the chain took a signature over another transaction")
	}
	if _, err := (ChainBroadcaster{Chain: c}).Broadcast(ctx, tx); err != nil {
		t.Fatalf("the chain refused the payee's spend: %v", err)
	}
	if _, err := c.Mine(); err != nil {
		t.Fatal(err)
	}
	beef, _ := c.AtomicBEEF(*tx.TxID())
	if _, err := VerifyAtomicBEEF(ctx, beef, tx.TxID(), c.Tracker(), 1); err != nil {
		t.Fatal(err)
	}
}

func newChain(t *testing.T, seed uint64) *labchain.Chain {
	t.Helper()
	c, err := labchain.New(labchain.Options{Seed: seed})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// walletInput mints a lab UTXO locked to d's key under keyID.
func walletInput(t *testing.T, c *labchain.Chain, d keys.Deriver, keyID string, sats uint64) WalletInput {
	t.Helper()
	pub, err := d.DerivePublicKey(keyID, keys.Anyone(), true)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := c.FundKey(pub, sats)
	if err != nil {
		t.Fatal(err)
	}
	return WalletInput{Tx: tx, Vout: 0, KeyID: keyID, Counterparty: keys.Anyone()}
}

// spend builds a signed P2PKH spend of in paying sats to lock.
func spend(t *testing.T, d keys.Deriver, in WalletInput, lock *script.Script, sats uint64) *transaction.Transaction {
	t.Helper()
	tx := transaction.NewTransaction()
	_, pubs, err := AddWalletInputs(tx, d, []WalletInput{in})
	if err != nil {
		t.Fatal(err)
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
	if err := SignWalletInputs(tx, d, []WalletInput{in}, pubs); err != nil {
		t.Fatal(err)
	}
	return tx
}

func TestSPVWrapper(t *testing.T) {
	ctx := context.Background()
	c := newChain(t, 1)
	alice := keys.LabDeriver("alice")
	in := walletInput(t, c, alice, "lab wallet 1", 10_000)
	lock, _ := P2PKH(keys.LabKey("bob").PubKey())
	tx := spend(t, alice, in, lock, 9_000)
	txid, err := c.Submit(tx)
	if err != nil {
		t.Fatal(err)
	}
	beef, err := c.AtomicBEEF(txid)
	if err != nil {
		t.Fatal(err)
	}
	tracker := c.Tracker()

	// Nil trackers: go-sdk would reach WhatsOnChain for an untyped nil and
	// dereference a typed one.
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, nil, 1); !errors.Is(err, ErrNilTracker) {
		t.Fatalf("nil tracker: %v", err)
	}
	var typedNil *labchain.HeaderStore
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, typedNil, 1); !errors.Is(err, ErrNilTracker) {
		t.Fatalf("typed nil tracker: %v", err)
	}
	if _, err := VerifyTx(ctx, tx, nil, 0); !errors.Is(err, ErrNilTracker) {
		t.Fatalf("VerifyTx nil tracker: %v", err)
	}
	if _, err := VerifyTx(ctx, nil, tracker, 0); !errors.Is(err, ErrNilTx) {
		t.Fatalf("nil tx: %v", err)
	}

	// Unmined: scripts and the proven parent verify; depth 0 passes, depth 1
	// is retryable.
	if p, err := VerifyAtomicBEEF(ctx, beef, &txid, tracker, 0); err != nil || p.Txid != txid || p.Confirmations != 0 {
		t.Fatalf("depth 0 unmined: %v %+v", err, p)
	}
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, tracker, 1); !errors.Is(err, ErrUnmined) || !Retryable(err) {
		t.Fatalf("unmined at depth 1: %v", err)
	}

	blk, err := c.Mine()
	if err != nil {
		t.Fatal(err)
	}
	beef, _ = c.AtomicBEEF(txid)
	p, err := VerifyAtomicBEEF(ctx, beef, &txid, tracker, 1)
	if err != nil || p.BlockHeight != blk.Height || p.Confirmations != 1 {
		t.Fatalf("mined depth 1: %v %+v", err, p)
	}
	// One block short of depth 3, then deep enough.
	_ = c.MineEmpty(1)
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, tracker, 3); !errors.Is(err, ErrDepth) || !Retryable(err) {
		t.Fatalf("one block short: %v", err)
	}
	_ = c.MineEmpty(1)
	if p, err := VerifyAtomicBEEF(ctx, beef, &txid, tracker, 3); err != nil || p.Confirmations != 3 {
		t.Fatalf("depth 3: %v %+v", err, p)
	}

	// Refusals before parse and on the subject.
	other := chainhash.Hash{1}
	if _, err := VerifyAtomicBEEF(ctx, beef, &other, tracker, 1); !errors.Is(err, ErrSubject) {
		t.Fatalf("subject: %v", err)
	}
	if _, err := VerifyAtomicBEEF(ctx, make([]byte, MaxBEEFBytes+1), nil, tracker, 1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized: %v", err)
	}
	if _, err := VerifyAtomicBEEF(ctx, tx.Bytes(), nil, tracker, 1); !errors.Is(err, ErrBEEF) {
		t.Fatalf("raw tx as BEEF: %v", err)
	}
	trunc := append([]byte(nil), beef[:len(beef)/2]...)
	if _, err := VerifyAtomicBEEF(ctx, trunc, nil, tracker, 1); !errors.Is(err, ErrBEEF) {
		t.Fatalf("truncated: %v", err)
	}
	// A tracker that has not reached the proof's block gave no verdict: the
	// evidence is not accepted, and the refusal is retryable.
	foreign := newChain(t, 2)
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, foreign.Tracker(), 1); !errors.Is(err, ErrDepth) || !Retryable(err) {
		t.Fatalf("tracker behind the block: %v", err)
	}
	// Once it is past that height, a tracker of another chain knows no such
	// root, and that is final.
	_ = foreign.MineEmpty(5)
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, foreign.Tracker(), 1); !errors.Is(err, ErrSPV) || Retryable(err) {
		t.Fatalf("foreign tracker: %v", err)
	}
	// A spend with a bad signature fails SPV while unmined.
	bad := spend(t, alice, walletInput(t, c, alice, "lab wallet 2", 5_000), lock, 4_000)
	(*bad.Inputs[0].UnlockingScript)[10] ^= 1
	if _, err := VerifyTx(ctx, bad, tracker, 0); !errors.Is(err, ErrSPV) {
		t.Fatalf("bad script: %v", err)
	}
}

func seeded(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)) }

func exampleParams() Params {
	// Example values, not terms.
	return Params{
		PeriodSec: 60, MaxUnsettledPeriods: 3, JitterPct: 20, AmountThresholdSat: 5_000, UnitsThreshold: 1_000_000,
		MinimumSettlementSat: 546, SafetyBlocks: 2, RollMarginSat: 2_000,
	}
}

func TestTriggerJitterDeterministic(t *testing.T) {
	p := exampleParams()
	a, err := NewTrigger(p, seeded(42))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewTrigger(p, seeded(42))
	ea, aa, ua := a.Thresholds()
	eb, ab, ub := b.Thresholds()
	if ea != eb || aa != ab || ua != ub {
		t.Fatal("same seed, different thresholds")
	}
	varied := false
	for s := uint64(0); s < 200; s++ {
		tr, _ := NewTrigger(p, seeded(s))
		e, amt, u := tr.Thresholds()
		if e < 144*time.Second || e > 216*time.Second {
			t.Fatalf("seed %d: elapsed %v outside 180s +-20%%", s, e)
		}
		if amt < 4_000 || amt > 6_000 || u < 800_000 || u > 1_200_000 {
			t.Fatalf("seed %d: amount %d units %d outside +-20%%", s, amt, u)
		}
		if e != ea {
			varied = true
		}
	}
	if !varied {
		t.Fatal("jitter never varied")
	}
	p.JitterPct = 0
	z, _ := NewTrigger(p, seeded(1))
	if e, amt, u := z.Thresholds(); e != 180*time.Second || amt != 5_000 || u != 1_000_000 {
		t.Fatalf("zero jitter: %v %d %d", e, amt, u)
	}
	if _, err := NewTrigger(p, CryptoRand()); err != nil {
		t.Fatal(err)
	}
}

func TestTriggerParamRefusals(t *testing.T) {
	for name, f := range map[string]func(p *Params){
		"period 0":    func(p *Params) { p.PeriodSec = 0 },
		"unsettled 0": func(p *Params) { p.MaxUnsettledPeriods = 0 },
		"jitter 100":  func(p *Params) { p.JitterPct = 100 },
		"amount":      func(p *Params) { p.AmountThresholdSat = math.MaxUint64 },
		"safety 0":    func(p *Params) { p.SafetyBlocks = 0 },
	} {
		p := exampleParams()
		f(&p)
		if _, err := NewTrigger(p, seeded(1)); !errors.Is(err, ErrParams) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := NewTrigger(exampleParams(), nil); !errors.Is(err, ErrParams) {
		t.Error("nil rand accepted")
	}
	// The longest contract bound saturates instead of overflowing.
	p := exampleParams()
	p.PeriodSec, p.MaxUnsettledPeriods, p.JitterPct = 366*24*3600, 10_000, 99
	tr, err := NewTrigger(p, seeded(3))
	if err != nil {
		t.Fatal(err)
	}
	if e, _, _ := tr.Thresholds(); e <= 0 {
		t.Fatalf("elapsed overflowed: %v", e)
	}
}

func TestTriggerEvaluate(t *testing.T) {
	p := exampleParams()
	p.JitterPct = 0
	tr, _ := NewTrigger(p, seeded(9))
	start := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	base := Progress{
		LegStart: start, Now: start.Add(time.Minute), OwedSinceSettleSat: 1_000, UnitsSinceSettle: 10,
		Height: 1000, RefundLockTime: 1100, RemainingDepositSat: 50_000,
	}
	cases := []struct {
		name string
		f    func(p *Progress)
		want Decision
	}{
		{"quiet", func(*Progress) {}, Decision{}},
		{"nothing owed", func(p *Progress) { p.OwedSinceSettleSat = 0; p.Height = 1099 }, Decision{}},
		// Lock 1100, SafetyBlocks 2: the refund is final for block 1101. At
		// tip 1096 the settlement would have 3 blocks; at tip 1097 exactly 2,
		// so it fires there (the old bound fired a block late, and with
		// SafetyBlocks 0 at the tip the refund could already follow).
		{"refund safety one block short", func(p *Progress) { p.Height = 1096 }, Decision{}},
		{"refund safety edge", func(p *Progress) { p.Height = 1097 }, Decision{Fire: true, Reason: ReasonRefundSafety}},
		{"refund safety", func(p *Progress) { p.Height = 1098 }, Decision{Fire: true, Reason: ReasonRefundSafety}},
		{"refund safety below minimum", func(p *Progress) { p.Height = 1098; p.OwedSinceSettleSat = 10 }, Decision{Fire: true, Reason: ReasonRefundSafety}},
		{"deposit", func(p *Progress) { p.RemainingDepositSat = 1_999 }, Decision{Fire: true, Reason: ReasonDeposit}},
		{"elapsed", func(p *Progress) { p.Now = start.Add(180 * time.Second) }, Decision{Fire: true, Reason: ReasonElapsed}},
		{"elapsed below minimum", func(p *Progress) { p.Now = start.Add(time.Hour); p.OwedSinceSettleSat = 1 }, Decision{Fire: true, Reason: ReasonElapsed}},
		{"amount", func(p *Progress) { p.OwedSinceSettleSat = 5_000 }, Decision{Fire: true, Reason: ReasonAmount}},
		{"units", func(p *Progress) { p.UnitsSinceSettle = 1_000_000 }, Decision{Fire: true, Reason: ReasonUnits}},
		{"units carried below minimum", func(p *Progress) { p.UnitsSinceSettle = 2_000_000; p.OwedSinceSettleSat = 545 }, Decision{Reason: ReasonUnits, Carried: true}},
	}
	for _, c := range cases {
		pr := base
		c.f(&pr)
		if got := tr.Evaluate(pr); got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
	// An amount threshold below the minimum carries.
	p.AmountThresholdSat = 100
	tr2, _ := NewTrigger(p, seeded(9))
	pr := base
	pr.OwedSinceSettleSat = 200
	if got := tr2.Evaluate(pr); got != (Decision{Reason: ReasonAmount, Carried: true}) {
		t.Errorf("amount carried: %+v", got)
	}
	// Disabled thresholds never fire.
	p.AmountThresholdSat, p.UnitsThreshold = 0, 0
	tr3, _ := NewTrigger(p, seeded(9))
	pr = base
	pr.OwedSinceSettleSat, pr.UnitsSinceSettle = 1<<40, 1<<40
	if got := tr3.Evaluate(pr); got.Fire {
		t.Errorf("disabled thresholds fired: %+v", got)
	}
}

func TestScaleBP(t *testing.T) {
	for _, c := range []struct {
		x    uint64
		j    int64
		want uint64
	}{
		{10_000, 0, 10_000}, {10_000, 2_000, 12_000}, {10_000, -2_000, 8_000}, {1, 9_900, 1},
		{math.MaxUint64, 0, math.MaxUint64}, {math.MaxUint64, 9_900, math.MaxUint64}, {math.MaxUint64 / 2, -9_900, math.MaxUint64 / 2 / 100},
	} {
		if got := scaleBP(c.x, c.j); got != c.want {
			t.Errorf("scaleBP(%d, %d) = %d, want %d", c.x, c.j, got, c.want)
		}
	}
	r := seeded(5)
	for i := 0; i < 10_000; i++ {
		if j := drawBP(r, 20); j < -2_000 || j > 2_000 {
			t.Fatalf("draw %d out of range", j)
		}
	}
}

func TestNet(t *testing.T) {
	for _, c := range []struct {
		ab, ba uint64
		want   NetSummary
	}{
		{100, 40, NetSummary{100, 40, SideA, 60}},
		{40, 100, NetSummary{40, 100, SideB, 60}},
		{70, 70, NetSummary{70, 70, SideNone, 0}},
		{0, 0, NetSummary{}},
	} {
		if got := Net(c.ab, c.ba); got != c.want {
			t.Errorf("Net(%d, %d) = %+v", c.ab, c.ba, got)
		}
	}
}

func TestNetSettlementTx(t *testing.T) {
	ctx := context.Background()
	c := newChain(t, 3)
	a, b := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	ch := keys.ChannelID(h32("sovereign link a to b"))
	sum := Net(12_000, 4_500) // example amounts
	if sum.Payer != SideA {
		t.Fatal("net payer")
	}
	payload := Payload{ContractHash: h32("contract a to b"), Seq: 4, UsageRoot: h32("root"), SummaryHash: h32("summary")}
	in := walletInput(t, c, a, "station wallet 1", 20_000)
	change, _ := P2PKH(a.IdentityKey())
	params := NetParams{
		Payer: a, Recipient: b.IdentityKey(), Channel: ch, Period: 4, Payload: payload,
		NetSat: sum.NetSat, FeeSat: 200, Inputs: []WalletInput{in}, ChangeLock: change,
	}
	tx, err := BuildNetTx(params)
	if err != nil {
		t.Fatal(err)
	}
	if len(tx.Outputs) != 2 || tx.Outputs[0].Satoshis != 7_500 || tx.Outputs[1].Satoshis != 20_000-7_500-200 {
		t.Fatalf("outputs %d", len(tx.Outputs))
	}
	// B checks with its own derivation of its "<channel_id> net <period>" key.
	bKey, _ := keys.PayeeNetKey(b, a.IdentityKey(), ch, 4)
	if err := CheckNetTx(tx, bKey, sum.NetSat, payload); err != nil {
		t.Fatal(err)
	}
	wrong := payload
	wrong.Seq = 5
	if err := CheckNetTx(tx, bKey, sum.NetSat, wrong); !errors.Is(err, ErrNet) {
		t.Fatalf("wrong payload: %v", err)
	}
	wrong = payload
	wrong.SummaryHash = h32("another summary")
	if err := CheckNetTx(tx, bKey, sum.NetSat, wrong); !errors.Is(err, ErrNet) {
		t.Fatalf("mismatched summary: %v", err)
	}
	if err := CheckNetTx(tx, bKey, sum.NetSat+1, payload); !errors.Is(err, ErrNet) {
		t.Fatalf("short payment: %v", err)
	}
	if err := CheckNetTx(tx, bKey, sum.NetSat-1, payload); err != nil {
		t.Fatalf("overpayment: %v", err)
	}
	otherKey, _ := keys.PayeeNetKey(b, a.IdentityKey(), ch, 5)
	if err := CheckNetTx(tx, otherKey, sum.NetSat, payload); !errors.Is(err, ErrNet) {
		t.Fatalf("wrong key: %v", err)
	}
	// A channel settlement key with the same number is another key.
	setKey, _ := keys.PayeeSettlementKey(b, a.IdentityKey(), ch, 4)
	if err := CheckNetTx(tx, setKey, sum.NetSat, payload); !errors.Is(err, ErrNet) {
		t.Fatalf("settlement key: %v", err)
	}
	// A non-final sequence, or outputs past the money supply, are refused.
	nf, _ := transaction.NewTransactionFromBytes(tx.Bytes())
	nf.Inputs[0].SequenceNumber = 0xfffffffe
	if err := CheckNetTx(nf, bKey, sum.NetSat, payload); !errors.Is(err, ErrNet) {
		t.Fatalf("non-final sequence: %v", err)
	}
	// Shape: a third output, the old data output form, a P2PKH output 0, or
	// a token with OP_2DROP, is refused.
	p2pkh0, _ := P2PKH(bKey)
	for name, f := range map[string]func(x *transaction.Transaction){
		"three outputs": func(x *transaction.Transaction) {
			x.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: change})
		},
		"no outputs": func(x *transaction.Transaction) { x.Outputs = nil },
		"old form: P2PKH and a data output": func(x *transaction.Transaction) {
			data := script.Script(oldPayloadScript(payload.Bytes()))
			x.Outputs = []*transaction.TransactionOutput{
				{Satoshis: 7_500, LockingScript: p2pkh0}, {Satoshis: 0, LockingScript: &data}, x.Outputs[1],
			}
		},
		"old data output as output 0": func(x *transaction.Transaction) {
			data := script.Script(oldPayloadScript(payload.Bytes()))
			x.Outputs[0].LockingScript = &data
		},
		"P2PKH output 0": func(x *transaction.Transaction) { x.Outputs[0].LockingScript = p2pkh0 },
		"OP_2DROP": func(x *transaction.Transaction) {
			l := append(script.Script(nil), *x.Outputs[0].LockingScript...)
			l[TokenLockLen-1] = script.Op2DROP
			x.Outputs[0].LockingScript = &l
		},
		"outputs overflow": func(x *transaction.Transaction) {
			x.Outputs[1].Satoshis = ^uint64(0) - x.Outputs[0].Satoshis + 1
		},
	} {
		x, err := transaction.NewTransactionFromBytes(tx.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		f(x)
		if err := CheckNetTx(x, bKey, sum.NetSat, payload); !errors.Is(err, ErrNet) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, err := (ChainBroadcaster{Chain: c}).Broadcast(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Mine(); err != nil {
		t.Fatal(err)
	}
	beef, _ := c.AtomicBEEF(*tx.TxID())
	if _, err := VerifyAtomicBEEF(ctx, beef, tx.TxID(), c.Tracker(), 1); err != nil {
		t.Fatal(err)
	}
	// MinedProof: the proof's root against the tracker's header.
	if got, h, _, err := MinedProof(ctx, beef, tx.TxID(), c.Tracker()); err != nil || h != c.Height() || !got.TxID().Equal(*tx.TxID()) {
		t.Fatalf("mined proof: %v at %d", err, h)
	}
	if _, _, _, err := MinedProof(ctx, beef, &chainhash.Hash{1}, c.Tracker()); !errors.Is(err, ErrSubject) {
		t.Fatalf("other subject: %v", err)
	}
	if _, _, _, err := MinedProof(ctx, beef, tx.TxID(), labchain.NewHeaderStore()); !errors.Is(err, ErrSPV) {
		t.Fatalf("headers more than MaxRootAhead below the block: %v", err)
	}
	behind, _ := labchain.New(labchain.Options{Seed: 8, StartHeight: c.Height() - 3, GrindBits: 1})
	if _, _, _, err := MinedProof(ctx, beef, tx.TxID(), behind.Tracker()); !errors.Is(err, ErrNoVerdict) {
		t.Fatalf("headers a few blocks below the block: %v", err)
	}
	other, _ := labchain.New(labchain.Options{Seed: 9, StartHeight: c.Height() + 5, GrindBits: 1})
	_ = other.MineEmpty(1)
	if _, _, _, err := MinedProof(ctx, beef, tx.TxID(), other.Tracker()); errors.Is(err, ErrNoVerdict) || err == nil {
		t.Fatalf("another chain's header at the height: %v", err)
	}

	// Refusals.
	for name, f := range map[string]func(p *NetParams){
		"period 0":       func(p *NetParams) { p.Period = 0; p.Payload.Seq = 0 },
		"period big":     func(p *NetParams) { p.Period = 1 << 32; p.Payload.Seq = 0 },
		"payload seq":    func(p *NetParams) { p.Payload.Seq = 9 },
		"zero net":       func(p *NetParams) { p.NetSat = 0 },
		"short inputs":   func(p *NetParams) { p.NetSat = 19_900 },
		"no inputs":      func(p *NetParams) { p.Inputs = nil },
		"no change lock": func(p *NetParams) { p.ChangeLock = nil },
		"foreign input":  func(p *NetParams) { p.Inputs = []WalletInput{walletInput(t, c, b, "station wallet 1", 20_000)} },
		"nil payer":      func(p *NetParams) { p.Payer = nil },
	} {
		p := params
		p.Inputs = []WalletInput{walletInput(t, c, a, "station wallet 2", 20_000)}
		f(&p)
		if _, err := BuildNetTx(p); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestNetPeriod(t *testing.T) {
	for _, c := range []struct {
		prev, pos int64
		side      Side
		sat       uint64
	}{{0, 500, SideA, 500}, {500, 200, SideB, 300}, {200, 200, SideNone, 0}, {-100, 50, SideA, 150}} {
		if s, n := NetDue(c.prev, c.pos); s != c.side || n != c.sat {
			t.Errorf("NetDue(%d, %d) = %d %d", c.prev, c.pos, s, n)
		}
	}
	doc := NetPeriod{A: "02aa", B: "03bb", Period: 3, Payer: "a", NetSat: 7, Schema: NetPeriodSchema,
		AToB: NetHalf{ChannelID: "ab", OwedSat: 10}, BToA: NetHalf{ChannelID: "ba", OwedSat: 3}}
	b, err := doc.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(b), `{"a":"02aa","a_to_b":{"channel_id":"ab","owed_sat":10,`) {
		t.Fatalf("not canonical: %s", b)
	}
	// Golden: every member, both channel ids included, in canonical order.
	full := NetPeriod{A: "02aa", B: "03bb", Period: 3, Payer: "a", NetSat: 7, Schema: NetPeriodSchema,
		AToB: NetHalf{ChannelID: "ab01", OwedSat: 10, SummaryHash: "11", UsageRoot: "22"},
		BToA: NetHalf{ChannelID: "ba02", OwedSat: 3, SummaryHash: "33", UsageRoot: "44"}}
	fb, err := full.Encode()
	if err != nil {
		t.Fatal(err)
	}
	const golden = `{"a":"02aa","a_to_b":{"channel_id":"ab01","owed_sat":10,"summary_hash":"11","usage_root":"22"},` +
		`"b":"03bb","b_to_a":{"channel_id":"ba02","owed_sat":3,"summary_hash":"33","usage_root":"44"},` +
		`"net_sat":7,"payer":"a","period":3,"schema":"channel-net-v1"}`
	if string(fb) != golden {
		t.Fatalf("net period bytes:\n%s\nwant\n%s", fb, golden)
	}
	h1, _ := doc.Hash()
	doc.NetSat = 8
	if h2, _ := doc.Hash(); h1 == h2 {
		t.Fatal("hash ignores the amount")
	}
}

func TestClientBroadcaster(t *testing.T) {
	c := newChain(t, 4)
	ln, err := labchain.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: c.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	cl, err := labchain.NewClient(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	alice := keys.LabDeriver("alice")
	lock, _ := P2PKH(keys.LabKey("bob").PubKey())
	tx := spend(t, alice, walletInput(t, c, alice, "lab wallet 1", 3_000), lock, 2_900)
	txid, err := ClientBroadcaster{Client: cl}.Broadcast(context.Background(), tx)
	if err != nil || txid != *tx.TxID() {
		t.Fatalf("broadcast: %v", err)
	}
	if _, err := (ClientBroadcaster{}).Broadcast(context.Background(), tx); err == nil {
		t.Fatal("nil client accepted")
	}
	if _, err := (ChainBroadcaster{}).Broadcast(context.Background(), tx); err == nil {
		t.Fatal("nil chain accepted")
	}
}

// A settlement or funding transaction is a payment: accepted unmined at
// depth 0 it must be final, or it could be replaced before it is mined.
// bcommon's verify.Check (the carrier SPV) has no finality rule; VerifyTx
// must not inherit that.
func TestSPVRefusesNonFinalPayment(t *testing.T) {
	ctx := context.Background()
	c := newChain(t, 2)
	alice := keys.LabDeriver("alice")
	in := walletInput(t, c, alice, "lab wallet 1", 10_000)
	lock, _ := P2PKH(keys.LabKey("bob").PubKey())

	tx := transaction.NewTransaction()
	_, pubs, err := AddWalletInputs(tx, alice, []WalletInput{in})
	if err != nil {
		t.Fatal(err)
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 9_000, LockingScript: lock})
	tx.LockTime = c.Height() + 10
	tx.Inputs[0].SequenceNumber = 0
	if err := SignWalletInputs(tx, alice, []WalletInput{in}, pubs); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyTx(ctx, tx, c.Tracker(), 0); !errors.Is(err, ErrSPV) || Retryable(err) {
		t.Fatalf("non-final unmined payment: %v, want ErrSPV", err)
	}

	// The same spend, final, passes: the refusal is finality, nothing else.
	final := spend(t, alice, in, lock, 9_000)
	if _, err := VerifyTx(ctx, final, c.Tracker(), 0); err != nil {
		t.Fatalf("final payment: %v", err)
	}
}

// viewTracker is a chain tracker seen through a header source that may be
// behind (cap), unable to give its tip (tipErr), or asked to show the
// blocks it counts (prove, when proves is set).
type viewTracker struct {
	t      *labchain.HeaderStore
	cap    uint32
	tipErr error
	err    error // IsValidRootForHeight answers it
	asked  [][2]uint32
	roots  []chainhash.Hash
	prove  error
}

func (v *viewTracker) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, h uint32) (bool, error) {
	if v.err != nil {
		return false, v.err
	}
	if v.cap != 0 && h > v.cap {
		return false, nil
	}
	return v.t.IsValidRootForHeight(ctx, root, h)
}

func (v *viewTracker) CurrentHeight(ctx context.Context) (uint32, error) {
	if v.tipErr != nil {
		// a number comes back with the error: it must not be used
		return v.cap, v.tipErr
	}
	h, err := v.t.CurrentHeight(ctx)
	if err == nil && v.cap != 0 && h > v.cap {
		h = v.cap
	}
	return h, err
}

type provingTracker struct{ *viewTracker }

func (p provingTracker) ProveDepth(_ context.Context, height, depth uint32, root chainhash.Hash) error {
	p.asked = append(p.asked, [2]uint32{height, depth})
	p.roots = append(p.roots, root)
	return p.prove
}

// TestVerifyTxTipIsNotProof: what a tracker's tip decides. Evidence a block
// or two above the tip waits; further above it is refused for good; a
// tracker that cannot give its tip never turns a failed proof into a wait;
// and a tracker that can show the blocks it counts is asked to.
func TestVerifyTxTipIsNotProof(t *testing.T) {
	ctx := context.Background()
	c := newChain(t, 7)
	alice := keys.LabDeriver("alice")
	lock, _ := P2PKH(keys.LabKey("bob").PubKey())
	tx := spend(t, alice, walletInput(t, c, alice, "lab wallet 1", 5_000), lock, 4_000)
	blk, err := c.SubmitAndMine(tx)
	if err != nil {
		t.Fatal(err)
	}
	txid := *tx.TxID()
	beef, _ := c.AtomicBEEF(txid)
	if blk.Height <= MaxProofAhead+1 {
		t.Fatalf("block %d leaves no room under it", blk.Height)
	}

	for behind := uint32(1); behind <= MaxProofAhead+2; behind++ {
		v := &viewTracker{t: c.Tracker(), cap: blk.Height - behind}
		_, err := VerifyAtomicBEEF(ctx, beef, &txid, v, 1)
		if behind <= MaxProofAhead {
			if !errors.Is(err, ErrDepth) || !Retryable(err) {
				t.Fatalf("tracker %d behind: %v", behind, err)
			}
			continue
		}
		if !errors.Is(err, ErrSPV) || Retryable(err) {
			t.Fatalf("tracker %d behind, past the margin: %v", behind, err)
		}
	}
	// The tracker cannot give its tip: the failed proof stays a refusal.
	v := &viewTracker{t: c.Tracker(), cap: blk.Height - 1, tipErr: errors.New("header source down")}
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, v, 1); !errors.Is(err, ErrSPV) || Retryable(err) {
		t.Fatalf("no tip: %v", err)
	}

	// It cannot answer for the root at all: nothing is known of the proof,
	// and it waits.
	late := errors.New("no answer yet")
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, &viewTracker{t: c.Tracker(), err: late}, 1); !errors.Is(err, ErrUnread) || !errors.Is(err, late) || !Retryable(err) {
		t.Fatalf("no answer for the root: %v", err)
	}

	// A tracker that can show depth is asked for exactly the blocks counted.
	_ = c.MineEmpty(2)
	pv := provingTracker{&viewTracker{t: c.Tracker()}}
	if p, err := VerifyAtomicBEEF(ctx, beef, &txid, pv, 3); err != nil || p.Confirmations != 3 {
		t.Fatalf("shown: %v", err)
	}
	if len(pv.asked) != 1 || pv.asked[0] != [2]uint32{blk.Height, 3} {
		t.Fatalf("asked %v", pv.asked)
	}
	// With the root the proof itself computes: the block's own.
	if ok, err := c.Tracker().IsValidRootForHeight(ctx, &pv.roots[0], blk.Height); err != nil || !ok {
		t.Fatalf("the prover was given a root that is not the block's: %v %v", ok, err)
	}
	// Not asked while the count is short, or for depth 0.
	pv.asked = nil
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, pv, 4); !errors.Is(err, ErrDepth) || len(pv.asked) != 0 {
		t.Fatalf("short: %v, asked %v", err, pv.asked)
	}
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, pv, 0); err != nil || len(pv.asked) != 0 {
		t.Fatalf("depth 0: %v, asked %v", err, pv.asked)
	}
	// It cannot show them yet: retryable. It shows they do not link: final.
	pv.prove = errors.New("the source does not hold that height")
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, pv, 3); !errors.Is(err, ErrDepth) || !Retryable(err) {
		t.Fatalf("not shown yet: %v", err)
	}
	pv.prove = fmt.Errorf("%w: header 9 names another parent", ErrDepthRefuted)
	if _, err := VerifyAtomicBEEF(ctx, beef, &txid, pv, 3); !errors.Is(err, ErrSPV) || Retryable(err) {
		t.Fatalf("refuted: %v", err)
	}
}
