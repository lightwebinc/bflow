package channel

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

func TestRegistry(t *testing.T) {
	r := NewRegistry()
	a, b := keys.LabKey("a").PubKey(), keys.LabKey("b").PubKey()
	id, _ := keys.NewChannelID()
	if err := r.Claim(a, id); err != nil {
		t.Fatal(err)
	}
	if err := r.Claim(a, id); !errors.Is(err, ErrReused) {
		t.Fatalf("reuse with the same counterparty: %v", err)
	}
	if err := r.Claim(b, id); err != nil {
		t.Fatalf("same id, other counterparty: %v", err)
	}
	id2, _ := keys.NewChannelID()
	if err := r.Claim(a, id2); err != nil {
		t.Fatal(err)
	}
	if err := r.Claim(nil, id); err == nil {
		t.Fatal("nil counterparty accepted")
	}
}

func TestFundingLockShape(t *testing.T) {
	l := newLab(t, 1)
	lk, _ := keys.PayerLegKeys(l.payerD, l.payeeD.IdentityKey(), l.payer.Terms().Channel, 1)
	pk, _ := keys.PayeeLegKeys(l.payeeD, l.payerD.IdentityKey(), l.payer.Terms().Channel, 1)
	a, _ := FundingLock(lk)
	b, _ := FundingLock(pk)
	if !bytes.Equal(*a, *b) {
		t.Fatal("payer and payee derive different 2-of-2 scripts")
	}
	s := *a
	if len(s) != 71 || s[0] != script.Op2 || s[69] != script.Op2 || s[70] != script.OpCHECKMULTISIG ||
		!bytes.Equal(s[2:35], lk.PayerFund.Compressed()) || !bytes.Equal(s[36:69], lk.PayeeFund.Compressed()) {
		t.Fatalf("2-of-2 is not OP_2 <payer> <payee> OP_2 OP_CHECKMULTISIG: %x", s)
	}
}

func TestOpenHandshake(t *testing.T) {
	l := newLab(t, 1)
	o, err := l.payer.OpenLeg(l.openParams(20))
	if err != nil {
		t.Fatal(err)
	}
	// The funding transaction is held until the refund is counter-signed.
	if _, err := l.payer.FundingTx(o.Leg); !errors.Is(err, ErrState) {
		t.Fatalf("funding released before the ack: %v", err)
	}
	if _, err := l.payer.Refund(o.Leg); !errors.Is(err, ErrState) {
		t.Fatalf("refund before the ack: %v", err)
	}
	h := l.chain.Height()
	pl := l.payerLegCopy(o.Leg)

	altKeys := pl.Keys
	altKeys.PayerRefund = keys.LabKey("elsewhere").PubKey()
	altLeg := pl
	altLeg.Keys = altKeys
	altRefund, _ := BuildRefundTx(&altLeg, exDeposit-exRefundFee)
	feeLeg := pl
	feeRefund, _ := BuildRefundTx(&feeLeg, exDeposit-exSettleFee-1)
	tampered := append([]byte(nil), o.RefundTx...)
	tampered[len(tampered)-1] ^= 1 // lock time
	badSig := append([]byte(nil), o.PayerRefundSig...)
	badSig[len(badSig)-2] ^= 1

	for name, c := range map[string]struct {
		f    func(o *Open)
		want error
	}{
		"contract hash":     {func(o *Open) { o.ContractHash[0] ^= 1 }, ErrOpen},
		"leg":               {func(o *Open) { o.Leg = 2 }, ErrOpen},
		"deposit below fee": {func(o *Open) { o.SettleFeeSat = o.DepositSat }, ErrOpen},
		"lock too soon":     {func(o *Open) { o.RefundLockTime = h + 5 }, ErrOpen},
		"lock is a time":    {func(o *Open) { o.RefundLockTime = labchain.LockTimeThreshold }, ErrOpen},
		"refund too large":  {func(o *Open) { o.RefundTx = make([]byte, MaxRefundTxBytes+1) }, ErrRefund},
		"refund garbage":    {func(o *Open) { o.RefundTx = []byte{1, 2, 3} }, ErrRefund},
		"lock time field":   {func(o *Open) { o.RefundTx = tampered }, ErrRefund},
		"destination":       {func(o *Open) { o.RefundTx = altRefund.Bytes() }, ErrRefund},
		"refund fee":        {func(o *Open) { o.RefundTx = feeRefund.Bytes() }, ErrRefund},
		"payer signature":   {func(o *Open) { o.PayerRefundSig = badSig }, ErrRefund},
	} {
		oo := *o
		c.f(&oo)
		if _, err := l.payee.AckOpen(&oo, h); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	verifyOnly, _ := NewPayee(l.c, DeriverKeys{Payee: l.payeeD, Payer: l.payerD.IdentityKey(), Channel: l.payer.Terms().Channel}, nil, PayeePolicy{})
	if _, err := verifyOnly.AckOpen(o, h); !errors.Is(err, ErrState) {
		t.Fatalf("verify-only payee counter-signed: %v", err)
	}

	ack, err := l.payee.AckOpen(o, h)
	if err != nil {
		t.Fatal(err)
	}
	// A forged ack: the payer's own refund signature, then a signature by the
	// payee's key over another transaction.
	if err := l.payer.HandleOpenAck(&OpenAck{Leg: o.Leg, PayeeRefundSig: o.PayerRefundSig}); !errors.Is(err, ErrRefund) {
		t.Fatalf("payer-signed ack: %v", err)
	}
	other, _ := signFund(l.payeeD, l.payerD.IdentityKey(), l.payer.Terms().Channel, o.Leg, altRefund)
	if err := l.payer.HandleOpenAck(&OpenAck{Leg: o.Leg, PayeeRefundSig: other}); !errors.Is(err, ErrRefund) {
		t.Fatalf("ack over another refund: %v", err)
	}
	if err := l.payer.HandleOpenAck(ack); err != nil {
		t.Fatal(err)
	}
	if err := l.payer.HandleOpenAck(ack); !errors.Is(err, ErrState) {
		t.Fatalf("second ack: %v", err)
	}
	// A second leg on the same outpoint is refused.
	o2 := *o
	o2.Leg = 2
	if _, err := l.payee.AckOpen(&o2, h); !errors.Is(err, ErrOpen) {
		t.Fatalf("outpoint reuse: %v", err)
	}
	ftx, err := l.payer.FundingTx(o.Leg)
	if err != nil {
		t.Fatal(err)
	}
	if *ftx.TxID() != o.FundingOutpoint.Txid {
		t.Fatal("funding txid moved after the refund was signed")
	}
	refund, _ := l.payer.Refund(o.Leg)
	l.mine(ftx)
	if _, err := l.chain.Submit(refund); !errors.Is(err, labchain.ErrNonFinal) {
		t.Fatalf("refund before its lock time: %v", err)
	}
	// Payer refusals of its own parameters.
	for name, f := range map[string]func(p *OpenParams){
		"deposit 0":      func(p *OpenParams) { p.DepositSat = 0 },
		"fee":            func(p *OpenParams) { p.SettleFeeSat = p.DepositSat },
		"refund fee":     func(p *OpenParams) { p.RefundFeeSat = p.SettleFeeSat + 1 },
		"lock 0":         func(p *OpenParams) { p.RefundLockTime = 0 },
		"short inputs":   func(p *OpenParams) { p.DepositSat = exDeposit + 1_000 },
		"no change lock": func(p *OpenParams) { p.ChangeLock = nil },
		"foreign input": func(p *OpenParams) {
			tx, _ := l.chain.FundKey(keys.LabKey("stranger").PubKey(), exDeposit*2)
			p.Inputs = []settle.WalletInput{{Tx: tx, KeyID: "lab wallet 1", Counterparty: keys.Anyone()}}
		},
	} {
		p := l.openParams(20)
		f(&p)
		if _, err := l.payer.OpenLeg(p); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestFundedDepth(t *testing.T) {
	l := newLab(t, 2)
	o, _ := l.payer.OpenLeg(l.openParams(50))
	ack, err := l.payee.AckOpen(o, l.chain.Height())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.payer.HandleOpenAck(ack); err != nil {
		t.Fatal(err)
	}
	ftx, _ := l.payer.FundingTx(o.Leg)
	l.mine(ftx) // one confirmation of two
	beef, _ := l.chain.AtomicBEEF(*ftx.TxID())
	if _, err := l.payer.MarkFunded(l.ctx, o.Leg, beef, l.chain.Tracker()); !errors.Is(err, ErrFunding) || !settle.Retryable(err) {
		t.Fatalf("payer at one confirmation: %v", err)
	}
	f := &Funded{Leg: o.Leg, AtomicBEEF: beef}
	if err := l.payee.Funded(l.ctx, f, l.chain.Tracker()); !settle.Retryable(err) {
		t.Fatalf("payee at one confirmation: %v", err)
	}
	// No commitment counts on an unfunded leg.
	if _, err := l.payer.Commit(1_000, emptySummary()); !errors.Is(err, ErrState) {
		t.Fatalf("payer signed on an unfunded leg: %v", err)
	}
	forged := l.forge(l.payerLegCopy(o.Leg), 1, 1_000, emptySummary())
	if _, err := l.payee.Accept(forged, emptySummary(), nil); !errors.Is(err, ErrLegNotFunded) {
		t.Fatalf("payee on an unfunded leg: %v", err)
	}
	// Evidence for another transaction, and a nil tracker, are refused.
	other, _ := l.chain.AtomicBEEF(*l.wallet(5).Tx.TxID())
	if err := l.payee.Funded(l.ctx, &Funded{Leg: o.Leg, AtomicBEEF: other}, l.chain.Tracker()); !errors.Is(err, settle.ErrSubject) {
		t.Fatalf("foreign evidence: %v", err)
	}
	if err := l.payee.Funded(l.ctx, f, nil); !errors.Is(err, settle.ErrNilTracker) {
		t.Fatalf("nil tracker: %v", err)
	}
	_ = l.chain.MineEmpty(1)
	if _, err := l.payer.MarkFunded(l.ctx, o.Leg, beef, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if err := l.payee.Funded(l.ctx, f, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if err := l.payee.Funded(l.ctx, f, l.chain.Tracker()); !errors.Is(err, ErrState) {
		t.Fatalf("funded twice: %v", err)
	}
	if l.payee.ActiveLeg() != 1 || l.payer.ActiveLeg() != 1 {
		t.Fatal("first funded leg is not active")
	}
	l.commit(1_000, emptySummary())
}

func TestFloorAndCap(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	// The opening commitment: an empty summary, pure headroom (payment leads
	// service).
	cm := l.commit(exCap, emptySummary())
	if cm.Seq != 1 {
		t.Fatalf("opening seq %d", cm.Seq)
	}
	// At the floor, then at floor plus cap.
	l.commit(12_000, summary(1, 12_000))
	l.commit(12_000+exCap, summary(2, 12_000))
	// The payer will not sign outside the band, and the payee refuses a
	// forged one.
	if _, err := l.payer.Commit(30_000, summary(3, 19_999)); !errors.Is(err, ErrAboveCap) {
		t.Fatalf("payer above cap: %v", err)
	}
	if _, err := l.payer.Commit(30_000, summary(3, 30_001)); !errors.Is(err, ErrBelowFloor) {
		t.Fatalf("payer below floor: %v", err)
	}
	leg := l.payerLegCopy(1)
	if _, err := l.payee.Accept(l.forge(leg, 4, 30_001, summary(3, 20_000)), summary(3, 20_000), nil); !errors.Is(err, ErrAboveCap) {
		t.Fatalf("payee above cap: %v", err)
	}
	if _, err := l.payee.Accept(l.forge(leg, 4, 30_000, summary(3, 30_001)), summary(3, 30_001), nil); !errors.Is(err, ErrBelowFloor) {
		t.Fatalf("payee below floor: %v", err)
	}
	// A top-up re-issues the same reconciled summary under its own seq.
	l.commit(22_000, summary(3, 20_000))
	l.commit(25_000, summary(3, 20_000))
	if s, c := l.payer.Best(); s != 5 || c != 25_000 {
		t.Fatalf("payer best %d %d", s, c)
	}
	if b := l.payee.Best(); b.Commitment.Seq != 5 || b.Commitment.CumulativeSat != 25_000 {
		t.Fatalf("payee best %+v", b.Commitment)
	}
}

// highS re-encodes a signature with S replaced by n - S.
func highS(t *testing.T, der []byte) []byte {
	t.Helper()
	sig, err := ec.FromDER(der)
	if err != nil {
		t.Fatal(err)
	}
	s := new(big.Int).Sub(ec.S256().N, sig.S)
	out, err := (&ec.Signature{R: sig.R, S: s}).ToDER()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRefusalsCheapFirst(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	leg := l.payerLegCopy(1)

	// Before any commitment: output 0 not positive, and above the deposit.
	// Neither can be built, so they carry a borrowed signature: the checks
	// fire before the signature is looked at.
	borrowed := l.forge(leg, 1, 1_000, emptySummary()).PayerSig
	zero := &Commitment{Channel: l.payer.Terms().Channel, Leg: 1, Seq: 1, CumulativeSat: 0, SummaryHash: emptySummary().Hash, PayerSig: borrowed}
	over := &Commitment{Channel: l.payer.Terms().Channel, Leg: 1, Seq: 1, CumulativeSat: exDeposit - exSettleFee + 1, SummaryHash: emptySummary().Hash, PayerSig: borrowed}
	for name, c := range map[string]struct {
		cm   *Commitment
		want error
	}{"zero": {zero, ErrOut0}, "over deposit": {over, ErrAboveDeposit}} {
		before := l.payee.ECDSAVerifies()
		if attr, err := l.payee.Accept(c.cm, emptySummary(), nil); !errors.Is(err, c.want) || attr != AttrConnection {
			t.Errorf("%s: %v %v", name, err, attr)
		}
		if l.payee.ECDSAVerifies() != before {
			t.Errorf("%s: ECDSA ran before a cheap refusal", name)
		}
	}

	l.commit(5_000, emptySummary())
	l.commit(8_000, summary(1, 3_000))
	s2 := summary(2, 6_000)
	good := l.forge(leg, 3, 9_000, s2)
	otherSig := l.forge(leg, 4, 9_000, s2).PayerSig
	wrongRoot := s2
	wrongRoot.UsageRoot[0] ^= 1

	// A leg the payee knows but is not funded.
	o2, _ := l.payer.OpenLeg(l.openParams(60))
	ack2, err := l.payee.AckOpen(o2, l.chain.Height())
	if err != nil {
		t.Fatal(err)
	}
	_ = l.payer.HandleOpenAck(ack2)
	leg2 := l.payerLegCopy(2)

	mod := func(f func(c *Commitment)) *Commitment {
		c := *good
		c.PayerSig = append([]byte(nil), good.PayerSig...)
		f(&c)
		return &c
	}
	cases := []struct {
		name  string
		cm    *Commitment
		s     Summary
		want  error
		ecdsa uint64
	}{
		{"unknown channel", mod(func(c *Commitment) { c.Channel[0] ^= 1 }), s2, ErrUnknown, 0},
		{"unknown leg", mod(func(c *Commitment) { c.Leg = 9 }), s2, ErrLegInactive, 0},
		{"unfunded leg", l.forge(leg2, 3, 9_000, s2), s2, ErrLegNotFunded, 0},
		{"seq repeated", l.forge(leg, 2, 9_000, s2), s2, ErrSeq, 0},
		{"seq zero", l.forge(leg, 0, 9_000, s2), s2, ErrSeq, 0},
		{"cumulative decreased", l.forge(leg, 3, 7_999, summary(2, 0)), summary(2, 0), ErrCumulative, 0},
		{"high S", mod(func(c *Commitment) { c.PayerSig = highS(t, c.PayerSig) }), s2, ErrSigEncoding, 0},
		{"not DER", mod(func(c *Commitment) { c.PayerSig = []byte{0x30, 0x01, 0x00} }), s2, ErrSigEncoding, 0},
		{"summary mismatch", good, summary(3, 6_000), ErrSummary, 0},
		{"below floor", good, summary(2, 9_001), ErrBelowFloor, 0},
		{"above cap", l.forge(leg, 3, 20_000, summary(2, 9_000)), summary(2, 9_000), ErrAboveCap, 0},
		{"signature of another tx", mod(func(c *Commitment) { c.PayerSig = otherSig }), s2, ErrSignature, 1},
		{"usage root not the one signed", good, wrongRoot, ErrSignature, 1},
		{"cumulative raised after signing", mod(func(c *Commitment) { c.CumulativeSat = 9_500 }), s2, ErrSignature, 1},
	}
	for _, c := range cases {
		before := l.payee.ECDSAVerifies()
		attr, err := l.payee.Accept(c.cm, c.s, nil)
		if !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
			continue
		}
		if Reason(err) == "" || attr != AttrConnection {
			t.Errorf("%s: reason %q attribution %v", c.name, Reason(err), attr)
		}
		if got := l.payee.ECDSAVerifies() - before; got != c.ecdsa {
			t.Errorf("%s: %d ECDSA verifications, want %d", c.name, got, c.ecdsa)
		}
	}
	if _, err := l.payee.Accept(good, s2, nil); err != nil {
		t.Fatalf("the unmodified commitment: %v", err)
	}
}

func TestBanBudget(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	leg := l.payerLegCopy(1)
	calls := 0
	verifies := func() bool { calls++; return true }
	forged := func() bool { calls++; return false }

	// An honest commitment never checks the envelope.
	cm, _ := l.payer.Commit(5_000, emptySummary())
	if attr, err := l.payee.Accept(cm, emptySummary(), verifies); err != nil || attr != AttrNone || calls != 0 {
		t.Fatalf("honest: %v %v calls %d", err, attr, calls)
	}
	// Refusals whose envelope does not verify never move the channel's
	// budget, however many.
	stale := l.forge(leg, 1, 6_000, emptySummary())
	for i := 0; i < 10; i++ {
		if attr, err := l.payee.Accept(stale, emptySummary(), forged); !errors.Is(err, ErrSeq) || attr != AttrConnection {
			t.Fatalf("unattributable %d: %v %v", i, err, attr)
		}
	}
	good := l.forge(leg, 2, 6_000, emptySummary())
	if _, err := l.payee.Accept(good, emptySummary(), forged); err != nil {
		t.Fatalf("channel banned by unattributable refusals: %v", err)
	}
	// Attributable refusals exhaust the budget (PoC default 3).
	for i := 0; i < 3; i++ {
		if attr, err := l.payee.Accept(stale, emptySummary(), verifies); !errors.Is(err, ErrSeq) || attr != AttrChannel {
			t.Fatalf("attributable %d: %v %v", i, err, attr)
		}
	}
	next := l.forge(leg, 3, 7_000, emptySummary())
	calls = 0
	if attr, err := l.payee.Accept(next, emptySummary(), verifies); !errors.Is(err, ErrBanned) || attr != AttrNone || calls != 0 {
		t.Fatalf("exhausted: %v %v calls %d", err, attr, calls)
	}
	l.payee.ResetPeriod()
	if _, err := l.payee.Accept(next, emptySummary(), verifies); err != nil {
		t.Fatalf("after the period reset: %v", err)
	}
}

func TestSettlementMinedAndVerified(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.commit(5_000, emptySummary())
	s1 := summary(1, 3_000)
	l.commit(8_000, s1)
	tx, err := l.payee.CompleteBest()
	if err != nil {
		t.Fatal(err)
	}
	if len(tx.Outputs) != 2 || tx.Outputs[0].Satoshis != 8_000 ||
		tx.Outputs[1].Satoshis != exDeposit-exSettleFee-8_000 {
		t.Fatalf("outputs")
	}
	if tx.LockTime != 0 || tx.Inputs[0].SequenceNumber != 0xFFFFFFFF {
		t.Fatal("commitment lock time or sequence")
	}
	tokenKey, pl, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
	if err != nil {
		t.Fatal(err)
	}
	terms := l.payee.Terms()
	if k, _ := keys.PayeeSettlementKey(l.payeeD, terms.Payer, terms.Channel, 2); !tokenKey.IsEqual(k) {
		t.Fatal("the token is not locked to the payee's seq 2 key")
	}
	if pl.ContractHash != terms.ContractHash || pl.Seq != 2 || pl.UsageRoot != s1.UsageRoot || pl.SummaryHash != s1.Hash {
		t.Fatalf("payload %+v", pl)
	}
	// SPV before and after mining (the funding parent is proven).
	if _, err := settle.VerifyTx(l.ctx, tx, l.chain.Tracker(), 0); err != nil {
		t.Fatalf("SPV unmined: %v", err)
	}
	l.mine(tx)
	beef, _ := l.chain.AtomicBEEF(*tx.TxID())
	if _, err := settle.VerifyAtomicBEEF(l.ctx, beef, tx.TxID(), l.chain.Tracker(), 1); err != nil {
		t.Fatal(err)
	}
	// The payee, and only it, spends output 0, the commitment token, with
	// its derived key: <sig||0x41> alone.
	mined, _ := l.chain.Transaction(*tx.TxID())
	in := settle.WalletInput{Tx: mined, Vout: 0, KeyID: keys.SettlementKeyID(terms.Channel, 2), Counterparty: keys.Other(terms.Payer)}
	lock, _ := settle.P2PKH(keys.LabKey("payee treasury").PubKey())
	// The payer cannot: its key under the same key id is another key.
	if _, _, err := settle.AddTokenInput(transaction.NewTransaction(), l.payerD, settle.WalletInput{Tx: mined, Vout: 0, KeyID: in.KeyID, Counterparty: keys.Other(terms.Payee)}); !errors.Is(err, settle.ErrTokenInput) {
		t.Fatalf("the payer's key was taken for the token's: %v", err)
	}
	spend := transaction.NewTransaction()
	_, i, err := settle.AddTokenInput(spend, l.payeeD, in)
	if err != nil {
		t.Fatal(err)
	}
	spend.AddOutput(&transaction.TransactionOutput{Satoshis: 7_900, LockingScript: lock})
	if err := settle.SignTokenInput(spend, l.payeeD, i, in); err != nil {
		t.Fatal(err)
	}
	// The unlocking script of a P2PKH output, <sig||0x41> <key>, does not
	// spend a token.
	asP2PKH, _ := transaction.NewTransactionFromBytes(spend.Bytes())
	u := append(script.Script(nil), *spend.Inputs[0].UnlockingScript...)
	payeeKey, _ := keys.PayeeSettlementKey(l.payeeD, terms.Payer, terms.Channel, 2)
	_ = u.AppendPushData(payeeKey.Compressed())
	asP2PKH.Inputs[0].UnlockingScript = &u
	if _, err := l.chain.Submit(asP2PKH); !errors.Is(err, labchain.ErrScript) {
		t.Fatalf("a P2PKH unlocking script on a token: %v", err)
	}
	l.mine(spend)
}

func TestSpillmanOlderCommitmentUnderpaysPayee(t *testing.T) {
	l := newLab(t, 1)
	l.open(8)
	l.commit(5_000, emptySummary())
	older := l.payee.Best()
	l.commit(8_000, summary(1, 3_000))
	newer := l.payee.Best()
	oldTx, err := Complete(older, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	newTx, err := Complete(newer, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	// Both are valid spends of the funding output; the older pays the payee
	// less and the payer more.
	for _, tx := range []*transaction.Transaction{oldTx, newTx} {
		if _, err := settle.VerifyTx(l.ctx, tx, l.chain.Tracker(), 0); err != nil {
			t.Fatalf("SPV: %v", err)
		}
	}
	if !(oldTx.Outputs[0].Satoshis < newTx.Outputs[0].Satoshis && oldTx.Outputs[1].Satoshis > newTx.Outputs[1].Satoshis) {
		t.Fatal("older commitment does not underpay the payee")
	}
	// The payee cannot raise its own payment: the payer's signature covers
	// every output.
	raised, _ := Complete(newer, l.payeeD)
	raised.Outputs[0].Satoshis++
	raised.Outputs[1].Satoshis--
	if _, err := l.chain.Submit(raised); !errors.Is(err, labchain.ErrScript) {
		t.Fatalf("raised output 0: %v", err)
	}
	// Broadcasting the older one first only hurts the payee: the newer is
	// then a double spend, and so is the refund once mature.
	l.mine(oldTx)
	if _, err := l.chain.Submit(newTx); !errors.Is(err, labchain.ErrDoubleSpend) {
		t.Fatalf("newer after older: %v", err)
	}
	_ = l.chain.MineEmpty(10)
	refund, _ := l.payer.Refund(1)
	if _, err := l.chain.Submit(refund); !errors.Is(err, labchain.ErrDoubleSpend) {
		t.Fatalf("refund after a commitment: %v", err)
	}
	// Completing needs the payee's key.
	if _, err := Complete(newer, l.payerD); !errors.Is(err, ErrState) {
		t.Fatalf("payer completed: %v", err)
	}
}

func TestLegRoll(t *testing.T) {
	l := newLab(t, 2)
	l.open(200)
	start := l.clock
	l.commit(5_000, emptySummary())
	l.commit(12_000, summary(1, 4_000))

	// A seeded trigger fires on the elapsed bound (3 periods, +-20%).
	tr, err := settle.NewTrigger(settle.ParamsFrom(l.c, 2, 2*exCap), rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		t.Fatal(err)
	}
	l.clock = start.Add(4 * time.Minute)
	pr, err := l.payee.Progress(1, l.chain.Height(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if pr.OwedSinceSettleSat != 12_000 || !pr.LegStart.Equal(start) {
		t.Fatalf("progress %+v", pr)
	}
	if d := tr.Evaluate(pr); !d.Fire || d.Reason != settle.ReasonElapsed {
		t.Fatalf("trigger %+v", d)
	}

	// SETTLE_INTENT, and the payer opens leg 2.
	o2, err := l.payer.OpenLeg(l.openParams(300))
	if err != nil {
		t.Fatal(err)
	}
	ack2, err := l.payee.AckOpen(o2, l.chain.Height())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.payer.HandleOpenAck(ack2); err != nil {
		t.Fatal(err)
	}
	ftx, _ := l.payer.FundingTx(2)
	l.mine(ftx) // one confirmation of two
	beef2, _ := l.chain.AtomicBEEF(*ftx.TxID())
	if err := l.payee.Funded(l.ctx, &Funded{Leg: 2, AtomicBEEF: beef2}, l.chain.Tracker()); !settle.Retryable(err) {
		t.Fatalf("leg 2 at one confirmation: %v", err)
	}
	if _, err := l.payee.Freeze(1); !errors.Is(err, ErrState) {
		t.Fatalf("froze before leg 2 confirmed: %v", err)
	}
	// Leg 1 keeps serving: no blink.
	l.commit(15_000, summary(2, 8_000))

	_ = l.chain.MineEmpty(1)
	f2, err := l.payer.MarkFunded(l.ctx, 2, beef2, l.chain.Tracker())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.payee.Funded(l.ctx, f2, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if l.payee.ActiveLeg() != 1 || l.payer.ActiveLeg() != 1 {
		t.Fatal("leg 2 became active before the freeze")
	}
	best, err := l.payee.Freeze(1)
	if err != nil || best == nil || best.Commitment.Seq != 3 {
		t.Fatalf("freeze: %v %+v", err, best)
	}
	// A leg 1 commitment after the freeze: leg_frozen, not counted.
	late, err := l.payer.Commit(16_000, summary(3, 9_000))
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	if attr, err := l.payee.Accept(late, summary(3, 9_000), func() bool { calls++; return true }); !errors.Is(err, ErrLegFrozen) || attr != AttrNone || calls != 0 {
		t.Fatalf("late leg 1: %v %v %d", err, attr, calls)
	}
	// The funded predicate still reads the best across legs.
	if l.payee.Best().Commitment.CumulativeSat != 15_000 {
		t.Fatal("best lost across the roll")
	}
	settlement, err := Complete(best, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	l.mine(settlement)
	msg := &LegSettled{Leg: 1, Seq: 3, Txid: *settlement.TxID()}
	sbeef, _ := l.chain.AtomicBEEF(*settlement.TxID())
	if err := l.payer.LegSettled(l.ctx, msg, sbeef, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) || !settle.Retryable(err) {
		t.Fatalf("settlement at one confirmation: %v", err)
	}
	_ = l.chain.MineEmpty(1)
	sbeef, _ = l.chain.AtomicBEEF(*settlement.TxID())
	for name, m := range map[string]*LegSettled{
		"wrong seq":  {Leg: 1, Seq: 2, Txid: msg.Txid},
		"wrong txid": {Leg: 1, Seq: 3, Txid: *ftx.TxID()},
	} {
		if err := l.payer.LegSettled(l.ctx, m, sbeef, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A bare "nothing settled" on a leg the payer signed on is taken only
	// provisionally (TestSeqZeroLieResolved covers a payee that lies).
	if err := l.payer.LegSettled(l.ctx, msg, sbeef, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	if l.payer.ActiveLeg() != 2 || l.payee.ActiveLeg() != 2 {
		t.Fatal("leg 2 not active on both sides")
	}
	if b := l.payerLegCopy(2).SettledBase; b != 15_000 {
		t.Fatalf("payer settled base %d", b)
	}
	// The payer re-signs on leg 2: seq continues, output 0 is above the base.
	cm := l.commit(16_000, summary(3, 9_000))
	if cm.Leg != 2 || cm.Seq != 5 {
		t.Fatalf("leg 2 commitment leg %d seq %d", cm.Leg, cm.Seq)
	}
	if b := l.payee.Best(); b.Out0Sat() != 1_000 || b.Commitment.CumulativeSat != 16_000 {
		t.Fatalf("leg 2 best out0 %d", b.Out0Sat())
	}
	// Leg 2's settlement mines too.
	tx2, err := l.payee.CompleteBest()
	if err != nil {
		t.Fatal(err)
	}
	l.mine(tx2)
}

func TestFreezeEmptyLeg(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.open(60)
	best, err := l.payee.Freeze(1)
	if err != nil || best != nil {
		t.Fatalf("freeze empty leg: %v %v", err, best)
	}
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1}, nil, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	cm := l.commit(4_000, emptySummary())
	if cm.Leg != 2 {
		t.Fatalf("leg %d", cm.Leg)
	}
}

func TestClose(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.commit(5_000, emptySummary())
	l.commit(9_000, summary(1, 4_000))
	leg := l.payerLegCopy(1)

	// The close pays the settled floor, not the credit signed before it
	// (R308): below the best is fine, below its summary's floor is refused
	// by both sides.
	if _, err := l.payer.Close(4_999, summary(2, 5_000)); !errors.Is(err, ErrBelowFloor) {
		t.Fatalf("payer close below the floor: %v", err)
	}
	low := l.forge(leg, settle.SeqClose, 4_999, summary(2, 5_000))
	if _, err := l.payee.Accept(low, summary(2, 5_000), nil); !errors.Is(err, ErrBelowFloor) {
		t.Fatalf("payee close below the floor: %v", err)
	}
	if l.payee.Closed() {
		t.Fatal("closed on a refused close")
	}
	final := Summary{Hash: h32("final summary"), UsageRoot: h32("final root"), FloorSat: 5_000}
	// A first close over an older summary, then (refused as not final, say)
	// again over the final one: never lower than the close before it.
	if _, err := l.payer.Close(4_500, summary(1, 4_000)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.payer.Close(4_400, final); !errors.Is(err, ErrCumulative) {
		t.Fatalf("second close below the first: %v", err)
	}
	if _, err := l.payer.Commit(9_500, final); !errors.Is(err, ErrState) {
		t.Fatalf("commitment after a close: %v", err)
	}
	cm, err := l.payer.Close(5_000, final)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.payee.Accept(cm, final, nil); err != nil {
		t.Fatal(err)
	}
	if !l.payee.Closed() {
		t.Fatal("not closed")
	}
	tx, err := l.payee.CompleteBest()
	if err != nil {
		t.Fatal(err)
	}
	closeKey, _ := keys.PayeeCloseKey(l.payeeD, keys.LabKey("payer").PubKey(), l.payee.Terms().Channel)
	tokenKey, pl, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript)
	if err != nil || !tokenKey.IsEqual(closeKey) || tx.Outputs[0].Satoshis != 5_000 {
		t.Fatalf("close does not pay the payee's derived close key: %v", err)
	}
	if pl.Seq != settle.SeqClose {
		t.Fatalf("close payload seq %x", pl.Seq)
	}
	l.mine(tx)
	beef, _ := l.chain.AtomicBEEF(*tx.TxID())
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1, Seq: settle.SeqClose, Txid: *tx.TxID()}, beef, nil, l.chain.Tracker()); err != nil {
		t.Fatal(err)
	}
	// Nothing after close.
	if _, err := l.payer.Commit(10_000, final); !errors.Is(err, ErrState) {
		t.Fatalf("payer after close: %v", err)
	}
	if _, err := l.payee.Accept(l.forge(leg, 3, 10_000, final), final, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("payee after close: %v", err)
	}
	if _, err := l.payer.OpenLeg(l.openParams(50)); !errors.Is(err, ErrState) {
		t.Fatalf("open after close: %v", err)
	}
}

func TestCloseRefusedBroadcastBest(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.commit(5_000, emptySummary())
	l.commit(9_000, summary(1, 4_000))
	low := l.forge(l.payerLegCopy(1), settle.SeqClose, 4_500, summary(2, 5_000))
	if _, err := l.payee.Accept(low, summary(2, 5_000), nil); !errors.Is(err, ErrBelowFloor) {
		t.Fatal(err)
	}
	tx, err := l.payee.CompleteBest()
	if err != nil {
		t.Fatal(err)
	}
	if tx.Outputs[0].Satoshis != 9_000 {
		t.Fatal("not the best")
	}
	l.mine(tx)
}

func TestRefundAfterPayeeVanishes(t *testing.T) {
	l := newLab(t, 1)
	lock := l.chain.Height() + 8
	l.open(8)
	l.commit(5_000, emptySummary())
	// The payee vanishes. The refund is non-final until the block after its
	// lock time, then mines.
	refund, err := l.payer.Refund(1)
	if err != nil {
		t.Fatal(err)
	}
	if refund.LockTime != lock || refund.Inputs[0].SequenceNumber != RefundSequence {
		t.Fatal("refund lock time or sequence")
	}
	for l.chain.Height()+1 <= lock {
		if _, err := l.chain.Submit(refund); !errors.Is(err, labchain.ErrNonFinal) {
			t.Fatalf("refund at next height %d: %v", l.chain.Height()+1, err)
		}
		_ = l.chain.MineEmpty(1)
	}
	l.mine(refund)
	beef, _ := l.chain.AtomicBEEF(*refund.TxID())
	p, err := settle.VerifyAtomicBEEF(l.ctx, beef, refund.TxID(), l.chain.Tracker(), 1)
	if err != nil {
		t.Fatal(err)
	}
	refundKey := l.payerLegCopy(1).Keys.PayerRefund
	want, _ := settle.P2PKH(refundKey)
	if !bytes.Equal(*p.Tx.Outputs[0].LockingScript, *want) || p.Tx.Outputs[0].Satoshis != exDeposit-exRefundFee {
		t.Fatal("refund does not return the deposit to the payer's refund key")
	}
	// The payee's best commitment is now a double spend.
	tx, _ := l.payee.CompleteBest()
	if _, err := l.chain.Submit(tx); !errors.Is(err, labchain.ErrDoubleSpend) {
		t.Fatalf("commitment after refund: %v", err)
	}
}

// windowKeys is a verify-only agent's key window: public keys pushed by the
// key holder (signed descriptors are internal/lane's business). The close
// key, which every pushed window carries, is held at settle.SeqClose.
type windowKeys map[uint32]*ec.PublicKey

func (w windowKeys) SettlementKey(seq uint32) (*ec.PublicKey, error) {
	if k, ok := w[seq]; ok && seq != settle.SeqClose {
		return k, nil
	}
	return nil, fmt.Errorf("seq %d outside the key window", seq)
}

func (w windowKeys) CloseKey() (*ec.PublicKey, error) {
	if k, ok := w[settle.SeqClose]; ok {
		return k, nil
	}
	return nil, fmt.Errorf("no close key pushed")
}

// TestCloseKey (design decision F9): the close pays the payee's freshly derived
// "<channel_id> close" key, which differs from every settlement key; the key
// holder and a verify-only payee holding only the pushed keys both accept
// it; a close paying any other key or script (the contract's fixed
// output DESIGN had, a settlement key, another channel's close key) is refused
// by the verifier, and a mined close paying another key is refused by the
// payer's settlement check.
func TestCloseKey(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.commit(5_000, emptySummary())
	l.commit(9_000, summary(1, 4_000))
	terms := l.payee.Terms()
	payerID := keys.LabKey("payer").PubKey()
	closeKey, err := keys.PayeeCloseKey(l.payeeD, payerID, terms.Channel)
	if err != nil {
		t.Fatal(err)
	}
	byPayer, _ := keys.PayeeCloseKeyByPayer(l.payerD, terms.Payee, terms.Channel)
	if !byPayer.IsEqual(closeKey) {
		t.Fatal("payer and payee derive different close keys")
	}
	window := windowKeys{settle.SeqClose: closeKey}
	for seq := uint32(1); seq <= 1024; seq++ {
		k, _ := keys.PayeeSettlementKey(l.payeeD, payerID, terms.Channel, seq)
		if k.IsEqual(closeKey) {
			t.Fatalf("the close key is settlement key %d", seq)
		}
		window[seq] = k
	}
	lk, _ := keys.PayeeLegKeys(l.payeeD, payerID, terms.Channel, 1)
	pl := l.payerLegCopy(1)
	agent, err := NewPayee(l.c, window, nil, PayeePolicy{Now: l.now, Height: l.chain.Height})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.InstallLeg(Leg{Index: 1, Keys: lk, Outpoint: pl.Outpoint, DepositSat: exDeposit, SettleFeeSat: exSettleFee, RefundLockTime: pl.RefundLockTime}); err != nil {
		t.Fatal(err)
	}
	final := Summary{Hash: h32("final summary"), UsageRoot: h32("final root"), FloorSat: 5_000}

	// A close paying anything but the derived close key is refused by both
	// verifiers, on the signature (the payee rebuilds the transaction with
	// the close key), and closes nothing.
	// A fixed output, as DESIGN's operator_output was (contract v3 carries
	// none since design decision F9).
	op, _ := hex.DecodeString("76a914000000000000000000000000000000000000000088ac")
	next, _ := keys.PayeeSettlementKey(l.payeeD, payerID, terms.Channel, 3)
	oldForm, _ := keys.PayeeSettlementKey(l.payeeD, payerID, terms.Channel, settle.SeqClose)
	otherCh, _ := keys.PayeeCloseKey(l.payeeD, payerID, keys.ChannelID(h32("another channel")))
	opLock := script.NewFromBytes(op)
	var forgedCm *Commitment
	var forgedTx *transaction.Transaction
	for name, f := range map[string]struct {
		key  *ec.PublicKey
		lock *script.Script
	}{
		"a fixed output":              {lock: opLock},
		"settlement key 3":            {key: next},
		"key id <channel> 4294967295": {key: oldForm},
		"another channel's close":     {key: otherCh},
	} {
		cm, tx := l.forgeTo(pl, settle.SeqClose, 9_500, final, f.key, f.lock)
		if name == "a fixed output" {
			forgedCm, forgedTx = cm, tx
		}
		for who, p := range map[string]*Payee{"key holder": l.payee, "verify-only": agent} {
			if _, err := p.Accept(cm, final, nil); !errors.Is(err, ErrSignature) {
				t.Errorf("%s accepted a close paying %s: %v", who, name, err)
			}
			if p.Closed() {
				t.Fatalf("%s closed on a close paying %s", who, name)
			}
		}
	}

	// The honest close: accepted by both, completed, paying the close key.
	cm, err := l.payer.Close(9_500, final)
	if err != nil {
		t.Fatal(err)
	}
	for who, p := range map[string]*Payee{"key holder": l.payee, "verify-only": agent} {
		if _, err := p.Accept(cm, final, nil); err != nil {
			t.Fatalf("%s refused the honest close: %v", who, err)
		}
		if !p.Closed() {
			t.Fatalf("%s not closed", who)
		}
	}
	tx, err := l.payee.CompleteBest()
	if err != nil {
		t.Fatal(err)
	}
	if tokenKey, _, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript); err != nil || !tokenKey.IsEqual(closeKey) {
		t.Fatalf("the completed close does not pay the close key: %v", err)
	}
	// The payer refuses a mined close that pays the fixed output instead
	// (the forged transaction it was made to sign, completed with the
	// payee's real signature and mined).
	payeeSig, err := signFund(l.payeeD, terms.Payer, terms.Channel, 1, forgedTx)
	if err != nil {
		t.Fatal(err)
	}
	if forgedTx.Inputs[0].UnlockingScript, err = multisigUnlock(forgedCm.PayerSig, payeeSig); err != nil {
		t.Fatal(err)
	}
	l.mine(forgedTx)
	beef, _ := l.chain.AtomicBEEF(*forgedTx.TxID())
	if err := l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1, Seq: settle.SeqClose, Txid: *forgedTx.TxID()}, beef, nil, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("payer took a close paying a fixed output: %v", err)
	}
}

func TestVerifyOnlyPayee(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	terms := l.payee.Terms()
	// The key holder hands the agent public keys only.
	window := windowKeys{}
	for seq := uint32(1); seq <= 2; seq++ {
		window[seq], _ = keys.PayeeSettlementKey(l.payeeD, terms.Payer, terms.Channel, seq)
	}
	lk, _ := keys.PayeeLegKeys(l.payeeD, terms.Payer, terms.Channel, 1)
	pl := l.payerLegCopy(1)
	agent, err := NewPayee(l.c, window, nil, PayeePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.InstallLeg(Leg{Index: 2, Keys: lk, Outpoint: pl.Outpoint, DepositSat: exDeposit, SettleFeeSat: exSettleFee, RefundLockTime: pl.RefundLockTime}); !errors.Is(err, ErrOpen) {
		t.Fatalf("out-of-order leg: %v", err)
	}
	if err := agent.InstallLeg(Leg{Index: 1, Outpoint: pl.Outpoint, DepositSat: exDeposit}); !errors.Is(err, ErrOpen) {
		t.Fatalf("leg without keys: %v", err)
	}
	if err := agent.InstallLeg(Leg{Index: 1, Keys: lk, Outpoint: pl.Outpoint, DepositSat: exDeposit, SettleFeeSat: exSettleFee, RefundLockTime: pl.RefundLockTime}); err != nil {
		t.Fatal(err)
	}
	for i, s := range []Summary{emptySummary(), summary(1, 3_000), summary(2, 5_000)} {
		cm, err := l.payer.Commit(uint64(5_000+3_000*i), s)
		if err != nil {
			t.Fatal(err)
		}
		_, errClaim := l.payee.Accept(cm, s, nil)
		before := agent.ECDSAVerifies()
		attr, errAgent := agent.Accept(cm, s, func() bool { return true })
		if i < 2 {
			if errClaim != nil || errAgent != nil {
				t.Fatalf("seq %d: claim %v agent %v", cm.Seq, errClaim, errAgent)
			}
			continue
		}
		// Past the key window: refused without ECDSA and never counted
		// (design 3.12 R11 bounds this condition elsewhere).
		if !errors.Is(errAgent, ErrKeyUnknown) || attr != AttrNone || agent.ECDSAVerifies() != before {
			t.Fatalf("outside the window: %v %v", errAgent, attr)
		}
	}
	if agent.Best().Commitment.Seq != 2 {
		t.Fatal("agent best")
	}
	if _, err := agent.CompleteBest(); !errors.Is(err, ErrState) {
		t.Fatalf("verify-only completed: %v", err)
	}
	// Construction refusals.
	if _, err := NewPayee(l.c, nil, nil, PayeePolicy{}); !errors.Is(err, ErrState) {
		t.Fatalf("no key source: %v", err)
	}
	if _, err := NewPayee(l.c, nil, l.payerD, PayeePolicy{}); !errors.Is(err, ErrState) {
		t.Fatalf("payer as payee signer: %v", err)
	}
	if _, err := NewPayer(l.c, l.payeeD); !errors.Is(err, ErrState) {
		t.Fatalf("payee as payer: %v", err)
	}
}

func TestSeqExhaustion(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	l.commit(5_000, emptySummary())
	l.payer.mu.Lock()
	l.payer.bestSeq = settle.MaxSeq
	l.payer.mu.Unlock()
	if _, err := l.payer.Commit(6_000, emptySummary()); !errors.Is(err, ErrState) {
		t.Fatalf("seq past 0xFFFFFFFE: %v", err)
	}
	if _, err := l.payer.Close(6_000, emptySummary()); err != nil {
		t.Fatalf("close after exhaustion: %v", err)
	}
}

// TestPayerSettlementChecks: the payer's check of a mined settlement of its
// leg (checkSettlement). Each transaction here carries both signatures of
// the leg's 2-of-2 and is mined, so only the check named refuses it: a
// well-formed token to another of the payee's keys, a token whose payload
// names another contract or another seq, a third output, and an output 0
// outside the leg's bound.
func TestPayerSettlementChecks(t *testing.T) {
	type forgery struct {
		seq  uint32 // the seq LEG_SETTLED names
		make func(l *lab, leg Leg, terms Terms) *transaction.Transaction
		want string
	}
	build := func(l *lab, terms Terms, leg Leg, seq uint32, cum uint64, key *ec.PublicKey) *transaction.Transaction {
		tx, err := BuildCommitmentTx(&terms, &leg, seq, cum, emptySummary(), key)
		if err != nil {
			l.t.Fatal(err)
		}
		return tx
	}
	seqKey := func(l *lab, terms Terms, seq uint32) *ec.PublicKey {
		k, err := keys.PayeeSettlementKey(l.payeeD, terms.Payer, terms.Channel, seq)
		if err != nil {
			l.t.Fatal(err)
		}
		return k
	}
	for name, f := range map[string]forgery{
		"the honest settlement": {seq: 3, make: func(l *lab, leg Leg, terms Terms) *transaction.Transaction {
			return build(l, terms, leg, 3, 9_000, seqKey(l, terms, 3))
		}},
		"a token to settlement key 4": {seq: 3, want: "does not pay seq 3's key", make: func(l *lab, leg Leg, terms Terms) *transaction.Transaction {
			return build(l, terms, leg, 3, 9_000, seqKey(l, terms, 4))
		}},
		"a payload of another contract": {seq: 3, want: "another contract or seq", make: func(l *lab, leg Leg, terms Terms) *transaction.Transaction {
			terms.ContractHash = h32("another contract")
			return build(l, terms, leg, 3, 9_000, seqKey(l, terms, 3))
		}},
		"a payload of another seq": {seq: 3, want: "another contract or seq", make: func(l *lab, leg Leg, terms Terms) *transaction.Transaction {
			return build(l, terms, leg, 4, 9_000, seqKey(l, terms, 3))
		}},
		"three outputs": {seq: 3, want: "output shape", make: func(l *lab, leg Leg, terms Terms) *transaction.Transaction {
			tx := build(l, terms, leg, 3, 9_000, seqKey(l, terms, 3))
			tx.Outputs[1].Satoshis -= 1_000
			lock, _ := settle.P2PKH(keys.LabKey("third output").PubKey())
			tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1_000, LockingScript: lock})
			return tx
		}},
		"output 0 above the deposit less the fee": {seq: 3, want: "outside the leg", make: func(l *lab, leg Leg, terms Terms) *transaction.Transaction {
			tx := build(l, terms, leg, 3, 9_000, seqKey(l, terms, 3))
			tx.Outputs[0].Satoshis = leg.DepositSat - leg.SettleFeeSat + 1
			tx.Outputs = tx.Outputs[:1]
			return tx
		}},
		"output 0 of nothing": {seq: 3, want: "outside the leg", make: func(l *lab, leg Leg, terms Terms) *transaction.Transaction {
			tx := build(l, terms, leg, 3, 9_000, seqKey(l, terms, 3))
			tx.Outputs[1].Satoshis += tx.Outputs[0].Satoshis
			tx.Outputs[0].Satoshis = 0
			return tx
		}},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLab(t, 1)
			l.open(50)
			l.commit(5_000, emptySummary())
			l.commit(8_000, emptySummary())
			terms := l.payee.Terms()
			leg := l.payerLegCopy(1)
			tx := f.make(l, leg, terms)
			payerSig, err := signFund(l.payerD, terms.Payee, terms.Channel, 1, tx)
			if err != nil {
				t.Fatal(err)
			}
			payeeSig, err := signFund(l.payeeD, terms.Payer, terms.Channel, 1, tx)
			if err != nil {
				t.Fatal(err)
			}
			if tx.Inputs[0].UnlockingScript, err = multisigUnlock(payerSig, payeeSig); err != nil {
				t.Fatal(err)
			}
			l.mine(tx)
			beef, _ := l.chain.AtomicBEEF(*tx.TxID())
			err = l.payer.LegSettled(l.ctx, &LegSettled{Leg: 1, Seq: f.seq, Txid: *tx.TxID()}, beef, nil, l.chain.Tracker())
			switch {
			case f.want == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case f.want != "" && (!errors.Is(err, ErrSettlement) || !strings.Contains(err.Error(), f.want)):
				t.Fatalf("want ErrSettlement %q, got %v", f.want, err)
			}
		})
	}
}
