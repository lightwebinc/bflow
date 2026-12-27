package channel

import (
	"errors"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
)

func TestCreditSplit(t *testing.T) {
	const kb = 100
	f1, f2 := CreditFee(1, 1, kb), CreditFee(1, 2, kb)
	for name, c := range map[string]struct {
		in, due        uint64
		refund, change uint64
		ok             bool
	}{
		"change kept":           {in: 10_000, due: 4_000, refund: 4_000, change: 10_000 - 4_000 - f2, ok: true},
		"own covers the fee":    {in: 4_000 + f1, due: 4_000, refund: 4_000, ok: true},
		"payer carries the fee": {in: 4_000, due: 4_000, refund: 4_000 - f1, ok: true},
		"due above what is in":  {in: 3_000, due: 4_000, refund: 3_000 - f1, ok: true},
		"below dust":            {in: f1 + DustSat - 1, due: f1 + DustSat - 1, refund: DustSat - 1, ok: false},
		"nothing in":            {in: 0, due: 4_000},
	} {
		r, ch, ok := CreditSplit(c.in, c.due, 1, kb)
		if r != c.refund || ch != c.change || ok != c.ok {
			t.Errorf("%s: refund %d change %d ok %v, want %d %d %v", name, r, ch, ok, c.refund, c.change, c.ok)
		}
		if r+ch > c.in {
			t.Errorf("%s: pays out %d of %d", name, r+ch, c.in)
		}
	}
	if CreditFee(1, 1, ^uint64(0)) != ^uint64(0) {
		t.Error("fee overflow not saturated")
	}
	if MaxCreditFeePerKB != 1000 {
		t.Errorf("MaxCreditFeePerKB %d", MaxCreditFeePerKB)
	}
}

func TestLegSettledRefundWire(t *testing.T) {
	tx, ref := chainhash.Hash{1}.String(), chainhash.Hash{2}.String()
	zero := chainhash.Hash{}.String()
	for name, c := range map[string]struct {
		w  legSettledWire
		ok bool
	}{
		"settlement with refund": {legSettledWire{Leg: 1, Seq: 3, Txid: tx, RefundTxid: ref, RefundSat: 500}, true},
		"seq 0 with refund":      {legSettledWire{Leg: 2, Txid: zero, RefundTxid: ref, RefundSat: 500}, true},
		"refund without amount":  {legSettledWire{Leg: 1, Seq: 3, Txid: tx, RefundTxid: ref}, false},
		"amount without txid":    {legSettledWire{Leg: 1, Seq: 3, Txid: tx, RefundSat: 500}, false},
		"zero refund txid":       {legSettledWire{Leg: 1, Seq: 3, Txid: tx, RefundTxid: zero, RefundSat: 500}, false},
		"amount above money":     {legSettledWire{Leg: 1, Seq: 3, Txid: tx, RefundTxid: ref, RefundSat: 21_000_000*100_000_000 + 1}, false},
		"malformed refund txid":  {legSettledWire{Leg: 1, Seq: 3, Txid: tx, RefundTxid: "zz", RefundSat: 500}, false},
		"late returns taken off": {legSettledWire{Leg: 1, Seq: 3, Txid: tx, RefundTxid: ref, RefundSat: 500, LateSat: 700}, true},
		"late above money":       {legSettledWire{Leg: 1, Seq: 3, Txid: tx, LateSat: 21_000_000*100_000_000 + 1}, false},
	} {
		b, err := canon.Marshal(c.w)
		if err != nil {
			t.Fatal(err)
		}
		m, err := DecodeLegSettled(b)
		if c.ok {
			if err != nil || m.RefundSat != c.w.RefundSat || m.RefundTxid.String() != c.w.RefundTxid || m.LateSat != c.w.LateSat {
				t.Errorf("%s: %+v %v", name, m, err)
			}
			if again, _ := m.Encode(); string(again) != string(b) {
				t.Errorf("%s: re-encodes as %s", name, again)
			}
		} else if !errors.Is(err, ErrWire) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestSettleLegBounds(t *testing.T) {
	l := newLab(t, 1)
	l.open(50)
	cm := l.commit(10_000, summary(1, 4_000))
	for name, c := range map[string]struct {
		seq    uint32
		refund uint64
	}{
		"no such seq":          {seq: cm.Seq + 1},
		"refund above the cum": {seq: cm.Seq, refund: 10_001},
		"seq 0 above the base": {seq: 0, refund: 1},
	} {
		if _, err := l.payee.SettleLeg(1, c.seq, c.refund); !errors.Is(err, ErrState) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if l.payee.ActiveLeg() != 1 {
		t.Fatal("a refused SettleLeg moved the leg")
	}
	if err := l.payee.Rebase(1, 4_000); !errors.Is(err, ErrState) {
		t.Fatalf("rebase of an open leg: %v", err)
	}
	a, err := l.payee.SettleLeg(1, cm.Seq, 6_000)
	if err != nil || a == nil || a.Commitment.Seq != cm.Seq {
		t.Fatalf("settle: %v %v", a, err)
	}
	if got := l.payee.legs[1].baseAfter; got != 4_000 {
		t.Fatalf("net %d, want 4000", got)
	}
	if _, err := l.payee.SettleLeg(1, cm.Seq, 0); !errors.Is(err, ErrState) {
		t.Fatalf("settled twice: %v", err)
	}
	// Rebase: the net may fall below the base (credit an earlier roll
	// carried, returned) but never above what the leg holds.
	if err := l.payee.Rebase(1, 10_001); !errors.Is(err, ErrState) {
		t.Fatalf("rebase above the best: %v", err)
	}
	for _, net := range []uint64{10_000, 0, 4_500} {
		if err := l.payee.Rebase(1, net); err != nil || l.payee.legs[1].baseAfter != net {
			t.Fatalf("rebase to %d: %v (net %d)", net, err, l.payee.legs[1].baseAfter)
		}
	}
}

// creditLab is a leg settled by the payee at cm, with its settlement mined
// to depth and verified by the payer through a LEG_SETTLED without refund
// fields, ready for refund checks.
type creditLab struct {
	*lab
	t      Terms
	seq    uint32
	stx    *transaction.Transaction
	keys   keys.LegKeys
	token  settle.WalletInput
	payerL *payerLeg
}

func newCreditLab(t *testing.T) *creditLab {
	t.Helper()
	l := newLab(t, 1)
	l.open(50)
	cm := l.commit(10_000, summary(1, 4_000))
	a, err := l.payee.SettleLeg(1, cm.Seq, 6_000)
	if err != nil {
		t.Fatal(err)
	}
	stx, err := Complete(a, l.payeeD)
	if err != nil {
		t.Fatal(err)
	}
	l.mine(stx)
	terms, _ := TermsOf(l.c)
	lk, err := keys.PayeeLegKeys(l.payeeD, terms.Payer, terms.Channel, 1)
	if err != nil {
		t.Fatal(err)
	}
	return &creditLab{
		lab: l, t: terms, seq: cm.Seq, stx: stx, keys: lk,
		token:  settle.WalletInput{Tx: stx, Vout: 0, KeyID: keys.SettlementKeyID(terms.Channel, cm.Seq), Counterparty: keys.Other(terms.Payer)},
		payerL: l.payer.legs[1],
	}
}

// mined mines tx and returns its Atomic BEEF.
func (c *creditLab) mined(tx *transaction.Transaction) []byte {
	c.lab.t.Helper()
	c.mine(tx)
	b, err := c.chain.AtomicBEEF(*tx.TxID())
	if err != nil {
		c.lab.t.Fatal(err)
	}
	return b
}

func (c *creditLab) build(r CreditRefund) *transaction.Transaction {
	c.lab.t.Helper()
	tx, err := BuildCreditRefund(c.payeeD, r)
	if err != nil {
		c.lab.t.Fatal(err)
	}
	return tx
}

func (c *creditLab) settled(refund *transaction.Transaction, sat uint64, beef []byte) error {
	sbeef, err := c.chain.AtomicBEEF(*c.stx.TxID())
	if err != nil {
		c.lab.t.Fatal(err)
	}
	m := &LegSettled{Leg: 1, Seq: c.seq, Txid: *c.stx.TxID(), RefundSat: sat}
	if refund != nil {
		m.RefundTxid = *refund.TxID()
	}
	return c.payer.LegSettled(c.ctx, m, sbeef, beef, c.chain.Tracker())
}

// A credit refund is taken only when it is proven on chain, spends only
// settlement tokens of the channel and pays exactly what LEG_SETTLED says
// to the payer's credit refund key (a key no other transaction pays).
func TestCreditRefundChecks(t *testing.T) {
	c := newCreditLab(t)
	good := c.build(CreditRefund{Tokens: []settle.WalletInput{c.token}, PayerKey: c.keys.PayerCredit, RefundSat: 6_000})

	// Not proven: no BEEF, and the transaction is not on chain.
	if err := c.settled(good, 6_000, nil); !errors.Is(err, ErrSettlement) {
		t.Fatalf("unproven: %v", err)
	}

	// The deposit refund key, not the credit refund key.
	c3 := newCreditLab(t)
	wrongKey := c3.build(CreditRefund{Tokens: []settle.WalletInput{c3.token}, PayerKey: c3.keys.PayerRefund, RefundSat: 6_000})
	if err := c3.settled(wrongKey, 6_000, c3.mined(wrongKey)); !errors.Is(err, ErrSettlement) {
		t.Fatalf("wrong key: %v", err)
	}
	if c3.payerL.settled {
		t.Fatal("leg settled on a refused refund")
	}

	// A foreign input besides the token: a payee wallet coin.
	c2 := newCreditLab(t)
	coin := c2.payeeCoin(t, 5_000)
	foreign := transaction.NewTransaction()
	_, pubs, err := settle.AddWalletInputs(foreign, c2.payeeD, []settle.WalletInput{coin})
	if err != nil {
		t.Fatal(err)
	}
	_, idx, err := settle.AddTokenInput(foreign, c2.payeeD, c2.token)
	if err != nil {
		t.Fatal(err)
	}
	lock, _ := settle.P2PKH(c2.keys.PayerCredit)
	foreign.AddOutput(&transaction.TransactionOutput{Satoshis: 6_000, LockingScript: lock})
	if err := settle.SignWalletInputs(foreign, c2.payeeD, []settle.WalletInput{coin}, pubs); err != nil {
		t.Fatal(err)
	}
	if err := settle.SignTokenInput(foreign, c2.payeeD, idx, c2.token); err != nil {
		t.Fatal(err)
	}
	if err := c2.settled(foreign, 6_000, c2.mined(foreign)); !errors.Is(err, ErrSettlement) {
		t.Fatalf("foreign input: %v", err)
	}

	// The right transaction with the wrong amount named.
	beef := c.mined(good)
	for _, sat := range []uint64{5_999, 6_001} {
		if err := c.settled(good, sat, beef); !errors.Is(err, ErrSettlement) {
			t.Fatalf("named %d: %v", sat, err)
		}
	}
	if err := c.settled(good, 6_000, beef); err != nil {
		t.Fatalf("good refund: %v", err)
	}
	if !c.payerL.settled || c.payerL.baseAfter != 4_000 {
		t.Fatalf("leg 1 settled %v at %d, want 4000", c.payerL.settled, c.payerL.baseAfter)
	}
}

// The payer's own deposit refund, named as the credit refund of a leg
// settled with nothing on it, is refused: it spends the funding output, not
// a settlement token, and pays the deposit refund key.
func TestCreditRefundNotTheDepositRefund(t *testing.T) {
	l := newLab(t, 1)
	l.open(10)
	pl := l.payer.legs[1]
	pl.SettledBase = 200_000 // as if a roll had carried credit into the leg
	_ = l.chain.MineEmpty(11)
	dep, err := l.payer.Refund(1)
	if err != nil {
		t.Fatal(err)
	}
	l.mine(dep)
	beef, err := l.chain.AtomicBEEF(*dep.TxID())
	if err != nil {
		t.Fatal(err)
	}
	m := &LegSettled{Leg: 1, RefundTxid: *dep.TxID(), RefundSat: dep.Outputs[0].Satoshis}
	if err := l.payer.LegSettled(l.ctx, m, nil, beef, l.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("deposit refund taken as credit: %v", err)
	}
	if pl.settled {
		t.Fatal("leg settled")
	}
}

// payeeCoin mints a lab UTXO to a payee wallet key.
func (c *creditLab) payeeCoin(t *testing.T, sats uint64) settle.WalletInput {
	t.Helper()
	pub, err := c.payeeD.DerivePublicKey("payee coin", keys.Anyone(), true)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := c.chain.FundKey(pub, sats)
	if err != nil {
		t.Fatal(err)
	}
	return settle.WalletInput{Tx: tx, Vout: 0, KeyID: "payee coin", Counterparty: keys.Anyone()}
}

// While a re-anchor is signed the best commitment still counts, its prepaid
// credit included: the payee can settle with it until the re-anchor (which
// pays the settled floor) is mined.
func TestEnforceableDuringReanchorCountsCredit(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(10_000, summary(1, 4_000))
	if got := l.payee.Enforceable(); got != 10_000 {
		t.Fatalf("before the re-anchor: %d", got)
	}
	l.reanchorTo(40)
	if got := l.payee.Enforceable(); got != 10_000 {
		t.Fatalf("during the re-anchor: %d, want the best 10000 (credit included)", got)
	}
}

// A completed re-anchor's settlement is a commitment token of the channel:
// credit a roll carried may come back from it, so the payer takes a credit
// refund that spends it.
func TestReanchorSettlementIsAToken(t *testing.T) {
	l := newLab(t, 1)
	l.open(40)
	l.commit(2_000, emptySummary())
	cm2 := l.commit(5_000, summary(1, 3_000))
	re := l.reanchor(40)
	l.mine(re)
	if err := l.settled(1, cm2.Seq, *re.TxID()); err != nil {
		t.Fatal(err)
	}
	if !l.payer.tokens[*re.TxID()] {
		t.Fatalf("re-anchor settlement %s is not a token the payer knows", re.TxID())
	}
}

// owedKey is the payer's key for the n-th owed return of leg 1, as the
// payee derives it.
func (c *creditLab) owedKey(n uint32) *ec.PublicKey {
	c.lab.t.Helper()
	k, err := keys.PayerOwedKeyByPayee(c.payeeD, c.t.Payer, c.t.Channel, 1, n)
	if err != nil {
		c.lab.t.Fatal(err)
	}
	return k
}

// CREDIT_RETURNED is taken only for a settled leg, proven on chain, paying
// exactly what it names to the key of its leg and return number, and no
// more than the leg ends at; its inputs may be any coin (a payee coin
// funds a shortfall). The leg then ends that much lower, and a second
// return on the same leg (its own key) lowers it again. An amount above
// what the payer recorded as short is not refused: the station keeps that
// as evidence.
func TestCreditReturnedChecks(t *testing.T) {
	owed := func(c *creditLab, key *ec.PublicKey, sat uint64, coin bool) *transaction.Transaction {
		r := CreditRefund{Tokens: []settle.WalletInput{c.token}, PayerKey: key, RefundSat: sat}
		if coin {
			r = CreditRefund{Coins: []settle.WalletInput{c.payeeCoin(t, sat+500)}, PayerKey: key, RefundSat: sat}
		}
		return c.build(r)
	}
	ret := func(c *creditLab, tx *transaction.Transaction, n uint32, sat uint64, beef []byte) error {
		return c.payer.CreditReturned(c.ctx, &CreditReturned{Leg: 1, N: n, RefundTxid: *tx.TxID(), RefundSat: sat}, beef, c.chain.Tracker())
	}
	c := newCreditLab(t)
	good := owed(c, c.owedKey(1), 4_000, false)
	if err := ret(c, good, 1, 4_000, nil); !errors.Is(err, ErrState) {
		t.Fatalf("leg not settled: %v", err)
	}
	if err := c.settled(nil, 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := ret(c, good, 1, 4_000, nil); !errors.Is(err, ErrSettlement) {
		t.Fatalf("unproven: %v", err)
	}
	beef := c.mined(good)
	for name, e := range map[string]struct {
		n   uint32
		sat uint64
	}{
		"amount named short":   {1, 3_999},
		"amount named long":    {1, 4_001},
		"another return's key": {2, 4_000},
		"no return number":     {0, 4_000},
	} {
		if err := ret(c, good, e.n, e.sat, beef); err == nil {
			t.Errorf("%s: taken", name)
		}
	}
	if c.payerL.baseAfter != 10_000 {
		t.Fatal("a refused return moved the leg")
	}
	if err := ret(c, good, 1, 4_000, beef); err != nil {
		t.Fatalf("good: %v", err)
	}
	if got := c.payerL.baseAfter; got != 10_000-4_000 {
		t.Fatalf("leg 1 ends at %d, want 6000", got)
	}
	// A second return, from a payee coin only (no token), to key 2.
	second := owed(c, c.owedKey(2), 1_500, true)
	if err := ret(c, second, 2, 1_500, c.mined(second)); err != nil {
		t.Fatalf("second return from a coin: %v", err)
	}
	if got := c.payerL.baseAfter; got != 6_000-1_500 {
		t.Fatalf("leg 1 ends at %d, want 4500", got)
	}
	// More than the leg ends at.
	big := owed(c, c.owedKey(3), 4_501, true)
	if err := ret(c, big, 3, 4_501, c.mined(big)); !errors.Is(err, ErrSettlement) {
		t.Fatalf("above the leg's end: %v", err)
	}
	// A late return (mined after the next leg opened on the old base) is
	// verified the same way and moves nothing.
	late := owed(c, c.owedKey(3), 500, true)
	lb := c.mined(late)
	if err := c.payer.CreditReturned(c.ctx, &CreditReturned{Leg: 1, N: 3, RefundTxid: *late.TxID(), RefundSat: 501, Late: true}, lb, c.chain.Tracker()); !errors.Is(err, ErrSettlement) {
		t.Fatalf("late, amount named long: %v", err)
	}
	if err := c.payer.CreditReturned(c.ctx, &CreditReturned{Leg: 1, N: 3, RefundTxid: *late.TxID(), RefundSat: 500, Late: true}, lb, c.chain.Tracker()); err != nil {
		t.Fatalf("late: %v", err)
	}
	if got := c.payerL.baseAfter; got != 4_500 {
		t.Fatalf("a late return moved leg 1 to %d", got)
	}

	// The credit refund key, not the credit-owed key.
	c2 := newCreditLab(t)
	if err := c2.settled(nil, 0, nil); err != nil {
		t.Fatal(err)
	}
	wrong := owed(c2, c2.keys.PayerCredit, 4_000, false)
	if err := ret(c2, wrong, 1, 4_000, c2.mined(wrong)); !errors.Is(err, ErrSettlement) {
		t.Fatalf("wrong key: %v", err)
	}
	if c2.payerL.baseAfter != 10_000 {
		t.Fatal("a refused return moved the leg")
	}
}

func TestCreditReturnedWire(t *testing.T) {
	m := &CreditReturned{Leg: 2, N: 1, RefundTxid: chainhash.Hash{3}, RefundSat: 700}
	b, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeCreditReturned(b)
	if err != nil || *got != *m || strings.Contains(string(b), "late") {
		t.Fatalf("round trip: %+v %v (%s)", got, err, b)
	}
	m.Late = true
	if b, err = m.Encode(); err != nil {
		t.Fatal(err)
	}
	if got, err = DecodeCreditReturned(b); err != nil || *got != *m {
		t.Fatalf("late round trip: %+v %v", got, err)
	}
	for name, w := range map[string]creditReturnedWire{
		"leg 0":      {Leg: 0, N: 1, RefundTxid: chainhash.Hash{3}.String(), RefundSat: 700},
		"n 0":        {Leg: 2, RefundTxid: chainhash.Hash{3}.String(), RefundSat: 700},
		"zero txid":  {Leg: 2, N: 1, RefundTxid: chainhash.Hash{}.String(), RefundSat: 700},
		"no amount":  {Leg: 2, N: 1, RefundTxid: chainhash.Hash{3}.String()},
		"bad txid":   {Leg: 2, N: 1, RefundTxid: "zz", RefundSat: 700},
		"over money": {Leg: 2, N: 1, RefundTxid: chainhash.Hash{3}.String(), RefundSat: 21_000_000*100_000_000 + 1},
	} {
		b, _ := canon.Marshal(w)
		if _, err := DecodeCreditReturned(b); !errors.Is(err, ErrWire) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
