package station

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// flakyTip is a chain whose header source fails while fail is set.
type flakyTip struct {
	Chain
	fail *atomic.Bool
}

func (f flakyTip) CurrentHeight(ctx context.Context) (uint32, error) {
	if f.fail.Load() {
		return 0, errors.New("header source: connection reset")
	}
	return f.Chain.CurrentHeight(ctx)
}

// flakySubmit is a chain whose broadcaster cannot be reached while fail is
// set (no verdict on any transaction).
type flakySubmit struct {
	Chain
	fail *atomic.Bool
}

func (f flakySubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if f.fail.Load() {
		return chainhash.Hash{}, errors.New("broadcaster: connection reset")
	}
	return f.Chain.Submit(ctx, raw)
}

// refuseChain is a chain that refuses one transaction (or every one, when
// txid is empty) as a double spend while on is set, and serves no
// evidence for it.
type refuseChain struct {
	Chain
	txid string
	on   *atomic.Bool
}

func (c refuseChain) refused(id string) bool { return c.on.Load() && (c.txid == "" || c.txid == id) }

func (c refuseChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if tx, err := transaction.NewTransactionFromBytes(raw); err == nil && c.refused(tx.TxID().String()) {
		return *tx.TxID(), fmt.Errorf("lab chain: %w", labchain.ErrDoubleSpend)
	}
	return c.Chain.Submit(ctx, raw)
}

func (c refuseChain) AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	if c.refused(txid.String()) {
		return nil, labchain.ErrNotFound
	}
	return c.Chain.AtomicBEEF(ctx, txid)
}

// refuseSubmit is a chain whose broadcaster refuses every transaction as a
// double spend while on is set; it serves everything else.
type refuseSubmit struct {
	Chain
	on *atomic.Bool
}

func (c refuseSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if c.on.Load() {
		return chainhash.Hash{}, fmt.Errorf("lab chain: %w", labchain.ErrDoubleSpend)
	}
	return c.Chain.Submit(ctx, raw)
}

// setChain swaps a station's chain and returns the one it had.
func setChain(st *Station, wrap func(Chain) Chain) Chain {
	st.mu.Lock()
	defer st.mu.Unlock()
	old := st.cfg.Chain
	st.cfg.Chain = wrap(old)
	return old
}

func noMining(sts ...*Station) {
	for _, st := range sts {
		st.mu.Lock()
		st.cfg.Policy.MineOnBroadcast = false
		st.mu.Unlock()
	}
}

// TestNetTransientHeaderKeepsPaid: one transient header source failure on
// the payee while it verifies an honest net transaction is no verdict on
// the transaction: the period stays seen with its transaction, is verified
// again at the next step and settles, and the gate stays funded.
func TestNetTransientHeaderKeepsPaid(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Paid)
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if vb.State != netSeen || !va.Acked {
		t.Fatalf("setup A %+v B %+v", va, vb)
	}
	var fail atomic.Bool
	setChain(l.stB.Pays, func(c Chain) Chain { return flakyTip{c, &fail} })
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	fail.Store(true)
	if err := l.stB.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	fail.Store(false)
	if v := l.view(l.stB, 1); v.State != netSeen || v.Txid != vb.Txid || !bytes.Equal(v.Raw, vb.Raw) {
		t.Fatalf("after one header source failure: %+v", v)
	}
	gate := l.stB.Paid.Gate()
	window := enforce.TermsOf(l.ab.c).CreditWindow()
	start := l.clock.Now()
	for i := 0; i < 6; i++ {
		l.clock.Set(start.Add(time.Duration(i+1) * window))
		l.step()
	}
	if v := l.view(l.stB, 1); v.State != netSettled || v.Txid != vb.Txid {
		t.Fatalf("B's period: %+v", v)
	}
	if st := gate.Status(); st.Action != enforce.ActionFunded {
		t.Fatalf("an honest, mined payment lapsed after one header source failure: %+v", st)
	}
}

// TestNetContractEndPaysCarry: the contract's last period (the last whole
// period ending at or before expires_at) pays the change still carried.
// With expires_at off a period boundary the partial period after it is
// never a net period: a close after the end completes, and the carry is
// paid in the last whole period.
func TestNetContractEndPaysCarry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, expires string
		close         bool
	}{
		{"aligned", "2026-09-28T00:03:00Z", false},
		{"unaligned", "2026-09-28T00:03:30Z", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = tc.expires })
			if got := lastPeriod(l.ab.c); got != 3 {
				t.Fatalf("last period %d", got)
			}
			l.next(900_000, 300_000) // A pays 600
			l.next(300_000, 0)       // +300 carried
			l.next(0, 0)             // the last period pays the 300 carried
			if tc.close {
				l.clock.Set(l.ab.c.End().Add(2 * time.Minute))
				for _, s := range []Sovereign{l.stA, l.stB} {
					if err := s.Close(l.ctx, "end"); err != nil {
						t.Fatal(err)
					}
				}
			}
			for i := 0; i < 3; i++ {
				l.clock.Set(l.clock.Now().Add(time.Minute))
				l.step()
			}
			va, vb := l.view(l.stA, 3), l.view(l.stB, 3)
			if va.Sat != 300 || l.payerOf(va) != "A" || va.Doc != vb.Doc || va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
				t.Fatalf("the carry at the contract's end: A %+v B %+v", va, vb)
			}
			for _, s := range []Sovereign{l.stA, l.stB} {
				if through, _ := s.NetThrough(); through != 3 {
					t.Fatalf("through %d", through)
				}
				for _, v := range s.Ledger() {
					if v.Period > 3 {
						t.Fatalf("a period past the last whole one: %+v", v)
					}
				}
				if closing, final := s.Closing(); closing {
					t.Fatalf("the close never completes: waiting for period %d", final)
				}
				if tc.close && (!s.Pays.Info().Closed || !s.Paid.Info().Closed) {
					t.Fatal("not closed")
				}
			}
		})
	}
}

// TestNetOwedAfterHold: an unpaid period is owed at its due time but the
// gate lapses only once it has been owed for the stale_windows hold; in
// between it is stale and funded.
func TestNetOwedAfterHold(t *testing.T) {
	t.Parallel()
	const windows = 3
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.StaleWindows = windows
		c.Enforcement.LapseAction = contract.LapseDrop
	})
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	gate := l.stB.Paid.Gate()
	terms := enforce.TermsOf(l.ab.c)
	_, end, _ := summary.PeriodBounds(l.ab.c, 1)
	due := end.Add(l.stB.Paid.cfg.Policy.Grace + terms.CreditWindow())
	for _, d := range []time.Duration{time.Second, terms.CreditWindow(), terms.StaleHold() - time.Second} {
		l.clock.Set(due.Add(d))
		l.step()
		q := l.stB.Paid
		q.mu.Lock()
		owed, lapse := q.snap.NetOverdue, q.snap.NetLapse
		q.mu.Unlock()
		if st := gate.Status(); owed != l.view(l.stB, 1).Sat || lapse || st.Action != enforce.ActionFunded || st.Inputs.OwedSat != 0 {
			t.Fatalf("%s past due: owed %d lapse %v, gate %+v", d, owed, lapse, st)
		}
	}
	l.clock.Set(due.Add(terms.StaleHold() + time.Second))
	l.step()
	if st := gate.Status(); st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped {
		t.Fatalf("past the hold: %+v", st)
	}
}

// TestNetConflictReturnsAwait: a seen net transaction that the payee's
// chain then refuses as a conflict returns the period to awaiting payment
// with the transaction dropped.
func TestNetConflictReturnsAwait(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Paid)
	l.next(900_000, 300_000)
	vb := l.view(l.stB, 1)
	if vb.State != netSeen {
		t.Fatalf("setup: %+v", vb)
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stB.Pays, func(c Chain) Chain { return refuseChain{c, vb.Txid, &on} })
	if err := l.stB.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	// The transaction is kept (it may still mine) and put to the chain
	// again every step.
	if v := l.view(l.stB, 1); v.State != netAwait || v.Txid != vb.Txid || v.Vers != 1 || countEvents(l.stB.Pays, "net_conflict", "") != 1 {
		t.Fatalf("after the conflict: %+v", v)
	}
}

// TestNetPayeeChainRefusesNoAck: the payer holds its net transaction and
// sends it; the payee's own chain refuses it, so the payee never
// acknowledges it, though an acknowledgment would name the very
// transaction the payer holds.
func TestNetPayeeChainRefusesNoAck(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	noMining(l.stA.Pays, l.stB.Pays)
	for _, st := range []*Station{l.stB.Paid, l.stB.Pays} {
		setChain(st, func(c Chain) Chain { return refuseSubmit{c, &on} })
	}
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.Txid == "" || va.Acked || vb.State != netAwait || vb.Txid != "" {
		t.Fatalf("A %+v B %+v", va, vb)
	}
	if countEvents(l.stB.Pays, "net_refused", "") == 0 {
		t.Fatal("no refusal logged")
	}
}

// TestNetPayerReplacesRefused: the coin of the payer's net transaction is
// spent on chain by another transaction before the net transaction lands
// (both broadcasts fail with no verdict meanwhile). Once the chains answer
// again they say it conflicts, and it is the period's only version: the
// payer builds a replacement from a fresh wallet coin (same period, amount
// and key id, new txid), the payee takes it, and the period settles with
// one payment.
func TestNetPayerReplacesRefused(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Pays)
	var fail atomic.Bool
	fail.Store(true)
	for _, st := range []*Station{l.stA.Pays, l.stB.Pays} {
		setChain(st, func(c Chain) Chain { return flakySubmit{c, &fail} })
	}
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.Txid == "" || va.Acked || vb.State != netAwait || vb.Vers != 1 {
		t.Fatalf("setup A %+v B %+v", va, vb)
	}
	first, err := transaction.NewTransactionFromBytes(va.Raw)
	if err != nil {
		t.Fatal(err)
	}
	// The coin goes elsewhere on chain.
	payerA := l.stA.Pays
	payerA.mu.Lock()
	coin, err := payerA.snap.Net[1].Coin.params()
	payerA.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	spend := transaction.NewTransaction()
	in, pubs, err := settle.AddWalletInputs(spend, payerA.cfg.Deriver, coin.Inputs)
	if err != nil {
		t.Fatal(err)
	}
	spend.AddOutput(&transaction.TransactionOutput{Satoshis: in - 300, LockingScript: coin.ChangeLock})
	if err := settle.SignWalletInputs(spend, payerA.cfg.Deriver, coin.Inputs, pubs); err != nil {
		t.Fatal(err)
	}
	if _, err := l.chain.Submit(spend); err != nil {
		t.Fatal(err)
	}
	fail.Store(false)
	for i := 0; i < 2; i++ {
		l.step()
	}
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	va2, vb2 := l.view(l.stA, 1), l.view(l.stB, 1)
	if va2.Txid == va.Txid || va2.Txid != vb2.Txid || va2.State != netSettled || vb2.State != netSettled || !va2.Acked || va2.Sat != va.Sat {
		t.Fatalf("after the replacement: A %+v B %+v", va2, vb2)
	}
	second, err := transaction.NewTransactionFromBytes(va2.Raw)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(*second.Outputs[0].LockingScript, *first.Outputs[0].LockingScript) || second.Outputs[0].Satoshis != first.Outputs[0].Satoshis {
		t.Fatal("the replacement pays another key or amount")
	}
	if second.Inputs[0].SourceTXID.Equal(*first.Inputs[0].SourceTXID) {
		t.Fatal("the replacement spends the spent coin")
	}
	if st := l.chain.TxStatus(*first.TxID()); st.Known {
		t.Fatalf("the first transaction is on chain: %+v", st)
	}
	if n := countEvents(l.stA.Pays, "net_replaced", "fresh wallet coin"); n != 1 {
		t.Fatalf("%d fresh replacements logged", n)
	}
}

// TestNetSeenKeepsOtherUnpushed: another valid net transaction (on another
// coin) for a period whose transaction the payee's chain holds is refused
// and kept, never acknowledged, and not put to the chain: that would pay
// the period twice.
func TestNetSeenKeepsOtherUnpushed(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Pays)
	payerA := l.stA.Pays
	ins, change, err := payerA.cfg.Wallet.Inputs(l.ctx, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if vb.State != netSeen || !va.Acked || va.Txid != vb.Txid {
		t.Fatalf("setup A %+v B %+v", va, vb)
	}
	doc, _ := hash32Hex(va.Doc)
	root, _, _ := l.ab.payer.reconciledRoot(1)
	other, err := settle.BuildNetTx(settle.NetParams{Payer: payerA.cfg.Deriver, Recipient: payerA.peer, Channel: payerA.ch, Period: 1,
		Payload: settle.Payload{ContractHash: payerA.hash, Seq: 1, UsageRoot: root, SummaryHash: doc},
		NetSat:  va.Sat, FeeSat: 300, Inputs: ins, ChangeLock: change})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := (&channel.NetSettlement{Period: 1, Tx: other.Bytes()}).Encode()
	payerA.mu.Lock()
	_ = payerA.sendLocked(channel.TypeNetSettlement, body)
	payerA.mu.Unlock()
	l.step()
	if v := l.view(l.stB, 1); v.State != netSeen || v.Txid != vb.Txid || v.Vers != 2 || countEvents(l.stB.Pays, "net_refused", "held as") != 1 {
		t.Fatalf("a second transaction for a seen period: %+v", v)
	}
	if st := l.chain.TxStatus(*other.TxID()); st.Known {
		t.Fatalf("the other transaction was put to the chain: %+v", st)
	}
}

// TestNetResendBound: the payer's net transaction is never acknowledged
// (the payee cannot save). Once the contract's last period ended
// stale_windows plus one credit windows ago, the payer records it final
// but unacknowledged, stops sending it, and its ledger base moves past it.
func TestNetResendBound(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:03:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	b := l.stB.Pays
	b.mu.Lock()
	b.cfg.StatePath = filepath.Join(t.TempDir(), "missing", "b.json")
	b.mu.Unlock()
	l.next(900_000, 300_000)
	l.next(0, 0)
	l.next(0, 0)
	if va := l.view(l.stA, 1); va.Acked || va.State != netSettled {
		t.Fatalf("setup: %+v", va)
	}
	if through, _ := l.stA.NetThrough(); through != 0 {
		t.Fatalf("through %d before the bound", through)
	}
	terms := enforce.TermsOf(l.ab.c)
	_, end, _ := summary.PeriodBounds(l.ab.c, 3)
	bound := end.Add(terms.StaleHold() + terms.CreditWindow())
	l.clock.Set(bound.Add(-time.Second))
	l.step()
	if through, _ := l.stA.NetThrough(); through != 0 || countEvents(l.stA.Pays, "net_unacked", "") != 0 {
		t.Fatalf("given up before the bound: through %d", through)
	}
	l.clock.Set(bound.Add(time.Second))
	l.step()
	a := l.stA.Pays
	a.mu.Lock()
	left := len(a.snap.Net)
	a.mu.Unlock()
	if through, _ := l.stA.NetThrough(); through != 3 || left != 0 || countEvents(a, "net_unacked", "") != 1 {
		t.Fatalf("past the bound: through %d, %d periods left", through, left)
	}
	q := l.stB.Paid
	q.mu.Lock()
	q.snap.NetInbox = nil
	q.mu.Unlock()
	l.step()
	q.mu.Lock()
	n := len(q.snap.NetInbox)
	q.mu.Unlock()
	if n != 0 {
		t.Fatalf("still sent past the bound: %d in the inbox", n)
	}
}

// TestNetOneSidedClose: only station A closes. B adopts A's close notice,
// so both stations make the same final period, pay the carried change in
// it with the same document, and both halves of the link close paid.
func TestNetOneSidedClose(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000) // A pays 600
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(-30 * time.Second))
	if err := l.stA.Close(l.ctx, "link_end"); err != nil {
		t.Fatal(err)
	}
	l.step()
	if closing, final := l.stB.Closing(); !closing || final != 2 {
		t.Fatalf("B did not adopt the notice: closing %v through %d", closing, final)
	}
	l.next(200_000, 0) // +200, below the minimum: paid in the final period
	for i := 0; i < 2; i++ {
		l.step()
	}
	va, vb := l.view(l.stA, 2), l.view(l.stB, 2)
	if va.Doc != vb.Doc || va.Sat != 200 || l.payerOf(va) != "A" || va.State != netSettled || vb.State != netSettled || !va.Acked {
		t.Fatalf("final period: A %+v B %+v", va, vb)
	}
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through != 2 || !s.Pays.Info().Closed || !s.Paid.Info().Closed {
			t.Fatalf("through %d, closed %v %v", through, s.Pays.Info().Closed, s.Paid.Info().Closed)
		}
	}
}

// TestNetCloseWaitsForOwed: a close whose periods are all recorded does
// not close the paying half while one of them is still owed and not yet
// built; once it is paid, the half closes.
func TestNetCloseWaitsForOwed(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(-30 * time.Second))
	for _, s := range []Sovereign{l.stA, l.stB} {
		if err := s.Close(l.ctx, "link_end"); err != nil {
			t.Fatal(err)
		}
	}
	l.next(0, 0)
	if next, _ := l.stA.NetThrough(); l.view(l.stA, 2).State != netNone || l.view(l.stA, 1).State != netOwe || next != 0 {
		t.Fatalf("setup: %+v", l.stA.Ledger())
	}
	if l.stA.Pays.Info().Closed {
		t.Fatal("closed with period 1 owed")
	}
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.step()
	if !l.stA.Pays.Info().Closed || l.view(l.stA, 1).State != netSettled {
		t.Fatalf("after paying: closed %v, %+v", l.stA.Pays.Info().Closed, l.view(l.stA, 1))
	}
}

// TestNetLostAckReacked: the payee's NET_ACK is lost while its period is
// still in the ledger (seen, not mined). The payer sends the transaction
// again and the payee acknowledges it again.
func TestNetLostAckReacked(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Paid)
	l.next(900_000, 300_000)
	if vb := l.view(l.stB, 1); vb.State != netSeen || !l.view(l.stA, 1).Acked {
		t.Fatalf("setup: %+v", vb)
	}
	a := l.stA.Pays
	a.mu.Lock()
	r := a.snap.Net[1]
	r.Acked, r.State = false, netSent // the ack was lost
	a.mu.Unlock()
	l.step()
	if va := l.view(l.stA, 1); !va.Acked || va.State != netAcked || countEvents(a, "net_acked", "") != 2 {
		t.Fatalf("not acknowledged again: %+v", va)
	}
}

// TestNetTransientBroadcastsLand: both broadcasts fail for a while with no
// verdict (the broadcaster cannot be reached). The payee keeps the
// transaction and puts it to its chain again on its own; once its chain
// takes it, it acknowledges; the payer's own broadcast lands later, and
// the period settles with the gate funded throughout.
func TestNetTransientBroadcastsLand(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var failA, failB atomic.Bool
	failA.Store(true)
	failB.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return flakySubmit{c, &failA} })
	for _, st := range []*Station{l.stB.Paid, l.stB.Pays} {
		setChain(st, func(c Chain) Chain { return flakySubmit{c, &failB} })
	}
	l.next(900_000, 300_000)
	q := l.stB.Paid
	vb0 := l.view(l.stB, 1)
	kept := vb0.Vers == 1
	if va, vb := l.view(l.stA, 1), vb0; va.Acked || vb.State != netAwait || !kept {
		t.Fatalf("both failing: A %+v B %+v, kept %v", va, vb, kept)
	}
	failB.Store(false)
	l.step()
	a := l.stA.Pays
	a.mu.Lock()
	out := false // A's own broadcast has not landed (or the period is final already)
	if r := a.snap.Net[1]; r != nil {
		out = r.Out
	}
	a.mu.Unlock()
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); !va.Acked || out || (vb.State != netSeen && vb.State != netSettled) || vb.Txid != va.Txid {
		t.Fatalf("payee's chain back: A %+v (out %v) B %+v", va, out, vb)
	}
	failA.Store(false)
	l.step()
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		for _, e := range l.stA.Pays.Events() {
			t.Log(e.Kind, e.Detail)
		}
		t.Fatalf("both back: A %+v B %+v", va.State, vb.State)
	}
	if st := q.Gate().Status(); st.Action != enforce.ActionFunded {
		t.Fatalf("gate %+v", st)
	}
}

// TestNetRestoreMidLedger: the paying half restarts from its state file
// (Restore) while its net steps lag far behind the reconciled periods, and
// again once they have caught up. The first restart keeps every result the
// ledger still needs and the ledger records all of them; the second drops
// those the ledger has recorded; both go on to settle.
func TestNetRestoreMidLedger(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	const lag = 36
	restart := func() {
		t.Helper()
		l.ab.link.Close()
		st, err := Restore(l.ctx, l.ab.pcfg)
		if err != nil {
			t.Fatal(err)
		}
		if l.ab.link, err = st.Connect(l.ctx, l.ab.sv.Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(l.ab.link.Close)
		l.ab.payer, l.stA.Pays = st, st
	}
	for i := 0; i < lag; i++ {
		l.period++
		for _, x := range []struct {
			h *netHalf
			b uint64
		}{{l.ab, 1000}, {l.ba, 0}} {
			x.h.cum += x.b
			for _, st := range []*Station{x.h.payer, x.h.payee(t)} {
				if _, err := st.Ingest(netReading(x.h.c, l.period, x.h.cum, x.b)); err != nil {
					t.Fatal(err)
				}
			}
		}
		_, end, _ := summary.PeriodBounds(l.ab.c, l.period)
		l.clock.Set(end.Add(3 * time.Second))
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		l.quiesce()
	}
	restart()
	for _, n := range []uint64{1, lag} {
		if _, _, _, ok := l.ab.payer.reconciledAt(n); !ok {
			t.Fatalf("after the restart, period %d is not kept and the ledger still needs it", n)
		}
	}
	l.step()
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through != lag {
			t.Fatalf("through %d, want %d", through, lag)
		}
	}
	restart()
	if _, _, _, ok := l.ab.payer.reconciledAt(1); ok {
		t.Fatal("after the second restart, period 1 is kept though the ledger recorded it")
	}
	if _, _, _, ok := l.ab.payer.reconciledAt(lag); !ok {
		t.Fatalf("after the second restart, period %d is gone", lag)
	}
	l.next(900_000, 0)
	va, vb := l.view(l.stA, lag+1), l.view(l.stB, lag+1)
	if va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid || !strings.EqualFold(va.Doc, vb.Doc) {
		t.Fatalf("after the restarts: A %+v B %+v", va, vb)
	}
}
