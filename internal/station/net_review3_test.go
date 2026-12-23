package station

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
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

// policyRefuse is a chain view whose broadcaster rejects some transactions
// (Arcade REJECTED, as realchain words it: a definite refusal that is no
// conflict) while the chain at large holds them. txid "" rejects every
// transaction.
type policyRefuse struct {
	Chain
	txid string
	on   *atomic.Bool
}

func (c policyRefuse) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if tx, err := transaction.NewTransactionFromBytes(raw); err == nil && c.on.Load() && (c.txid == "" || tx.TxID().String() == c.txid) {
		return *tx.TxID(), errors.New("realchain: the network refused the transaction: " + tx.TxID().String() + ": REJECTED: fee policy")
	}
	return c.Chain.Submit(ctx, raw)
}

// netRecOf is a copy of period p's record on a sovereign station.
func netRecOf(t *testing.T, sv Sovereign, p uint64) netRec {
	t.Helper()
	sv.Pays.mu.Lock()
	defer sv.Pays.mu.Unlock()
	r := sv.Pays.netRecAtLocked(p)
	if r == nil {
		t.Fatalf("period %d is not on file", p)
	}
	c := *r
	c.Vers = append([]netTx(nil), r.Vers...)
	return c
}

// minedPayments counts the period's transactions mined on the lab chain and
// the satoshis their output 0 pays.
func minedPayments(t *testing.T, l *netLink, vers []netTx) (n int, sat uint64) {
	t.Helper()
	for _, v := range vers {
		id, _ := chainhash.NewHashFromHex(v.Txid)
		if l.chain.TxStatus(*id).Height == 0 {
			continue
		}
		raw, _ := hex.DecodeString(v.Raw)
		tx, err := transaction.NewTransactionFromBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		n++
		sat += tx.Outputs[0].Satoshis
	}
	return n, sat
}

// TestNetOneSidedRefusalPaysOnce (H1): the payer's own chain view refuses
// its acknowledged net transaction (a policy rejection) while the payee's
// chain, and the chain at large, hold it. The payer's replacement spends
// the same coin with a higher fee, so it conflicts with the original: the
// payee refuses it, at most one of them mines, and the period settles on
// both stations with the one that did, paying exactly the net once.
func TestNetOneSidedRefusalPaysOnce(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Pays)
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if vb.State != netSeen || !va.Acked {
		t.Fatalf("setup A %+v B %+v", va, vb)
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return policyRefuse{c, va.Txid, &on} })
	for i := 0; i < 3; i++ {
		l.step()
	}
	ra := netRecOf(t, l.stA, 1)
	if len(ra.Vers) < 2 || ra.Txid == va.Txid {
		t.Fatalf("no replacement: %+v", ra)
	}
	orig, _ := transaction.NewTransactionFromBytes(va.Raw)
	for _, v := range ra.Vers[1:] {
		raw, _ := hex.DecodeString(v.Raw)
		tx, _ := transaction.NewTransactionFromBytes(raw)
		if !tx.Inputs[0].SourceTXID.Equal(*orig.Inputs[0].SourceTXID) || tx.Inputs[0].SourceTxOutIndex != orig.Inputs[0].SourceTxOutIndex {
			t.Fatalf("replacement %s does not spend the original's coin", v.Txid)
		}
	}
	if v := l.view(l.stB, 1); v.State != netSeen || v.Txid != va.Txid {
		t.Fatalf("the payee holds %+v", v)
	}
	// The payer's view recovers: the chain says the replacement conflicts
	// and holds the original, so the original is current again at once,
	// before anything mines.
	on.Store(false)
	l.step()
	if v := l.view(l.stA, 1); v.Txid != va.Txid || countEvents(l.stA.Pays, "net_adopted", "") == 0 {
		t.Fatalf("original not adopted before mining: %+v", v)
	}
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		l.step()
	}
	if n, sat := minedPayments(t, l, ra.Vers); n != 1 || sat != va.Sat {
		t.Fatalf("%d payments mined, %d sat, want 1 of %d", n, sat, va.Sat)
	}
	va2, vb2 := l.view(l.stA, 1), l.view(l.stB, 1)
	if va2.State != netSettled || vb2.State != netSettled || va2.Txid != va.Txid || vb2.Txid != va.Txid || !va2.Acked {
		t.Fatalf("after mining: A %+v B %+v", va2, vb2)
	}
}

// TestNetPayeeWrongVerdictRecovers (H2): after acknowledging the payer's
// net transaction, the payee's chain view refuses it for one step while
// the chain holds it. The payee keeps the transaction, goes back to
// awaiting (owed one credit window from then, not from the period's due
// time), and tells the payer (NET_REFUSED); the payer clears its ack and
// sends again, the payee's view recovers, and the period settles once the
// transaction mines. The gate (lapse_action drop) never leaves funded.
func TestNetPayeeWrongVerdictRecovers(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseDrop })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Pays)
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if vb.State != netSeen || !va.Acked {
		t.Fatalf("setup A %+v B %+v", va, vb)
	}
	gate := l.stB.Paid.Gate()
	// Past the period's own due time, so a due time not moved would owe it.
	due := netRecOf(t, l.stB, 1).Due
	at, _ := time.Parse(time.RFC3339, due)
	l.clock.Set(at.Add(30 * time.Second))
	var on atomic.Bool
	on.Store(true)
	setChain(l.stB.Pays, func(c Chain) Chain { return policyRefuse{c, va.Txid, &on} })
	if err := l.stB.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	l.quiesce()
	rb := netRecOf(t, l.stB, 1)
	newDue, _ := time.Parse(time.RFC3339, rb.Due)
	if rb.State != netAwait || rb.Txid != va.Txid || len(rb.Vers) != 1 || !newDue.After(l.clock.Now()) {
		t.Fatalf("after the wrong verdict: %+v", rb)
	}
	on.Store(false) // the view recovers
	for i := 0; i < 2; i++ {
		l.step()
		if st := gate.Status(); st.Action != enforce.ActionFunded {
			t.Fatalf("honest payer lapsed: %+v", st)
		}
	}
	if countEvents(l.stA.Pays, "net_peer_refused", "") == 0 {
		t.Fatal("the payer was not told")
	}
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		l.clock.Set(l.clock.Now().Add(time.Minute))
		l.step()
		if st := gate.Status(); st.Action != enforce.ActionFunded {
			t.Fatalf("honest payer, mined payment, lapsed: %+v", st)
		}
	}
	if v := l.view(l.stB, 1); v.State != netSettled || v.Txid != va.Txid {
		t.Fatalf("B's period: %+v", v)
	}
	if v := l.view(l.stA, 1); v.State != netSettled || !v.Acked {
		t.Fatalf("A's period: %+v", v)
	}
}

// meterBoth meters period n on both halves with the given bytes, without
// stepping.
func (l *netLink) meterBoth(n, ab, ba uint64) {
	l.t.Helper()
	for _, x := range []struct {
		h *netHalf
		b uint64
	}{{l.ab, ab}, {l.ba, ba}} {
		x.h.cum += x.b
		for _, st := range []*Station{x.h.payer, x.h.payee(l.t)} {
			if _, err := st.Ingest(netReading(x.h.c, n, x.h.cum, x.b)); err != nil {
				l.t.Fatal(err)
			}
		}
	}
}

// sameDocs fails unless both stations hold the same document for every
// period either has recorded.
func sameDocs(t *testing.T, l *netLink) {
	t.Helper()
	docs := map[uint64]string{}
	for _, v := range l.stA.Ledger() {
		docs[v.Period] = v.Doc
	}
	for _, v := range l.stB.Ledger() {
		if d, ok := docs[v.Period]; ok && d != v.Doc {
			t.Fatalf("period %d: documents differ", v.Period)
		}
		delete(docs, v.Period)
	}
	if len(docs) != 0 {
		t.Fatalf("periods recorded on one station only: %v", docs)
	}
}

// TestNetSimultaneousCloseAgrees (M1): A closes in period 2 (a change
// below the minimum is under way); B's operator closes in period 3 after
// A's notice has arrived, before B's own step. B's Close adopts the
// pending notice first, both make period 2 final, every period's document
// is identical on both stations, and both closes complete.
func TestNetSimultaneousCloseAgrees(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	_, end2, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end2.Add(-30 * time.Second))
	if err := l.stA.Close(l.ctx, "link_end"); err != nil {
		t.Fatal(err)
	}
	l.quiesce()
	l.period++
	l.meterBoth(2, 200_000, 0) // below the minimum unless final
	l.clock.Set(end2.Add(3 * time.Second))
	for i := 0; i < 2; i++ {
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		l.quiesce()
	}
	if err := l.stA.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	l.quiesce()
	l.clock.Set(end2.Add(40 * time.Second)) // in period 3
	if err := l.stB.Close(l.ctx, "link_end"); err != nil {
		t.Fatal(err)
	}
	l.quiesce()
	for i := 0; i < 4; i++ {
		l.clock.Set(l.clock.Now().Add(20 * time.Second))
		l.step()
	}
	sameDocs(t, l)
	if va := l.view(l.stA, 2); va.Sat != 200 || va.State != netSettled {
		t.Fatalf("period 2: %+v", va)
	}
	for _, s := range []Sovereign{l.stA, l.stB} {
		if closing, final := s.Closing(); closing || !s.Pays.Info().Closed {
			t.Fatalf("close not complete (final %d)", final)
		}
		for _, v := range s.Ledger() {
			if v.Period > 2 {
				t.Fatalf("a period past the close: %+v", v)
			}
		}
	}
}

// TestNetCloseLaterWhenEarlierRecorded: A closes in period 2, but its
// notices are lost until B has recorded period 2 with a change carried
// below the minimum: B cannot honor period 2 as final and names period 3.
// A has not recorded its final period (it waits for B's notice to name
// it), gives way a credit window later, and both close through period 3
// with identical documents.
func TestNetCloseLaterWhenEarlierRecorded(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	var drop atomic.Bool
	drop.Store(true)
	pa := l.stA.Pays
	pa.mu.Lock()
	pa.sendDrop = func(typ string) bool { return drop.Load() && typ == channel.TypeClose }
	pa.mu.Unlock()
	_, end2, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end2.Add(-30 * time.Second))
	if err := l.stA.Close(l.ctx, "link_end"); err != nil {
		t.Fatal(err)
	}
	l.next(200_000, 0) // period 2: carried on B, which knows of no close
	if v := l.view(l.stB, 2); v.Sat != 0 {
		t.Fatalf("B's period 2: %+v", v)
	}
	drop.Store(false)
	l.next(0, 0) // period 3
	for i := 0; i < 6; i++ {
		l.clock.Set(l.clock.Now().Add(30 * time.Second))
		l.step()
	}
	sameDocs(t, l)
	for _, s := range []Sovereign{l.stA, l.stB} {
		if closing, final := s.Closing(); closing || !s.Pays.Info().Closed {
			t.Fatalf("close not complete (final %d)", final)
		}
		if through, _ := s.NetThrough(); through != 3 {
			t.Fatalf("through %d, want 3", through)
		}
	}
	if v := l.view(l.stA, 3); v.Sat != 200 || v.State != netSettled {
		t.Fatalf("period 3 pays the carry: %+v", v)
	}
}

// TestNetCloseNoticePastEnd: a close notice naming a period past the
// contract's last period is not adopted.
func TestNetCloseNoticePastEnd(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	q := l.stA.Paid
	q.mu.Lock()
	q.onCloseNoticeLocked(&channel.Close{Reason: "link_end", FinalPeriod: lastPeriod(q.c) + 1})
	q.mu.Unlock()
	l.stA.adoptClose()
	if closing, _ := l.stA.Closing(); closing {
		t.Fatal("a notice past the contract's end was adopted")
	}
	if countEvents(l.stA.Pays, "net_close_refused", "past the contract") != 1 {
		t.Fatal("not logged")
	}
}

// TestNetNothingPastClose: a period reconciled after the close's final
// period is never recorded.
func TestNetNothingPastClose(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	_, end1, _ := summary.PeriodBounds(l.ab.c, 1)
	l.clock.Set(end1.Add(-30 * time.Second))
	for _, s := range []Sovereign{l.stA, l.stB} {
		if err := s.Close(l.ctx, "link_end"); err != nil {
			t.Fatal(err)
		}
	}
	l.quiesce()
	l.next(900_000, 300_000)
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through != 1 || !s.Pays.Info().Closed {
			t.Fatalf("setup: through %d", through)
		}
		// Period 2 reconciled on both halves after all.
		for _, st := range []*Station{s.Pays, s.Paid} {
			st.mu.Lock()
			st.netReconciled = func(n uint64) (uint64, [32]byte, [32]byte, bool) {
				return 5_000_000 * n, [32]byte{byte(n)}, [32]byte{byte(n)}, true
			}
			st.mu.Unlock()
		}
		s.record()
		for _, v := range s.Ledger() {
			if v.Period > 1 {
				t.Fatalf("recorded past the close: %+v", v)
			}
		}
	}
}

// TestNetGatePastEnd: once the contract has ended and every period is
// settled, the gate's control input stays fresh: the partial or later
// periods past the last one are never awaited.
func TestNetGatePastEnd(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:30Z" })
	l.next(900_000, 300_000)
	l.next(0, 0)
	terms := enforce.TermsOf(l.ab.c)
	for _, d := range []time.Duration{terms.CreditWindow(), terms.StaleHold() + 2*terms.CreditWindow(), 10 * terms.StaleHold()} {
		l.clock.Set(l.ab.c.End().Add(d))
		l.step()
		for _, s := range []Sovereign{l.stA, l.stB} {
			if st := s.Paid.Gate().Status(); st.Action != enforce.ActionFunded || st.State != enforce.StateFunded {
				t.Fatalf("%s past the end: gate %+v", d, st)
			}
		}
	}
}

// TestNetRefusesNotFinalOrLowFee (M3): a net transaction with an input
// sequence that is not final, or whose fee rate is below the payee's
// floor, is refused and never acknowledged.
func TestNetRefusesNotFinalOrLowFee(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	payerA := l.stA.Pays
	payerA.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	v := l.view(l.stA, 1)
	doc, _ := hash32Hex(v.Doc)
	root, _, _ := l.ab.payer.reconciledRoot(1)
	build := func(fee uint64, seq uint32) *transaction.Transaction {
		ins, change, err := payerA.cfg.Wallet.Inputs(l.ctx, v.Sat+fee)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := settle.BuildNetTx(settle.NetParams{Payer: payerA.cfg.Deriver, Recipient: payerA.peer, Channel: payerA.ch, Period: 1,
			Payload: settle.Payload{ContractHash: payerA.hash, Seq: 1, UsageRoot: root, SummaryHash: doc},
			NetSat:  v.Sat, FeeSat: fee, Inputs: ins, ChangeLock: change})
		if err != nil {
			t.Fatal(err)
		}
		if seq != transaction.DefaultSequenceNumber {
			tx.Inputs[0].SequenceNumber = seq
			tx.LockTime = 1
		}
		return tx
	}
	for name, tc := range map[string]struct {
		tx   *transaction.Transaction
		want string
	}{
		"not final": {build(300, 0xfffffffe), "not final"},
		"low fee":   {build(1, transaction.DefaultSequenceNumber), "fee rate below"},
	} {
		body, _ := (&channel.NetSettlement{Period: 1, Tx: tc.tx.Bytes()}).Encode()
		payerA.mu.Lock()
		_ = payerA.sendLocked(channel.TypeNetSettlement, body)
		payerA.mu.Unlock()
		l.step()
		if vb := l.view(l.stB, 1); vb.State != netAwait || vb.Vers != 0 {
			t.Fatalf("%s: taken %+v", name, vb)
		}
		if countEvents(l.stB.Pays, "net_refused", tc.want) != 1 {
			t.Fatalf("%s: no refusal %q logged", name, tc.want)
		}
		if l.chain.TxStatus(*tc.tx.TxID()).Known {
			t.Fatalf("%s: put to the chain", name)
		}
	}
}

// TestNetTransientConfirmKeepsState (HA4): with no verdict from either
// station's chain at the resubmit (a broadcaster down), the payee's seen
// period stays seen with its transaction and nothing is refused, and the
// payer's own stays current: no replacement.
func TestNetTransientConfirmKeepsState(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Pays)
	l.next(900_000, 300_000)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if vb.State != netSeen || !va.Acked {
		t.Fatalf("setup A %+v B %+v", va, vb)
	}
	var fail atomic.Bool
	fail.Store(true)
	for _, st := range []*Station{l.stA.Pays, l.stB.Pays, l.stB.Paid} {
		setChain(st, func(c Chain) Chain { return flakySubmit{c, &fail} })
	}
	for i := 0; i < 3; i++ {
		l.step()
	}
	if v := l.view(l.stB, 1); v.State != netSeen || v.Txid != vb.Txid {
		t.Fatalf("payee: %+v", v)
	}
	if v := netRecOf(t, l.stA, 1); v.Txid != va.Txid || len(v.Vers) != 1 || !v.Acked {
		t.Fatalf("payer: %+v", v)
	}
	if countEvents(l.stB.Pays, "net_conflict", "") != 0 || countEvents(l.stA.Pays, "net_replaced", "") != 0 {
		t.Fatal("a transient error was taken as a verdict")
	}
}

// TestNetReplacesOnBroadcastRefusal (MA1): the payer's chain refuses its
// net transaction at the first broadcast (a definite refusal that is no
// conflict): a replacement on the same coin with a higher fee is built at
// once, up to netMaxBumps of them.
func TestNetReplacesOnBroadcastRefusal(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return policyRefuse{c, "", &on} })
	l.next(900_000, 300_000)
	r := netRecOf(t, l.stA, 1)
	if len(r.Vers) != 1+netMaxBumps || r.Bumps != netMaxBumps || r.Fee != uint64(1+netMaxBumps)*l.stA.Pays.cfg.Policy.SettleFeeSat {
		t.Fatalf("versions %d bumps %d fee %d", len(r.Vers), r.Bumps, r.Fee)
	}
	on.Store(false)
	for i := 0; i < 2; i++ {
		l.step()
	}
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("A %+v B %+v", va.State, vb.State)
	}
}

// onSubmit is a chain view that calls f before each submit.
type onSubmit struct {
	Chain
	f func(raw []byte)
}

func (c onSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	c.f(raw)
	return c.Chain.Submit(ctx, raw)
}

// TestNetReplacementOnFileBeforeBroadcast (MA5): a replacement is on the
// state file before it is first put to the chain: a station restarted
// between the two sends that very transaction, and builds no other.
func TestNetReplacementOnFileBeforeBroadcast(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	var mu sync.Mutex
	var first string
	onFile := map[string]bool{}
	path := l.ab.pcfg.StatePath
	setChain(l.stA.Pays, func(c Chain) Chain {
		return onSubmit{policyRefuse{c, "", &on}, func(raw []byte) {
			tx, err := transaction.NewTransactionFromBytes(raw)
			if err != nil {
				return
			}
			id := tx.TxID().String()
			sf, err := readState(path)
			mu.Lock()
			defer mu.Unlock()
			if first == "" {
				first = id
			}
			if err == nil && sf.Snap.Net[1] != nil {
				onFile[id] = sf.Snap.Net[1].Txid == id && sf.Snap.Net[1].hasVer(id)
			}
		}}
	})
	l.next(900_000, 300_000)
	r := netRecOf(t, l.stA, 1)
	mu.Lock()
	for _, v := range r.Vers {
		if !onFile[v.Txid] {
			t.Errorf("version %s was put to the chain before it was on file", short(v.Txid))
		}
	}
	mu.Unlock()
	// Restart: the current version on file is sent as it is.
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
	on.Store(false)
	for i := 0; i < 2; i++ {
		l.step()
	}
	if r2 := netRecOf(t, l.stA, 1); r2.State != netSettled || r2.Txid != r.Txid {
		t.Fatalf("after the restart: %+v (was %s)", r2, short(r.Txid))
	}
}

// opaqueErr wraps an error under text that names none of the phrases.
type opaqueErr struct{ e error }

func (o opaqueErr) Error() string { return "opaque" }
func (o opaqueErr) Unwrap() error { return o.e }

// TestChainVerdicts (TE1-TE5): how a chain's answer is read: held,
// conflict, refused, or no verdict.
func TestChainVerdicts(t *testing.T) {
	t.Parallel()
	wrap := func(e error) error { return fmt.Errorf("lab chain: %w", e) }
	for name, tc := range map[string]struct {
		err                       error
		holds, conflicts, refuses bool
	}{
		"taken":              {nil, true, false, false},
		"known typed":        {wrap(labchain.ErrKnown), true, false, false},
		"known text":         {errors.New("arc: 257: txn-already-known"), true, false, false},
		"in mempool":         {errors.New("txn-already-in-mempool"), true, false, false},
		"already in mempool": {errors.New("Transaction already in the mempool"), true, false, false},
		"already mined":      {errors.New("already mined"), true, false, false},
		"in block chain":     {errors.New("transaction already in block chain"), true, false, false},
		"plain known":        {errors.New("ALREADY KNOWN"), true, false, false},
		"double typed":       {wrap(labchain.ErrDoubleSpend), false, true, true},
		"double text":        {errors.New(labchain.ErrDoubleSpend.Error()), false, true, true},
		"mempool conflict":   {errors.New("258: txn-mempool-conflict"), false, true, true},
		"ds detected":        {errors.New("txn-double-spend-detected"), false, true, true},
		"double spend":       {errors.New("Double Spend Detected"), false, true, true},
		"missing typed":      {wrap(labchain.ErrMissingInput), false, false, true},
		"missing text":       {errors.New(labchain.ErrMissingInput.Error()), false, false, true},
		"network refused":    {errors.New("realchain: the network refused the transaction: x: REJECTED"), false, false, true},
		"known opaque":       {opaqueErr{labchain.ErrKnown}, true, false, false},
		"double opaque":      {opaqueErr{labchain.ErrDoubleSpend}, false, true, true},
		"missing opaque":     {opaqueErr{labchain.ErrMissingInput}, false, false, true},
		"transport":          {errors.New("broadcaster: connection reset"), false, false, false},
		"header":             {errors.New("header source: timeout"), false, false, false},
		"canceled":           {context.Canceled, false, false, false},
	} {
		if got := chainHolds(tc.err); got != tc.holds {
			t.Errorf("%s: holds %v", name, got)
		}
		if got := chainConflicts(tc.err); got != tc.conflicts {
			t.Errorf("%s: conflicts %v", name, got)
		}
		if got := chainRefuses(tc.err); got != tc.refuses {
			t.Errorf("%s: refuses %v", name, got)
		}
	}
}

// TestNetUnsettledPastBound (L2): a period never paid (the payer withholds)
// is final but unsettled on both stations once the resend bound passes:
// neither polls the chain for it nor sends anything for it any more.
func TestNetUnsettledPastBound(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	l.next(0, 0)
	terms := enforce.TermsOf(l.ab.c)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	bound := end.Add(terms.StaleHold() + terms.CreditWindow())
	l.clock.Set(bound.Add(-time.Second))
	l.step()
	if v := l.view(l.stB, 1); v.State != netAwait {
		t.Fatalf("before the bound: %+v", v)
	}
	l.clock.Set(bound.Add(time.Second))
	l.step()
	for _, s := range []Sovereign{l.stA, l.stB} {
		if v := l.view(s, 1); v.State != netUnsettled {
			t.Fatalf("past the bound: %+v", v)
		}
		if through, _ := s.NetThrough(); through != 2 || countEvents(s.Pays, "net_unsettled", "") != 1 {
			t.Fatalf("through %d", through)
		}
	}
	var submits atomic.Int32
	for _, st := range []*Station{l.stA.Pays, l.stB.Pays, l.stA.Paid, l.stB.Paid} {
		setChain(st, func(c Chain) Chain { return onSubmit{c, func([]byte) { submits.Add(1) }} })
	}
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.clock.Set(bound.Add(time.Minute))
	l.step()
	if n := submits.Load(); n != 0 {
		t.Fatalf("%d submits past the bound", n)
	}
}

// TestNetNoPayWhileSaveFails: a payer that cannot save its state file
// builds and sends nothing: a restart would not know of a transaction it
// had sent, and would pay the period again from a fresh coin.
func TestNetNoPayWhileSaveFails(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var fail atomic.Bool
	fail.Store(true)
	a := l.stA.Pays
	a.mu.Lock()
	a.saveFail = fail.Load
	a.mu.Unlock()
	l.next(900_000, 300_000)
	if v := l.view(l.stB, 1); v.State != netAwait || v.Vers != 0 {
		t.Fatalf("payee got something: %+v", v)
	}
	if r := netRecOf(t, l.stA, 1); r.Txid != "" || len(r.Vers) != 0 {
		t.Fatalf("payer built %+v without saving", r)
	}
	fail.Store(false)
	l.step()
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("after: A %+v B %+v", va.State, vb.State)
	}
}

// beefDown is a chain view that serves no Atomic BEEF while on is set (no
// verdict on anything).
type beefDown struct {
	Chain
	on *atomic.Bool
}

func (c beefDown) AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	if c.on.Load() {
		return nil, errors.New("chain view: connection reset")
	}
	return c.Chain.AtomicBEEF(ctx, txid)
}

// TestNetFeeParentUnservedKept (HA1, HA2): while the payee's chain view
// cannot serve the parent of the payer's net transaction, its fee is not
// known yet: the message stays in the inbox and nothing is refused; once
// the parent is served it checks, and the period settles.
func TestNetFeeParentUnservedKept(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stB.Paid, func(c Chain) Chain { return beefDown{c, &on} })
	l.next(900_000, 300_000)
	q := l.stB.Paid
	q.mu.Lock()
	_, kept := q.snap.NetInbox[1]
	q.mu.Unlock()
	if v := l.view(l.stB, 1); v.State != netAwait || v.Vers != 0 || !kept {
		t.Fatalf("parent unserved: %+v, kept %v", v, kept)
	}
	if countEvents(l.stB.Pays, "net_refused", "") != 0 || countEvents(l.stA.Pays, "net_peer_refused", "") != 0 {
		t.Fatal("refused for want of a parent")
	}
	on.Store(false)
	l.step()
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || vb.State != netSettled || !va.Acked {
		t.Fatalf("after: A %+v B %+v", va.State, vb.State)
	}
}
