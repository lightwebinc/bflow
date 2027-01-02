package station

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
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
	"github.com/lightwebinc/bflow/internal/summary"
)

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

// headerView is a station's view of the block headers: down (no answer),
// or capped at a height (lagging or stalled; cap < 0 is no cap).
type headerView struct {
	Chain
	down *atomic.Bool
	cap  *atomic.Int64
}

func newHeaderView(c Chain) headerView {
	v := headerView{Chain: c, down: new(atomic.Bool), cap: new(atomic.Int64)}
	v.cap.Store(-1)
	return v
}

func (v headerView) CurrentHeight(ctx context.Context) (uint32, error) {
	if v.down.Load() {
		return 0, errors.New("header source: connection reset")
	}
	h, err := v.Chain.CurrentHeight(ctx)
	if c := v.cap.Load(); err == nil && c >= 0 && int64(h) > c {
		h = uint32(c)
	}
	return h, err
}

func (v headerView) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if v.down.Load() {
		return false, errors.New("header source: connection reset")
	}
	if c := v.cap.Load(); c >= 0 && int64(height) > c {
		return false, nil
	}
	return v.Chain.IsValidRootForHeight(ctx, root, height)
}

// policyRefuse is a chain view whose broadcaster rejects some transactions
// (a definite refusal that is no conflict, worded as realchain words it)
// while the chain at large holds them. txid "" rejects every transaction.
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

// conflictSubmit is a chain view whose broadcaster says every transaction
// conflicts while on is set (realchain's wording of a node's answer).
type conflictSubmit struct {
	Chain
	on *atomic.Bool
}

func (c conflictSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if c.on.Load() {
		return chainhash.Hash{}, errors.New("realchain: the network refused the transaction: an input is spent by another transaction")
	}
	return c.Chain.Submit(ctx, raw)
}

type onSubmit struct {
	Chain
	f func(raw []byte)
}

func (c onSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	c.f(raw)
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

// minedPayments counts the transactions among vers mined on the lab chain
// and the satoshis their output 0 pays.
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

// halvesOnly runs the four half-channel steps without any sovereign step.
func (l *netLink) halvesOnly() {
	for _, h := range []*netHalf{l.ab, l.ba} {
		h.sv.Step(l.ctx)
		h.payer.Step(l.ctx)
	}
	l.quiesce()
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

// opaqueErr wraps an error under text that names none of the phrases.
type opaqueErr struct{ e error }

func (o opaqueErr) Error() string { return "opaque" }
func (o opaqueErr) Unwrap() error { return o.e }

// TestChainVerdicts: how a chain's answer to the payer's broadcast is
// read: held, conflict, refused, or no verdict. The realchain and
// broadcaster wordings are the ones they send.
func TestChainVerdicts(t *testing.T) {
	t.Parallel()
	wrap := func(e error) error { return fmt.Errorf("lab chain: %w", e) }
	arcade := func(answer string) error {
		return errors.New("realchain: submit x: publish: arcade answered " + answer)
	}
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
		"realchain spent":    {errors.New("realchain: the network refused the transaction: an input is spent by another transaction"), false, true, true},
		"realchain spent by": {errors.New("realchain: the network refused the transaction: an input is spent by another transaction: 1f2e"), false, true, true},
		"arcade status":      {errors.New("arcade: status DOUBLE_SPEND_ATTEMPTED"), false, true, true},
		"missing typed":      {wrap(labchain.ErrMissingInput), false, false, true},
		"missing text":       {errors.New(labchain.ErrMissingInput.Error()), false, false, true},
		"network refused":    {errors.New("realchain: the network refused the transaction: x: REJECTED"), false, false, true},
		"known opaque":       {opaqueErr{labchain.ErrKnown}, true, false, false},
		"double opaque":      {opaqueErr{labchain.ErrDoubleSpend}, false, true, true},
		"missing opaque":     {opaqueErr{labchain.ErrMissingInput}, false, false, true},
		"arcade 400":         {arcade("400: transaction invalid: fee too low"), false, false, true},
		"arcade 422":         {arcade("422: unprocessable"), false, false, true},
		"arcade 465":         {arcade("465: fee too low"), false, false, true},
		"arcade 400 known":   {arcade("400: txn-already-known"), true, false, false},
		"arcade 409 mined":   {arcade("409: already mined"), true, false, false},
		"arcade 400 spent":   {arcade("400: txn-mempool-conflict"), false, true, true},
		"arcade 409":         {arcade("409: Transaction could not be processed"), false, false, false},
		"arcade 401":         {arcade("401: no"), false, false, false},
		"arcade 403":         {arcade("403: no"), false, false, false},
		"arcade 404":         {arcade("404: no"), false, false, false},
		"arcade 405":         {arcade("405: no"), false, false, false},
		"arcade 408":         {arcade("408: no"), false, false, false},
		"arcade 425":         {arcade("425: no"), false, false, false},
		"arcade 429":         {arcade("429: no"), false, false, false},
		"arcade 500":         {arcade("500: publish: arcade answered 400: no"), false, false, false},
		"arcade 503":         {arcade("503: no"), false, false, false},
		"status read":        {errors.New("realchain: broadcaster status of x: arcade: status for x answered 400: no"), false, false, false},
		"no verdict":         {errors.New("realchain: no verdict yet: unresolved"), false, false, false},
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

// TestNetOneSidedRefusalPaysOnce: the payer's own chain view refuses its
// net transaction (a policy rejection) while the chain at large holds it.
// The replacement spends the same coin with a higher fee; the chain says
// it conflicts, and the payer leaves it pending. The chain mines the
// original: the payer adopts it from its proof, and the period settles on
// both stations with it, the net paid exactly once.
func TestNetOneSidedRefusalPaysOnce(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays)
	l.next(900_000, 300_000)
	va := l.view(l.stA, 1)
	if va.State != netSent || l.view(l.stB, 1).State != netAwait {
		t.Fatalf("setup A %+v", va)
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return policyRefuse{c, va.Txid, &on} })
	for i := 0; i < 3; i++ {
		l.step()
	}
	ra := netRecOf(t, l.stA, 1)
	if len(ra.Vers) != 2 || ra.Txid == va.Txid || ra.Bumps != 1 {
		t.Fatalf("want one replacement: %+v", ra)
	}
	orig, _ := transaction.NewTransactionFromBytes(va.Raw)
	raw, _ := hex.DecodeString(ra.Vers[1].Raw)
	repl, _ := transaction.NewTransactionFromBytes(raw)
	if !repl.Inputs[0].SourceTXID.Equal(*orig.Inputs[0].SourceTXID) || repl.Inputs[0].SourceTxOutIndex != orig.Inputs[0].SourceTxOutIndex {
		t.Fatal("the replacement does not spend the original's coin")
	}
	if countEvents(l.stA.Pays, "net_conflict", "") == 0 || countEvents(l.stA.Pays, "wallet_coin", "") != 1 {
		t.Fatal("conflict not logged, or another coin asked for")
	}
	// The chain mines the original; the payer's view still refuses it.
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.mine(netBury)
	if n, sat := minedPayments(t, l, ra.Vers); n != 1 || sat != va.Sat {
		t.Fatalf("%d payments mined, %d sat, want 1 of %d", n, sat, va.Sat)
	}
	va2, vb2 := l.view(l.stA, 1), l.view(l.stB, 1)
	if va2.State != netSettled || vb2.State != netSettled || va2.Txid != va.Txid || vb2.Txid != va.Txid || !va2.Acked {
		t.Fatalf("after mining: A %+v B %+v", va2, vb2)
	}
	if countEvents(l.stA.Pays, "net_adopted", "") == 0 {
		t.Fatal("adoption not logged")
	}
}

// payerGive is how many blocks above the tip the payer read at the final
// period's end it waits before an unmined period of its own is final
// unsettled.
func payerGive(c *contract.Contract) int {
	return int(contract.SettleBlocksOf(c)*(1+contract.StaleWindowsOf(c)) + netBury)
}

// mineToGive mines a block a step until the payer has counted less blocks
// since the final period's end than payerGive.
func (l *netLink) mineToGive(less int) {
	l.t.Helper()
	for {
		l.stA.Pays.mu.Lock()
		e := l.stA.Pays.snap.NetEnd
		var seen int
		if e != nil {
			seen = int(e.Seen) //nolint:gosec // a test count
		}
		l.stA.Pays.mu.Unlock()
		if e == nil {
			l.t.Fatal("no NetEnd")
		}
		if seen >= payerGive(l.ab.c)-less {
			return
		}
		l.mine(1)
	}
}

// TestNetConflictStaysPending: the payer's chain says every version
// conflicts and none is mined. Within a try the payer asks for no other
// coin and builds no replacement: the period stays pending (logged). A try
// its chain never took starts no re-pay deadline, so no further coin is
// taken however many blocks pass. The clock alone never gives it up; it is final
// unsettled on the payer once its own tip is payerGive blocks above the tip
// at the final period's end.
func TestNetConflictStaysPending(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:01:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return conflictSubmit{c, &on} })
	l.next(900_000, 300_000)
	for i := 0; i < 3; i++ {
		l.clock.Set(l.clock.Now().Add(10 * time.Second))
		l.step()
	}
	r := netRecOf(t, l.stA, 1)
	if r.State != netSent || len(r.Vers) != 1 || r.Bumps != 0 || countEvents(l.stA.Pays, "wallet_coin", "") != 1 {
		t.Fatalf("pending: %+v", r)
	}
	if countEvents(l.stA.Pays, "net_conflict", "stays pending") != 1 {
		t.Fatal("not logged once")
	}
	l.clock.Set(l.clock.Now().Add(24 * time.Hour)) // long past the final period, no block
	l.step()
	if r := netRecOf(t, l.stA, 1); r.State != netSent {
		t.Fatalf("given up by the clock: %+v", r)
	}
	l.mineToGive(1)
	if r := netRecOf(t, l.stA, 1); r.State != netSent {
		t.Fatalf("one block early: %+v", r)
	}
	l.mine(1)
	r = netRecOf(t, l.stA, 1)
	if coins := countEvents(l.stA.Pays, "wallet_coin", ""); r.State != netUnsettled || tryOf(r.Try) != 1 || coins != 1 {
		t.Fatalf("past the bound: %d coins, %+v", coins, r)
	}
	if v := l.view(l.stB, 1); v.State != netAwait {
		t.Fatalf("the payee forgave it: %+v", v)
	}
}

// TestNetReplacesOnBroadcastRefusal: every version refused by the payer's
// chain for a reason other than a conflict: netMaxBumps replacements on
// the same coin, each with the fee raised, then the last is sent as it is
// until the chain takes it.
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
	if countEvents(l.stA.Pays, "wallet_coin", "") != 1 {
		t.Fatal("another coin")
	}
	on.Store(false)
	l.step()
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid || va.Txid != r.Txid {
		t.Fatalf("A %+v B %+v", va, vb)
	}
}

// TestNetReplacementOnFileBeforeBroadcast: every version is on the state
// file before it is first put to the chain: a station restarted between
// the two sends that very transaction, and builds no other.
func TestNetReplacementOnFileBeforeBroadcast(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	var mu sync.Mutex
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
			if err == nil && sf.Snap.Net[1] != nil {
				onFile[id] = sf.Snap.Net[1].Txid == id && sf.Snap.Net[1].raw(id) != nil && sf.Snap.Net[1].Coin != nil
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
	l.step()
	if r2 := netRecOf(t, l.stA, 1); r2.State != netSettled || r2.Txid != r.Txid || len(r2.Vers) != 0 && len(r2.Vers) != len(r.Vers) {
		t.Fatalf("after the restart: %+v (was %s)", r2, short(r.Txid))
	}
}

// TestNetNoPayWhileSaveFails: a payer that cannot save its state file
// builds and sends nothing: a restart would not know of the coin it spent.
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
	if v := l.view(l.stB, 1); v.State != netAwait {
		t.Fatalf("payee got something: %+v", v)
	}
	if r := netRecOf(t, l.stA, 1); r.Txid != "" || len(r.Vers) != 0 || r.Coin != nil {
		t.Fatalf("payer built %+v without saving", r)
	}
	fail.Store(false)
	l.step()
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("after: A %+v B %+v", va.State, vb.State)
	}
}

// TestNetUnsettledPastBound: a period the payer never pays is final but
// unsettled on the payer once its own tip is payerGive blocks above the tip
// at the final period's end (never by the clock), and it sends and submits
// nothing for it any more. The payee holds it owed: it is never final
// there, and its gate is closed (the contract has ended), not funded.
func TestNetUnsettledPastBound(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("before the bound: %+v", v)
	}
	l.mineToGive(1)
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("one block before the bound: %+v", v)
	}
	l.mine(1)
	if v := l.view(l.stA, 1); v.State != netUnsettled || countEvents(l.stA.Pays, "net_unsettled", "") != 1 {
		t.Fatalf("past the bound: %+v", v)
	}
	if through, _ := l.stA.NetThrough(); through != 2 {
		t.Fatalf("payer through %d", through)
	}
	if v := l.view(l.stB, 1); v.State != netAwait {
		t.Fatalf("payee: %+v", v)
	}
	if through, _ := l.stB.NetThrough(); through != 0 {
		t.Fatalf("payee through %d", through)
	}
	var submits atomic.Int32
	for _, st := range []*Station{l.stA.Pays, l.stB.Pays, l.stA.Paid, l.stB.Paid} {
		setChain(st, func(c Chain) Chain { return onSubmit{c, func([]byte) { submits.Add(1) }} })
	}
	l.stA.Pays.SetWithhold(l.ctx, false)
	l.mine(1)
	if n := submits.Load(); n != 0 {
		t.Fatalf("%d submits past the bound", n)
	}
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateClosed {
		t.Fatalf("payee gate %+v", st)
	}
}

// TestNetPayerTipJumpCountsOne: the payer's header source was behind at
// the final period's end and catches up all at once, far more blocks than
// payerGive. That counts one block: the payer keeps its period pending and
// gives it up only after payerGive steps that each found a higher tip.
func TestNetPayerTipJumpCountsOne(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	l.mine(3 * payerGive(l.ab.c)) // one step: the tip jumps
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("after the jump: %+v", v)
	}
	l.mineToGive(1)
	if v := l.view(l.stA, 1); v.State != netOwe {
		t.Fatalf("one block before the bound: %+v", v)
	}
	l.mine(1)
	if v := l.view(l.stA, 1); v.State != netUnsettled {
		t.Fatalf("past the bound: %+v", v)
	}
}

// TestNetGateAfterUnsettled: a peer that never pays is never forgiven on
// the payee: before the payer gives the period up the payee's gate has
// lapsed on it (block deadline), and past that the period is still owed
// and the gate is never funded again.
func TestNetGateAfterUnsettled(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) {
		c.ExpiresAt = "2026-09-28T00:03:00Z"
		c.Enforcement.LapseAction = contract.LapseDrop
		c.Enforcement.StaleWindows = 1
		c.Enforcement.SettleBlocks = 2
	})
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	l.mine(4)
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped {
		t.Fatalf("lapse: %+v", st)
	}
	l.next(0, 0)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, lastPeriod(l.ab.c))
	l.clock.Set(end.Add(time.Minute))
	for i := 0; i < payerGive(l.ab.c)+2; i++ {
		l.clock.Set(l.clock.Now().Add(time.Minute))
		l.mine(1)
		if st := l.stB.Paid.Gate().Status(); st.Action == enforce.ActionFunded {
			t.Fatalf("%d blocks on: funded %+v", i, st)
		}
		if v := l.view(l.stB, 1); v.State != netAwait {
			t.Fatalf("payee period 1: %+v", v)
		}
	}
	if v := l.view(l.stA, 1); v.State != netUnsettled {
		t.Fatalf("payer period 1: %+v", v)
	}
}

// TestNetCloseForgivesDebt: the peer owes period 1, never pays, closes,
// and then sends nothing more. The honest station's gate lapsed on the
// period, it closes with the peer, and its gate is never funded again;
// the period stays owed on it.
func TestNetCloseForgivesDebt(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseDrop })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000) // A owes B and never pays
	sb, sw := contract.SettleBlocksOf(l.ab.c), contract.StaleWindowsOf(l.ab.c)
	l.mine(int(sb * (1 + sw)))
	if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateLapsed {
		t.Fatalf("not lapsed: %+v", st)
	}
	_ = l.stA.Close(l.ctx, "link_end")
	l.step()
	l.stA.Pays.mu.Lock()
	l.stA.Pays.sendDrop = func(string) bool { return true }
	l.stA.Pays.mu.Unlock()
	for i := 0; i < 16; i++ {
		l.clock.Set(l.clock.Now().Add(30 * time.Second))
		l.mine(1)
		if st := l.stB.Paid.Gate().Status(); st.Action == enforce.ActionFunded {
			t.Fatalf("step %d: the debtor's gate is funded: %+v", i, st)
		}
		if v := l.view(l.stB, 1); v.State != netAwait {
			t.Fatalf("step %d: period 1 on the payee: %+v", i, v)
		}
	}
	if !l.stB.Paid.Info().Closed || l.stB.Paid.Gate().Status().State != enforce.StateClosed {
		t.Fatal("the honest station did not close")
	}
}

// parentUnmined is a chain view that serves no Atomic BEEF for anything
// but the payer's net transactions while on is set: a wallet's funding
// transaction not mined yet.
type parentUnmined struct {
	Chain
	mu  *sync.Mutex
	net map[chainhash.Hash]bool
	on  *bool
}

func (c parentUnmined) AtomicBEEF(ctx context.Context, id chainhash.Hash) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if *c.on && !c.net[id] {
		return nil, fmt.Errorf("realchain: not mined yet: %s", id)
	}
	return c.Chain.AtomicBEEF(ctx, id)
}

// TestNetUnminedParentIsADeadline: the payee's view of the chain serves
// nothing about the payer's funding transactions. The proof of the net
// transaction itself is all the payee needs: it settles, the gate stays
// funded.
func TestNetUnminedParentIsADeadline(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseDrop })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var mu sync.Mutex
	nets, on := map[chainhash.Hash]bool{}, true
	setChain(l.stA.Pays, func(c Chain) Chain {
		return onSubmit{c, func(raw []byte) {
			if tx, err := transaction.NewTransactionFromBytes(raw); err == nil {
				mu.Lock()
				nets[*tx.TxID()] = true
				mu.Unlock()
			}
		}}
	})
	for _, st := range []*Station{l.stB.Pays, l.stB.Paid} {
		setChain(st, func(c Chain) Chain { return parentUnmined{c, &mu, nets, &on} })
	}
	l.next(900_000, 300_000)
	sb, sw := contract.SettleBlocksOf(l.ab.c), contract.StaleWindowsOf(l.ab.c)
	l.mine(int(sb * (1 + sw)))
	if vb, st := l.view(l.stB, 1), l.stB.Paid.Gate().Status(); vb.State != netSettled || st.Action != enforce.ActionFunded {
		t.Fatalf("payee: %+v, gate %+v", vb, st)
	}
}

// TestNetMinedPaymentBelowPayeeFloorLapses: the payer pays with a fee far
// below any floor; the transaction mines. The payee holds no fee floor of
// its own: the proof settles the period and the gate stays funded.
func TestNetMinedPaymentBelowPayeeFloorLapses(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) {
		c.Enforcement.StaleWindows = 1
		c.Enforcement.LapseAction = contract.LapseDrop
	})
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	a := l.stA.Pays
	a.mu.Lock()
	a.cfg.Policy.SettleFeeSat = 1
	a.mu.Unlock()
	l.next(900_000, 300_000)
	sb, sw := contract.SettleBlocksOf(l.ab.c), contract.StaleWindowsOf(l.ab.c)
	l.mine(int(sb * (1 + sw)))
	r := netRecOf(t, l.stA, 1)
	if r.Fee != 1 {
		t.Fatalf("fee %d", r.Fee)
	}
	if vb, st := l.view(l.stB, 1), l.stB.Paid.Gate().Status(); vb.State != netSettled || st.Action != enforce.ActionFunded {
		t.Fatalf("payee: %+v, gate %+v", vb, st)
	}
}

// TestNetPayeeChainOutageDropsPaidPeer: the payee's header source is down
// from before the payment until long after (many blocks go by on the
// chain). An outage is no verdict: the proof waits in the inbox, the
// deadline does not move, nothing is refused and the peer is not lapsed.
// Past the stale hold the gate throttles, as nothing was checked meanwhile;
// once the headers are back, the period settles and the gate is funded.
func TestNetPayeeChainOutageDropsPaidPeer(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseDrop })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	v := newHeaderView(nil)
	v.down.Store(true)
	setChain(l.stB.Paid, func(c Chain) Chain { v.Chain = c; return v })
	l.next(900_000, 300_000)
	for i := 0; i < 5; i++ {
		l.clock.Set(l.clock.Now().Add(time.Minute))
		l.mine(10)
		if st := l.stB.Paid.Gate().Status(); st.State != enforce.StateFunded || (st.Action != enforce.ActionFunded && st.Reason != enforce.ReasonControlStale) {
			t.Fatalf("gate during the outage: %+v", st)
		}
	}
	if st := l.stB.Paid.Gate().Status(); st.Action != enforce.ActionThrottled {
		t.Fatalf("gate past the stale hold: %+v", st)
	}
	l.stB.Paid.mu.Lock()
	inbox := len(l.stB.Paid.snap.NetInbox)
	l.stB.Paid.mu.Unlock()
	if vb := l.view(l.stB, 1); vb.State != netAwait || inbox != 1 || countEvents(l.stB.Pays, "net_refused", "") != 0 {
		t.Fatalf("during the outage: %+v inbox %d", vb, inbox)
	}
	v.down.Store(false)
	l.step()
	if vb, st := l.view(l.stB, 1), l.stB.Paid.Gate().Status(); vb.State != netSettled || st.Action != enforce.ActionFunded {
		t.Fatalf("after: %+v, gate %+v", vb, st)
	}
}

// TestNetHeadersLagKeepsProof: the payee's headers are behind the block
// of the payer's proof. That is no verdict: the proof waits in the inbox
// (the newest one kept), the gate stays funded while the lagging tip has
// not reached the deadline, and the period settles once the headers reach
// the block.
func TestNetHeadersLagKeepsProof(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	v := newHeaderView(nil)
	v.cap.Store(int64(l.netTip()))
	setChain(l.stB.Paid, func(c Chain) Chain { v.Chain = c; return v })
	l.next(900_000, 300_000)
	l.stB.Paid.mu.Lock()
	inbox := len(l.stB.Paid.snap.NetInbox)
	l.stB.Paid.mu.Unlock()
	if vb := l.view(l.stB, 1); vb.State != netAwait || inbox != 1 || countEvents(l.stB.Pays, "net_refused", "") != 0 {
		t.Fatalf("lagging: %+v inbox %d", vb, inbox)
	}
	if st := l.stB.Paid.Gate().Status(); st.Action != enforce.ActionFunded {
		t.Fatalf("gate: %+v", st)
	}
	v.cap.Store(-1)
	l.step()
	if vb := l.view(l.stB, 1); vb.State != netSettled {
		t.Fatalf("caught up: %+v", vb)
	}
}

// TestNetReorgReturnsAwait: the block holding the net transaction leaves
// the chain before it is buried. The payee returns the period to awaiting
// (its deadline restarted from the current tip) and tells the payer; the
// payer follows the transaction again and sends its new proof once it is
// mined again; both settle with it, and the payee's gate never lapses.
func TestNetReorgReturnsAwait(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseDrop })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays)
	l.next(900_000, 300_000)
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netMined || vb.State != netMined || !va.Acked || va.Height != vb.Height {
		t.Fatalf("setup: A %+v B %+v", va, vb)
	}
	id, _ := chainhash.NewHashFromHex(va.Txid)
	if err := l.chain.Reorg(1); err != nil {
		t.Fatal(err)
	}
	if err := l.chain.Evict(*id); err != nil {
		t.Fatal(err)
	}
	if err := l.chain.MineEmpty(1); err != nil {
		t.Fatal(err)
	}
	l.step()
	if countEvents(l.stB.Pays, "net_reorg", "") != 1 || countEvents(l.stA.Pays, "net_reorg", "") != 1 {
		t.Fatal("the reorg is not seen on both")
	}
	if vb := l.view(l.stB, 1); vb.State != netAwait {
		t.Fatalf("payee after the reorg: %+v", vb)
	}
	l.stB.Pays.mu.Lock()
	hp := l.stB.Pays.snap.NetTips[1]
	l.stB.Pays.mu.Unlock()
	if hp != l.netTip() {
		t.Fatalf("deadline base %d, tip %d", hp, l.netTip())
	}
	if _, err := l.chain.Mine(); err != nil { // the payer put it back
		t.Fatal(err)
	}
	l.mine(netBury)
	va2, vb2 := l.view(l.stA, 1), l.view(l.stB, 1)
	if va2.State != netSettled || vb2.State != netSettled || va2.Txid != va.Txid || vb2.Height != va.Height+1 || !va2.Acked {
		t.Fatalf("after: A %+v B %+v", va2, vb2)
	}
	for _, e := range l.stB.Paid.Events() {
		if e.Kind == "gate" && strings.Contains(e.Detail, "lapsed") {
			t.Fatalf("the gate lapsed: %s", e.Detail)
		}
	}
}

// TestNetUnackedLedgerGrows: a payee that never acknowledges. Mined periods
// are final on the payer once buried, so its open ledger stays small; the
// unacknowledged ones are sent again oldest first, at most netSendsPerStep
// a step, with backoff.
func TestNetUnackedLedgerGrows(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.stB.Paid.mu.Lock()
	l.stB.Paid.sendDrop = func(typ string) bool { return typ == channel.TypeNetAck }
	l.stB.Paid.mu.Unlock()
	var sent []uint64
	a := l.stA.Pays
	a.mu.Lock()
	a.sendTap = func(typ string, body []byte) bool {
		if typ == channel.TypeNetSettlement {
			if m, err := channel.DecodeNetSettlement(body); err == nil {
				sent = append(sent, m.Period)
			}
		}
		return false
	}
	a.mu.Unlock()
	const periods = 12
	for n := 1; n <= periods; n++ {
		l.next(900_000, 300_000)
		a.mu.Lock()
		open, done := len(a.snap.Net), len(a.snap.NetDone)
		a.mu.Unlock()
		if open > 1 || done > maxNetDone {
			t.Fatalf("after period %d: %d open, %d done", n, open, done)
		}
	}
	// Every backoff has run out: one step sends netSendsPerStep, oldest
	// first.
	l.clock.Set(l.clock.Now().Add(enforce.TermsOf(l.ab.c).CreditWindow()))
	a.mu.Lock()
	sent = nil
	a.mu.Unlock()
	if err := l.stA.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	got := append([]uint64(nil), sent...)
	a.mu.Unlock()
	if len(got) != netSendsPerStep || got[0] != 1 || got[netSendsPerStep-1] != netSendsPerStep {
		t.Fatalf("one step sent %v", got)
	}
	// At once again: the backoff holds them.
	a.mu.Lock()
	sent = nil
	a.mu.Unlock()
	if err := l.stA.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	again := len(sent)
	a.mu.Unlock()
	if again != periods-netSendsPerStep {
		t.Fatalf("the next step sent %d", again)
	}
}

// TestNetCaps: the payer's done list, the payee's inbox and the open
// ledger stay bounded whatever the peer does.
func TestNetCaps(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s := l.stA.Pays
	s.mu.Lock()
	for p := uint64(1); p <= 3*maxNetDone; p++ {
		s.netPutLocked(&netRec{Period: p, State: netNone, Payer: "none"})
	}
	done, open := len(s.snap.NetDone), len(s.snap.Net)
	s.mu.Unlock()
	if done != maxNetDone || open != 0 {
		t.Fatalf("done %d open %d", done, open)
	}
	q := l.stA.Paid
	q.mu.Lock()
	q.snap.NetNext = 1 << 20
	for p := uint64(1); p <= 2*maxNetInbox; p++ {
		body, _ := (&channel.NetSettlement{Period: p, Beef: []byte{1}}).Encode()
		q.onNetSettlementLocked(body)
	}
	inbox := len(q.snap.NetInbox)
	q.mu.Unlock()
	if inbox != maxNetInbox {
		t.Fatalf("inbox %d", inbox)
	}
	// The open ledger: past maxNetOpen periods not final, nothing more is
	// recorded.
	s.mu.Lock()
	s.snap.NetDone, s.snap.NetBase = nil, &netBase{Period: 0}
	for p := uint64(1); p <= maxNetOpen; p++ {
		s.snap.Net[p] = &netRec{Period: p, State: netAwait, Payer: "b"}
	}
	s.mu.Unlock()
	for _, st := range []*Station{l.stA.Pays, l.stA.Paid} {
		st.mu.Lock()
		st.netReconciled = func(n uint64) (uint64, [32]byte, [32]byte, bool) {
			return 5_000_000 * n, [32]byte{byte(n)}, [32]byte{byte(n)}, n <= 2*maxNetOpen
		}
		st.mu.Unlock()
	}
	l.stA.record()
	s.mu.Lock()
	open = len(s.snap.Net)
	s.mu.Unlock()
	if open != maxNetOpen || countEvents(s, "net_full", "") != 1 {
		t.Fatalf("open %d", open)
	}
}

// TestNetPlainCloseIgnored: a CLOSE without a final period on a net-settle
// half is ignored: the half closes with its own station's close.
func TestNetPlainCloseIgnored(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	a := l.stA.Pays
	a.mu.Lock()
	b, _ := (&channel.Close{Reason: "bye"}).Encode()
	_ = a.sendLocked(channel.TypeClose, b)
	a.mu.Unlock()
	l.quiesce()
	if l.stB.Paid.Info().Closed || countEvents(l.stB.Paid, "lane_refused", "without a final period") != 1 {
		t.Fatal("a plain CLOSE closed the half, or was not logged")
	}
	if st := l.stB.Paid.Gate().Status(); st.State == enforce.StateClosed {
		t.Fatalf("gate %+v", st)
	}
}

// TestNetContractEndWritesOffCarry: at the contract's last period a change
// carried below the minimum is written off by both sides, with or without
// a close, and no period past it is recorded.
func TestNetContractEndWritesOffCarry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, expires string
		close         bool
	}{
		{"aligned", "2026-09-28T00:03:00Z", false},
		{"unaligned", "2026-09-28T00:03:30Z", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = tc.expires })
			if got := lastPeriod(l.ab.c); got != 3 {
				t.Fatalf("last period %d", got)
			}
			l.next(900_000, 300_000) // A pays 600
			l.next(300_000, 0)       // +300 carried
			l.next(0, 0)             // the last period writes off the 300 carried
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
			if va.Sat != 0 || va.Payer != "none" || va.WrittenOff != 300 || vb.WrittenOff != 300 || va.Doc != vb.Doc || va.State != netNone || vb.State != netNone {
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
				if st := s.Paid.Gate().Status(); st.State != enforce.StateClosed {
					t.Fatalf("gate after the final period: %+v", st)
				}
			}
		})
	}
}

// TestNetGatePastEnd: once the final period has ended the payee's gate is
// closed for good, whatever follows.
func TestNetGatePastEnd(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:30Z" })
	l.next(900_000, 300_000)
	l.next(0, 0)
	terms := enforce.TermsOf(l.ab.c)
	for _, d := range []time.Duration{0, terms.CreditWindow(), 10 * terms.StaleHold()} {
		l.clock.Set(l.ab.c.End().Add(d))
		l.mine(1)
		for _, s := range []Sovereign{l.stA, l.stB} {
			if st := s.Paid.Gate().Status(); st.State != enforce.StateClosed {
				t.Fatalf("%s past the end: gate %+v", d, st)
			}
		}
	}
}

// TestNetCloseReasonText: an operator's words as the close reason do not
// keep the notice from the peer.
func TestNetCloseReasonText(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	if err := l.stA.AskClose("End of term, 2027"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5 && noticeOf(l.stB.Paid) == nil; i++ {
		l.step()
	}
	if noticeOf(l.stB.Paid) == nil {
		t.Fatal("the peer was never told of the close")
	}
}

// TestNetOneSidedClose: A closes; B adopts its notice; the final period's
// change, below the minimum, is written off by both sides; both close.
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
	l.next(200_000, 0) // +200, below the minimum: written off at the close
	l.step()
	va, vb := l.view(l.stA, 2), l.view(l.stB, 2)
	if va.Doc != vb.Doc || vb.WrittenOff != 200 || va.Sat != 0 || va.Payer != "none" || va.WrittenOff != 200 || va.Pos != 800 || va.State != netNone {
		t.Fatalf("final period: A %+v B %+v", va, vb)
	}
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through != 2 || !s.Pays.Info().Closed || !s.Paid.Info().Closed {
			t.Fatalf("through %d, closed %v %v", through, s.Pays.Info().Closed, s.Paid.Info().Closed)
		}
	}
}

// TestNetCloseWaitsForOwed: a close whose periods are all recorded does
// not close the paying half while one of them is owed and not yet built;
// once it is paid, the half closes.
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
	if l.view(l.stA, 2).State != netNone || l.view(l.stA, 1).State != netOwe {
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

// TestNetSimultaneousCloseAgrees: A closes in period 2 (a change below the
// minimum is under way, written off at the close); B's operator closes in period 3 after A's notice
// has arrived, before B's own step. B adopts the pending notice first,
// both make period 2 final with identical documents, and both close.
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
	l.meterBoth(2, 200_000, 0)
	l.clock.Set(end2.Add(3 * time.Second))
	for i := 0; i < 2; i++ {
		l.halvesOnly()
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
	if va := l.view(l.stA, 2); va.Sat != 0 || va.WrittenOff != 200 || va.State != netNone {
		t.Fatalf("period 2, its change written off: %+v", va)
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
// notices are lost until B has recorded period 2 with a change carried:
// B names period 3. A gives way a credit window after its own notice, and
// both close through period 3 with identical documents, the carry written
// off.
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
	if v := l.view(l.stA, 3); v.Sat != 0 || v.WrittenOff != 200 || v.State != netNone {
		t.Fatalf("period 3 writes off the carry: %+v", v)
	}
}

// setCloses sets a station's own close and the peer's notice (tests).
func setCloses(sv Sovereign, own *netClose, heard *netClose) {
	sv.Pays.mu.Lock()
	sv.Pays.snap.NetClose = own
	sv.Pays.mu.Unlock()
	sv.Paid.mu.Lock()
	sv.Paid.snap.NetCloseNotice = heard
	sv.Paid.mu.Unlock()
}

func closePeriod(sv Sovereign) uint64 {
	sv.Pays.mu.Lock()
	defer sv.Pays.mu.Unlock()
	if cl := sv.Pays.snap.NetClose; cl != nil {
		return cl.Period
	}
	return 0
}

// TestNetCloseLaterNoticeWaits: a peer's notice naming a later final
// period is adopted only once this station's own notice has had a credit
// window to reach the peer.
func TestNetCloseLaterNoticeWaits(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	now := l.clock.Now()
	setCloses(l.stA, &netClose{At: now.Format(time.RFC3339Nano), Reason: "x", Period: 2}, &netClose{Period: 3, Reason: "y"})
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	l.clock.Set(now.Add(cw - time.Second))
	l.stA.adoptClose()
	if p := closePeriod(l.stA); p != 2 {
		t.Fatalf("adopted the later notice within the credit window: %d", p)
	}
	l.clock.Set(now.Add(cw + time.Second))
	l.stA.adoptClose()
	if p := closePeriod(l.stA); p != 3 {
		t.Fatalf("after the credit window: %d", p)
	}
}

// TestNetCloseRecordedFinalNotMovable: a final period already recorded
// paying a change below the minimum (as only a final period does) does
// not give way to a peer's later one.
func TestNetCloseRecordedFinalNotMovable(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s := l.stA.Pays
	s.mu.Lock()
	s.snap.NetBase = &netBase{Period: 1}
	s.snap.Net = map[uint64]*netRec{2: {Period: 2, Sat: 200, State: netOwe, Payer: "a", Self: true}}
	s.mu.Unlock()
	long := l.clock.Now().Add(-time.Hour)
	setCloses(l.stA, &netClose{At: long.Format(time.RFC3339Nano), Reason: "x", Period: 2}, &netClose{Period: 3, Reason: "y"})
	l.stA.adoptClose()
	if p := closePeriod(l.stA); p != 2 || countEvents(s, "net_close_refused", "recorded here as final") != 1 {
		t.Fatalf("a recorded final period gave way: %d", p)
	}
	// One that carried nothing gives way.
	s.mu.Lock()
	s.snap.Net[2].Sat = 0
	s.mu.Unlock()
	l.stA.adoptClose()
	if p := closePeriod(l.stA); p != 3 {
		t.Fatalf("an unchanged final period did not give way: %d", p)
	}
}

// TestNetCloseSilentPeerTerminates: the peer's station never answers the
// close notice (its sovereign step is down; its halves still reconcile).
// This station records its final period two credit windows after setting
// it, not before, and closes.
func TestNetCloseSilentPeerTerminates(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	_, end1, _ := summary.PeriodBounds(l.ab.c, 1)
	l.clock.Set(end1.Add(-30 * time.Second))
	at := l.clock.Now()
	if err := l.stA.Close(l.ctx, "link_end"); err != nil {
		t.Fatal(err)
	}
	l.period++
	l.meterBoth(1, 900_000, 300_000)
	stepA := func() {
		for i := 0; i < 2; i++ {
			l.halvesOnly()
			if err := l.stA.Step(l.ctx); err != nil {
				t.Fatal(err)
			}
			l.quiesce()
		}
	}
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	l.clock.Set(at.Add(2*cw - time.Second))
	stepA()
	if len(l.stA.Ledger()) != 0 || l.stA.Pays.Info().Closed {
		t.Fatalf("recorded before two credit windows: %+v", l.stA.Ledger())
	}
	l.clock.Set(at.Add(2*cw + time.Second))
	stepA()
	if through, _ := l.stA.NetThrough(); through != 1 || !l.stA.Pays.Info().Closed {
		t.Fatalf("not closed: through %d %+v", through, l.stA.Ledger())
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

// TestNetLostAckReacked: the payee's NET_ACK is lost. The payer sends the
// proof again and the payee acknowledges it again.
func TestNetLostAckReacked(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	if va := l.view(l.stA, 1); va.State != netSettled || !va.Acked {
		t.Fatalf("setup: %+v", va)
	}
	a := l.stA.Pays
	a.mu.Lock()
	a.netRecAtLocked(1).Acked = false // the ack was lost
	delete(a.netBackoff, 1)
	a.mu.Unlock()
	l.step()
	if va := l.view(l.stA, 1); !va.Acked || countEvents(a, "net_acked", "") != 2 {
		t.Fatalf("not acknowledged again: %+v", va)
	}
}

// TestNetLostMessageResent: the payer's NET_SETTLEMENT is lost. The payer
// sends it again with backoff until the payee acknowledges it; the payee
// settles and its gate stays funded.
func TestNetLostMessageResent(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var drop atomic.Bool
	drop.Store(true)
	a := l.stA.Pays
	a.mu.Lock()
	a.sendDrop = func(typ string) bool { return drop.Load() && typ == channel.TypeNetSettlement }
	a.mu.Unlock()
	l.next(900_000, 300_000)
	if va, vb := l.view(l.stA, 1), l.view(l.stB, 1); va.State != netSettled || va.Acked || vb.State != netAwait {
		t.Fatalf("setup: A %+v B %+v", va, vb)
	}
	drop.Store(false)
	window := enforce.TermsOf(l.ab.c).CreditWindow()
	l.clock.Set(l.clock.Now().Add(window / 2))
	l.step()
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netSettled || !va.Acked || vb.State != netSettled || va.Txid != vb.Txid || l.stB.Paid.Gate().Status().Action != enforce.ActionFunded {
		t.Fatalf("A %+v, B %+v", va, vb)
	}
}

// TestNetAckAfterSave: the payee acknowledges a period only once the
// ledger holding it as paid is on file, and the proof stays in the inbox
// until then; an ack naming another transaction is refused.
func TestNetAckAfterSave(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	b := l.stB.Pays
	b.mu.Lock()
	path := b.cfg.StatePath
	b.cfg.StatePath = filepath.Join(t.TempDir(), "missing", "b.json")
	b.mu.Unlock()
	l.next(900_000, 300_000)
	if va := l.view(l.stA, 1); va.State != netSettled || va.Acked {
		t.Fatalf("acknowledged with the payee's state failing to save: %+v", va)
	}
	l.stB.Paid.mu.Lock()
	inbox := len(l.stB.Paid.snap.NetInbox)
	l.stB.Paid.mu.Unlock()
	if inbox != 1 {
		t.Fatalf("the inbox forgot the proof before the ledger was saved: %d", inbox)
	}
	q := l.stB.Paid
	q.mu.Lock()
	ack, _ := (&channel.NetAck{Period: 1, Txid: chainhash.Hash{1}}).Encode()
	_ = q.sendLocked(channel.TypeNetAck, ack)
	q.mu.Unlock()
	l.quiesce()
	if va := l.view(l.stA, 1); va.Acked || countEvents(l.stA.Pays, "net_ack_refused", "") != 1 {
		t.Fatalf("an ack for another transaction: %+v", va)
	}
	b.mu.Lock()
	b.cfg.StatePath = path
	b.mu.Unlock()
	l.step()
	va := l.view(l.stA, 1)
	if !va.Acked {
		t.Fatalf("not acknowledged after the save: %+v", va)
	}
	sf, err := readState(path)
	if err != nil {
		t.Fatal(err)
	}
	var onFile *netRec
	for _, r := range sf.Snap.NetDone {
		if r.Period == 1 {
			onFile = r
		}
	}
	if r := sf.Snap.Net[1]; r != nil {
		onFile = r
	}
	if onFile == nil || onFile.Txid != va.Txid || (onFile.State != netMined && onFile.State != netSettled) {
		t.Fatalf("the payee's file: %+v", onFile)
	}
}

// TestNetInboxBound: a NET_SETTLEMENT far past the ledger's next period is
// refused; one within reach is kept.
func TestNetInboxBound(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.step()
	q := l.stB.Paid
	q.mu.Lock()
	next := q.snap.NetNext
	q.mu.Unlock()
	limit := max(next, 1) + l.ab.c.Settlement.LookaheadPeriods + netInboxAhead
	for _, p := range []uint64{limit, limit + 1, 1 << 20} {
		l.sendNet(p, []byte{1, 2, 3})
	}
	q.mu.Lock()
	_, kept := q.snap.NetInbox[netInboxKey(limit, "-")]
	n := len(q.snap.NetInbox)
	q.mu.Unlock()
	if next != 1 || !kept || n != 1 {
		t.Fatalf("next %d; inbox: period %d kept %v, %d held", next, limit, kept, n)
	}
}

// TestNetMinimumCarry: a period whose net change is below
// minimum_settlement_sat pays nothing and carries the change; a later
// period pays it once the change carried reaches the minimum.
func TestNetMinimumCarry(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if minSat := l.ab.c.Pricing.MinimumSettlementSat; minSat != 546 {
		t.Fatalf("minimum %d", minSat)
	}
	l.next(900_000, 300_000) // A pays 600
	l.next(300_000, 0)       // +300: carried
	l.next(300_000, 0)       // +300: 600 carried, paid
	l.next(0, 100_000)       // -100: carried
	want := []struct {
		who string
		sat uint64
	}{{"A", 600}, {"none", 0}, {"A", 600}, {"none", 0}}
	for n := uint64(1); n <= 4; n++ {
		va, vb := l.view(l.stA, n), l.view(l.stB, n)
		if va.Doc != vb.Doc || l.payerOf(va) != want[n-1].who || va.Sat != want[n-1].sat {
			t.Fatalf("period %d: %+v %+v", n, va, vb)
		}
	}
	through, pos := l.stA.NetThrough()
	if !l.stA.SideA() {
		pos = -pos
	}
	if through != 4 || pos != 1100 {
		t.Fatalf("through %d, position %d", through, pos)
	}
}

// TestNetClosePaysPending: a close before the period holding it is
// reconciled waits for that final period, pays its change, and only then
// closes. A closed paying half still sends its
// proof until the peer acknowledges it.
func TestNetClosePaysPending(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000) // A pays 600
	l.period++
	l.meterBoth(2, 700_000, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(-30 * time.Second))
	for _, s := range []Sovereign{l.stA, l.stB} {
		if err := s.Close(l.ctx, "link_end"); err != nil {
			t.Fatal(err)
		}
		if closing, final := s.Closing(); !closing || final != 2 {
			t.Fatalf("closing %v through %d", closing, final)
		}
	}
	l.step()
	if l.stA.Pays.Info().Closed {
		t.Fatal("closed before the final period was paid")
	}
	b := l.stB.Pays
	b.mu.Lock()
	path := b.cfg.StatePath
	b.cfg.StatePath = filepath.Join(t.TempDir(), "missing", "b.json")
	b.mu.Unlock()
	l.clock.Set(end.Add(3 * time.Second))
	l.step()
	va := l.view(l.stA, 2)
	if !l.stA.Pays.Info().Closed || va.Sat != 700 || l.payerOf(va) != "A" || va.Acked {
		t.Fatalf("A after the final period: closed %v, %+v", l.stA.Pays.Info().Closed, va)
	}
	b.mu.Lock()
	b.cfg.StatePath = path
	b.mu.Unlock()
	l.clock.Set(l.clock.Now().Add(enforce.TermsOf(l.ab.c).CreditWindow() / 2))
	l.step()
	va, vb := l.view(l.stA, 2), l.view(l.stB, 2)
	if !va.Acked || va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("after close: A %+v B %+v", va, vb)
	}
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through != 2 || !s.Pays.Info().Closed || !s.Paid.Info().Closed {
			t.Fatalf("through %d, closed %v %v", through, s.Pays.Info().Closed, s.Paid.Info().Closed)
		}
		// Its payments are not settlements of the channel: the audit has
		// nothing to check, and does not call the channel unpaid.
		for _, st := range []*Station{s.Pays, s.Paid} {
			rep, err := Audit(l.ctx, AuditConfig{StatePath: st.cfg.StatePath, Schedules: st.cfg.Schedules, Chain: st.cfg.Chain})
			if err != nil || rep.FloorSat == 0 && s == l.stA && st == s.Pays || !rep.Empty() {
				t.Fatalf("audit of a net-settle half: %+v %v", rep, err)
			}
		}
	}
	l2 := newNetLink(t, nil)
	if err := l2.stA.Pays.Close(l2.ctx, "direct"); !errors.Is(err, ErrNotYet) {
		t.Fatalf("a direct close: %v", err)
	}
}

// TestSovereignCheckTerms: Check refuses two halves that do not share the
// period terms.
func TestSovereignCheckTerms(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	for name, f := range map[string]func(c *contract.Contract){
		"interval":      func(c *contract.Contract) { c.Settlement.IntervalSec = 120 },
		"start":         func(c *contract.Contract) { c.EffectiveFrom = "2026-09-28T00:00:30Z" },
		"end":           func(c *contract.Contract) { c.ExpiresAt = "2026-10-29T00:00:00Z" },
		"lookahead":     func(c *contract.Contract) { c.Settlement.LookaheadPeriods = 2 },
		"stale":         func(c *contract.Contract) { c.Enforcement.StaleWindows = 2 },
		"settle blocks": func(c *contract.Contract) { c.Enforcement.SettleBlocks = 9 },
		"depth":         func(c *contract.Contract) { c.Settlement.ConfirmationDepth = 2 },
		"minimum":       func(c *contract.Contract) { c.Pricing.MinimumSettlementSat = 1000 },
		"discipline":    func(c *contract.Contract) { c.Arrangement.Discipline = contract.DisciplinePrepay },
	} {
		q := l.stA.Paid
		q.mu.Lock()
		orig := q.c
		cp := *orig
		f(&cp)
		q.c = &cp
		q.mu.Unlock()
		err := l.stA.Check()
		q.mu.Lock()
		q.c = orig
		q.mu.Unlock()
		if !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := l.stA.Check(); err != nil {
		t.Fatal(err)
	}
}

// TestNetSettleNeedsSovereign: a station not declared to run the sovereign
// net step refuses a net-settle contract, payer and payee alike.
func TestNetSettleNeedsSovereign(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	for _, st := range []*Station{l.ab.payer, l.ab.payee(t)} {
		cfg := st.cfg
		cfg.NetSettle, cfg.StatePath = false, ""
		if _, err := newStation(cfg, st.Contract()); !errors.Is(err, ErrConfig) || !errors.Is(err, ErrNetSettleDaemon) {
			t.Fatalf("%s: %v", st.role, err)
		}
	}
}

// netLag meters lag periods on the halves while the sovereign steps are
// down.
func (l *netLink) netLag(lag int) {
	for i := 0; i < lag; i++ {
		l.period++
		l.meterBoth(l.period, 1000, 0)
		_, end, _ := summary.PeriodBounds(l.ab.c, l.period)
		l.clock.Set(end.Add(3 * time.Second))
		l.halvesOnly()
	}
}

// TestNetLagRecovers: the sovereign steps are down for many periods while
// the halves reconcile; the reconciled results the ledger needs are kept,
// and the ledger catches up in one step.
func TestNetLagRecovers(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	const lag = 36
	l.netLag(lag)
	for _, st := range []*Station{l.ab.payer, l.ab.payee(t), l.ba.payer, l.ba.payee(t)} {
		if _, _, _, ok := st.reconciledAt(1); !ok {
			t.Fatalf("%s: period 1 pruned while the ledger still needs it", st.role)
		}
	}
	l.step()
	for _, s := range []Sovereign{l.stA, l.stB} {
		if through, _ := s.NetThrough(); through != lag {
			t.Fatalf("after the lag: through %d, want %d", through, lag)
		}
	}
	l.next(1000, 0)
	if _, _, _, ok := l.ab.payer.reconciledAt(1); ok {
		t.Fatal("period 1 kept after the ledger recorded it")
	}
}

// TestNetRestoreMidLedger: a payer restarted with a lagging ledger keeps
// the reconciled periods its ledger still needs, and after a second
// restart only those.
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
	l.netLag(lag)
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
