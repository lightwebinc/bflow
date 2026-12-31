package station

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// holdSubmit takes the first net transaction while on, and every later
// one that spends its coin, and puts none on the chain: the network
// accepted it and it is never mined (until the test submits it itself).
type holdSubmit struct {
	Chain
	on   *atomic.Bool
	mu   *sync.Mutex
	held *[][]byte
	coin *string
}

func (c holdSubmit) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil || len(tx.Inputs) == 0 {
		return c.Chain.Submit(ctx, raw)
	}
	in := tx.Inputs[0]
	op := in.SourceTXID.String() + ":" + strconv.FormatUint(uint64(in.SourceTxOutIndex), 10)
	c.mu.Lock()
	defer c.mu.Unlock()
	if *c.coin == "" && c.on.Load() {
		*c.coin = op
	}
	if op != *c.coin {
		return c.Chain.Submit(ctx, raw)
	}
	*c.held = append(*c.held, raw)
	return *tx.TxID(), nil
}

// TestNetRepayCreditsLateMine: A's first net transaction is accepted and
// never mined. Past settle_blocks blocks A pays the period again from a
// fresh coin (try 2, its own key), which mines and pays the period. Then
// the first try mines late: B credits it once final and says so (NET_ACK
// credit_sat), and A's next payment pays net_sat less that credit (at
// least 1 sat), which B checks against its own credit.
func TestNetRepayCreditsLateMine(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	var mu sync.Mutex
	var held [][]byte
	var coin string
	setChain(l.stA.Pays, func(c Chain) Chain { return holdSubmit{c, &on, &mu, &held, &coin} })
	l.next(900_000, 300_000) // A pays 600; try 1 is held
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.Try != 2 || vb.Try != 2 || va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid || va.Sat != 600 {
		t.Fatalf("re-paid: A %+v B %+v", va, vb)
	}
	if countEvents(l.stA.Pays, "net_repay", "try 2") != 1 {
		t.Fatal("re-pay not logged")
	}
	if tx := l.mined(va.Txid); tx.Outputs[0].Satoshis != 600 {
		t.Fatalf("try 2 pays %d", tx.Outputs[0].Satoshis)
	}
	// The first try mines late.
	mu.Lock()
	if len(held) == 0 {
		mu.Unlock()
		t.Fatal("no first try held")
	}
	first, err := transaction.NewTransactionFromBytes(held[0])
	mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.chain.Submit(first); err != nil {
		t.Fatal(err)
	}
	l.mine(1)
	l.mine(netBury)
	l.step()
	credit := func(s *Station) (own, peer uint64) {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.snap.NetCreditOwn, s.snap.NetCreditPeer
	}
	if own, _ := credit(l.stA.Pays); own != 600 {
		t.Fatalf("A's credit at B: %d", own)
	}
	if _, peer := credit(l.stB.Pays); peer != 600 {
		t.Fatalf("B's credit of A: %d", peer)
	}
	if countEvents(l.stB.Pays, "net_credit", "is credit of the peer: 600 sat") != 1 || countEvents(l.stA.Pays, "net_credit", "with 600 sat") != 1 {
		t.Fatal("credit not logged once on each side")
	}
	// The next period A pays uses the credit: output 0 pays 1 sat.
	l.next(900_000, 300_000)
	l.mine(netBury)
	va, vb = l.view(l.stA, 2), l.view(l.stB, 2)
	if va.Sat != 600 || va.Used != 599 || vb.Used != 599 || va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("credit used: A %+v B %+v", va, vb)
	}
	if tx := l.mined(va.Txid); tx.Outputs[0].Satoshis != 1 {
		t.Fatalf("period 2 pays %d at output 0", tx.Outputs[0].Satoshis)
	}
	if own, _ := credit(l.stA.Pays); own != 1 {
		t.Fatalf("A's credit left: %d", own)
	}
	if _, peer := credit(l.stB.Pays); peer != 1 {
		t.Fatalf("B's credit of A left: %d", peer)
	}
}

// TestNetRepayEndsEarlierTry: once try 2 pays the period and the period is
// final, A spends try 1's coin back to its wallet in a transaction that
// pays no try key. Buried, it ends the try: the try is no longer watched,
// and its held version can no longer mine.
func TestNetRepayEndsEarlierTry(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	var mu sync.Mutex
	var held [][]byte
	var coin string
	setChain(l.stA.Pays, func(c Chain) Chain { return holdSubmit{c, &on, &mu, &held, &coin} })
	l.next(900_000, 300_000) // A pays 600; try 1 is held
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	// From here the chain takes what spends try 1's coin.
	mu.Lock()
	coin = "none"
	mu.Unlock()
	l.mine(netBury)
	if va := l.view(l.stA, 1); va.Try != 2 || va.State != netSettled {
		t.Fatalf("re-paid: %+v", va)
	}
	for i := 0; i < 20 && countEvents(l.stA.Pays, "net_try_ended", "try 1") == 0; i++ {
		l.mine(1)
	}
	if countEvents(l.stA.Pays, "net_try_end", "try 1 is ended by") != 1 || countEvents(l.stA.Pays, "net_try_ended", "try 1") != 1 {
		t.Fatal("try 1 not ended")
	}
	s := l.stA.Pays
	s.mu.Lock()
	for _, x := range s.snap.NetLate {
		if x.Period == 1 {
			s.mu.Unlock()
			t.Fatalf("try %d of period 1 still watched", x.Try)
		}
	}
	s.mu.Unlock()
	mu.Lock()
	first, err := transaction.NewTransactionFromBytes(held[0])
	mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.chain.Submit(first); err == nil {
		t.Fatal("the ended try was taken by the chain")
	}
}

// TestNetSettleCollectsBeforeExpiry: under net-settle a period's dispute
// window opens when a net transaction of it or a later period reaches the
// confirmation depth (spec 4.6), so a long contract collects its early
// periods long before expires_at, and both halves collect the same.
func TestNetSettleCollectsBeforeExpiry(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.DisputeWindowSec = 60 })
	for i := 0; i < collectKeepRecent+4; i++ {
		l.next(900_000, 300_000)
	}
	l.mine(netBury + int(DefaultReorgMargin))
	l.clock.Set(l.clock.Now().Add(2 * time.Minute))
	l.step()
	p, q := l.stA.Pays, l.stA.Paid
	if !l.clock.Now().Before(p.Contract().End()) {
		t.Fatal("the test runs past expires_at")
	}
	through, err := p.Collect(l.ctx)
	if err != nil || through == 0 {
		t.Fatalf("payer half collected through %d before expires_at: %v", through, err)
	}
	p.mu.Lock()
	at := len(p.snap.NetSettledAt)
	p.mu.Unlock()
	if at == 0 {
		t.Fatal("no net transaction recorded at depth")
	}
	l.step()
	if got, err := q.Collect(l.ctx); err != nil || got != through {
		t.Fatalf("paid half collected through %d, payer half %d: %v", got, through, err)
	}
}
