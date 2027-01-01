package station

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// dryWallet hands over left more coins, then none.
type dryWallet struct {
	Wallet
	left *atomic.Int32
}

func (w dryWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	if w.left.Add(-1) < 0 {
		return nil, nil, errors.New("the wallet is dry")
	}
	return w.Wallet.Inputs(ctx, sats)
}

// setWallet wraps st's wallet.
func setWallet(st *Station, wrap func(Wallet) Wallet) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.cfg.Wallet = wrap(st.cfg.Wallet)
}

// holdFirstTry makes A's first net transaction of the next period accepted
// and never mined; it returns the held transactions.
func holdFirstTry(l *netLink) func() [][]byte {
	var on atomic.Bool
	on.Store(true)
	var mu sync.Mutex
	var held [][]byte
	var coin string
	setChain(l.stA.Pays, func(c Chain) Chain { return holdSubmit{c, &on, &mu, &held, &coin} })
	return func() [][]byte {
		mu.Lock()
		defer mu.Unlock()
		return append([][]byte(nil), held...)
	}
}

// submitHeld puts the first held transaction on the chain.
func submitHeld(t *testing.T, l *netLink, held [][]byte) *transaction.Transaction {
	t.Helper()
	if len(held) == 0 {
		t.Fatal("no try held")
	}
	tx, err := transaction.NewTransactionFromBytes(held[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.chain.Submit(tx); err != nil {
		t.Fatal(err)
	}
	return tx
}

func netCredits(s *Station) (own, peer, total uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snap.NetCreditOwn, s.snap.NetCreditPeer, s.snap.NetCreditTotal
}

// TestNetCreditOncePerTry: a try is credited once. After try 1 of a period
// mined late and was credited, the payer mines a further version of try 1
// (a dust payment to the same key with the period's payload) and proves
// it: the payee refuses it as credit (try 1 is credited already), and the
// proof of the credited try is answered with the same credit again, which
// the payer does not count twice.
func TestNetCreditOncePerTry(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	held := holdFirstTry(l)
	l.next(900_000, 300_000)
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	first := submitHeld(t, l, held())
	l.mine(1)
	l.mine(netBury)
	l.step()
	if own, peer, _ := netCredits(l.stA.Pays); own != 600 {
		t.Fatalf("A's credit at B %d", own)
	} else if _, peer2, _ := netCredits(l.stB.Pays); peer2 != 600 || peer != 0 {
		t.Fatalf("B's credit of A %d", peer2)
	}
	// A dust version of try 1, mined and proven.
	dust := l.forgeNet(func(p *settle.NetParams) { p.NetSat = 1 })
	beef := l.mineBEEF(dust)
	l.mine(netBury)
	l.sendNet(1, beef)
	l.step()
	l.step()
	if _, peer, total := netCredits(l.stB.Pays); peer != 600 || total != 600 {
		t.Fatalf("B credits a second version of try 1: open %d total %d", peer, total)
	}
	if countEvents(l.stB.Pays, "net_refused", "credited already") == 0 {
		t.Fatal("the second version of try 1 not refused as credited already")
	}
	// The credited try proven again: the same credit, counted once.
	firstBEEF, err := l.chain.AtomicBEEF(*first.TxID())
	if err != nil {
		t.Fatal(err)
	}
	l.sendNet(1, firstBEEF)
	l.step()
	l.step()
	if own, _, _ := netCredits(l.stA.Pays); own != 600 {
		t.Fatalf("A counts a repeated credit: %d", own)
	}
	l.stB.Pays.mu.Lock()
	n := len(l.stB.Pays.snap.NetCredited)
	l.stB.Pays.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d credits on file", n)
	}
}

// TestNetRepayKeepsEarlierTry: try 1 is accepted and never mined; at the
// re-pay deadline the wallet has no further coin, so try 2 is never built.
// Try 1 stays with the chain: put out again every step, and never given
// up unsettled past the give-up bound while the chain holds it. When it
// mines it pays the period on both sides.
func TestNetRepayKeepsEarlierTry(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:01:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	held := holdFirstTry(l)
	var left atomic.Int32
	left.Store(1) // try 1's coin only
	setWallet(l.stA.Pays, func(w Wallet) Wallet { return dryWallet{w, &left} })
	l.next(900_000, 300_000)
	if len(held()) == 0 {
		t.Fatal("try 1 not held")
	}
	for i := 0; i < payerGive(l.ab.c)+int(contract.SettleBlocksOf(l.ab.c))*2+4; i++ {
		l.mine(1)
	}
	r := netRecOf(t, l.stA, 1)
	if r.State == netUnsettled || tryOf(r.Try) != 2 || countEvents(l.stA.Pays, "wallet_coin", "") != 1 {
		t.Fatalf("try 1 held by the chain was given up: %+v", r)
	}
	if countEvents(l.stA.Pays, "net_repay", "try 2") != 1 {
		t.Fatal("no re-pay")
	}
	submitHeld(t, l, held())
	l.mine(1)
	l.mine(netBury)
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid || vb.Try != 1 {
		t.Fatalf("try 1 mined late: A %+v B %+v", va, vb)
	}
}

// TestNetReorgRestartsRepayDeadline: try 1 mines, then, settle_blocks
// blocks later and before it is final, a reorganization takes its block
// away. The re-pay deadline restarts from the tip at which it left the
// chain, so no second coin is taken at the next step.
func TestNetReorgRestartsRepayDeadline(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.SettleBlocks = 2 })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays, l.stB.Pays)
	l.next(900_000, 300_000)
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	va := l.view(l.stA, 1)
	if va.State != netMined {
		t.Fatalf("mined: %+v", va)
	}
	if err := l.chain.MineEmpty(2); err != nil {
		t.Fatal(err)
	}
	if err := l.chain.Reorg(3); err != nil {
		t.Fatal(err)
	}
	if id, err := chainhash.NewHashFromHex(va.Txid); err != nil || l.chain.Evict(*id) != nil {
		t.Fatal("evict")
	}
	if err := l.chain.MineEmpty(5); err != nil {
		t.Fatal(err)
	}
	l.step()
	if countEvents(l.stA.Pays, "net_reorg", "") == 0 {
		t.Fatal("no reorganization seen")
	}
	if countEvents(l.stA.Pays, "net_repay", "") != 0 {
		t.Fatalf("a re-pay at once after the reorganization: %+v", netRecOf(t, l.stA, 1))
	}
}

// TestNetVersion4OnePayment: under a version 4 contract the re-pay, the
// credit and the write-off are off. A try the chain holds and never mines
// is never paid again from another coin, a NET_SETTLEMENT paying another
// try's key is refused, and the final period's change below the minimum
// is carried, not written off.
func TestNetVersion4OnePayment(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, netV4)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	if pagedContract(l.ab.c) || netTriesOf(l.ab.c) != 1 {
		t.Fatal("version 4 is paged")
	}
	held := holdFirstTry(l)
	l.next(900_000, 300_000)
	for i := 0; i < int(contract.SettleBlocksOf(l.ab.c))*3+2; i++ {
		l.mine(1)
	}
	if countEvents(l.stA.Pays, "net_repay", "") != 0 || countEvents(l.stA.Pays, "wallet_coin", "") != 1 {
		t.Fatalf("version 4 re-paid: %+v", netRecOf(t, l.stA, 1))
	}
	// Try 2's key is no payment under version 4.
	tx2 := l.forgeNet(func(p *settle.NetParams) { p.Try = 2 })
	l.sendNet(1, l.mineBEEF(tx2))
	l.mine(netBury)
	if v := l.view(l.stB, 1); v.State == netSettled || v.State == netMined {
		t.Fatalf("version 4 took try 2's key: %+v", v)
	}
	submitHeld(t, l, held())
	l.mine(1)
	l.mine(netBury)
	if v := l.view(l.stB, 1); v.State != netSettled || v.Try != 1 {
		t.Fatalf("try 1: %+v", v)
	}
}

// TestPeerPagesSetAside: a page under a version 3 contract, and on a
// version 5 contract a page whose body differs from the copy held, set the
// peer's summary of the period aside for good (held as if none was sent);
// an identical repeat changes nothing.
func TestPeerPagesSetAside(t *testing.T) {
	t.Parallel()
	for _, v5 := range []bool{false, true} {
		r := newRig(t, func(c *contract.Contract) {
			*c = *summary.ExampleContract("aside "+t.Name(), contract.SchemaFlow5V1, []string{netLinkID}, []string{contract.DirEgress})
			if v5 {
				c.Enforcement.StaleWindows = 1
				netV5(c)
			}
		})
		r.start()
		q := r.payee()
		_, end, _ := summary.PeriodBounds(r.payer.Contract(), 1)
		r.clock.Set(end.Add(3 * time.Second))
		rd := flowsReading(r.payer.Contract(), netLinkID, 1, summary.MaxMeterLeaves+1, 1000)
		var leaves []leaf.Leaf
		for _, sm := range rd.Leaves {
			leaves = append(leaves, sm.Leaf)
		}
		whole, err := summary.BuildMeterSummary(r.payer.Contract(), 1, leaves)
		if err != nil {
			t.Fatal(err)
		}
		pages := whole.Paginate()
		send := func(m *summary.MeterSummary) {
			body, err := m.Encode()
			if err != nil {
				t.Fatal(err)
			}
			r.payer.mu.Lock()
			r.payer.snap.OutSeq++
			env, err := lane.Seal(lane.DeriverSigner{D: r.payer.cfg.Deriver}, r.payer.ch, lane.TypeMeterSummary, r.payer.snap.OutSeq, r.clock.Now(), body)
			r.payer.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := env.Encode()
			q.mu.Lock()
			q.onPeerSummaryLocked(context.Background(), env, raw)
			q.mu.Unlock()
		}
		held := func() string {
			q.mu.Lock()
			defer q.mu.Unlock()
			return string(q.snap.Peer[1])
		}
		// A page of a period that has not ended (past the freshness
		// window) is dropped, not held.
		if v5 {
			n := uint64(2)
			for ; n < 60; n++ {
				if _, e, _ := summary.PeriodBounds(r.payer.Contract(), n); e.After(r.clock.Now().Add(q.freshnessFor(lane.TypeMeterSummary) + time.Second)) {
					break
				}
			}
			ps, pe, _ := summary.PeriodBounds(r.payer.Contract(), n)
			early := *pages[0]
			early.Seq, early.PeriodStart, early.PeriodEnd = n, canon.FormatTime(ps), canon.FormatTime(pe)
			send(&early)
			q.mu.Lock()
			_, held2 := q.snap.Peer[n]
			q.mu.Unlock()
			if held2 || countEvents(q, "lane_refused", "which has not ended") != 1 {
				t.Fatalf("a page of period %d, not ended, is held", n)
			}
		}
		send(pages[0])
		if !v5 {
			if held() != "null" {
				t.Fatalf("version 3 holds a page: %.40s", held())
			}
			continue
		}
		send(pages[0]) // an identical repeat
		if held() != "" {
			t.Fatalf("held before all pages: %.40s", held())
		}
		send(pages[1])
		if h := held(); h == "" || h == "null" {
			t.Fatalf("the whole summary is not held: %.40s", h)
		}
		send(pages[1]) // an identical repeat after the whole
		if h := held(); h == "null" {
			t.Fatal("an identical repeat set it aside")
		}
		changed := *pages[1]
		changed.Leaves = append(changed.Leaves[:0:0], pages[1].Leaves...)
		changed.Leaves[0] = pages[0].Leaves[0]
		send(&changed)
		if h := held(); h != "null" {
			t.Fatalf("a changed page did not set the period aside: %.40s", h)
		}
		send(pages[1]) // a clean resend restores nothing
		if h := held(); h != "null" {
			t.Fatal("set-aside is not final")
		}
	}
}

// TestNetCreditReturnedAfterFinal: credit still open once the final
// period is final is returned on chain. Try 1 of period 1 mines after try
// 2 paid it: B credits A 600 sat. Period 2, the last, nets to zero, so
// nothing uses the credit. Once it is final B states what it owes
// (NET_CREDIT_OWED, held by A as evidence) and returns the 600 sat to A's
// "net-return 1" key; once mined to depth A verifies it on its own chain.
// Both ledgers end with nothing open, and Info shows it.
func TestNetCreditReturnedAfterFinal(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	held := holdFirstTry(l)
	l.next(900_000, 300_000)
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	submitHeld(t, l, held())
	l.mine(1)
	l.mine(netBury)
	if own, _, _ := netCredits(l.stA.Pays); own != 600 {
		t.Fatalf("A's credit at B %d", own)
	}
	l.next(300_000, 300_000) // nets to zero
	for i := 0; i < 12; i++ {
		l.mine(1)
	}
	ia, ib := l.stA.Pays.Info(), l.stB.Pays.Info()
	if ia.NetCreditOpen != 0 || ia.NetCreditReturned != 600 || ib.NetCreditOwed != 0 || ib.NetCreditReturnedPeer != 600 {
		t.Fatalf("credit after the final period: A %+v B %+v", ia, ib)
	}
	l.stB.Pays.mu.Lock()
	rets := append([]netReturn(nil), l.stB.Pays.snap.NetReturns...)
	l.stB.Pays.mu.Unlock()
	if len(rets) != 1 || !rets[0].Announced || rets[0].Sat != 600 {
		t.Fatalf("returns %+v", rets)
	}
	tx := l.mined(rets[0].Txid)
	pub, err := keys.NetReturnKey(l.stA.Pays.cfg.Deriver, l.stA.Pays.peer, l.stA.Pays.ch, 1)
	if err != nil {
		t.Fatal(err)
	}
	lock, _ := settle.P2PKH(pub)
	if tx.Outputs[0].Satoshis != 600 || !tx.Outputs[0].LockingScript.Equals(lock) {
		t.Fatalf("the return pays %d to another key", tx.Outputs[0].Satoshis)
	}
	l.stA.Pays.mu.Lock()
	stmt := len(l.stA.Pays.snap.NetStatement)
	l.stA.Pays.mu.Unlock()
	if stmt == 0 {
		t.Fatal("A holds no statement")
	}
	if countEvents(l.stA.Pays, "net_credit_returned", "verified on chain") != 1 || countEvents(l.stB.Pays, "net_close_credit", "credit open for the peer 0 sat (600 returned to it)") != 1 {
		t.Fatal("return or close credit not logged")
	}
	// The same announcement to a station whose header source is five
	// blocks behind the return's: it waits, and is taken once that catches
	// up, with nothing sent again.
	id, _ := chainhash.NewHashFromHex(rets[0].Txid)
	body, err := (&channel.NetCreditReturned{N: 1, Txid: *id, ReturnSat: 600}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	p := l.stA.Pays
	p.mu.Lock()
	defer p.mu.Unlock()
	view := newHeaderView(p.cfg.Chain)
	p.cfg.Chain = view
	view.cap.Store(int64(tx.MerklePath.BlockHeight) - 5)
	p.snap.NetReturnsTaken, p.snap.NetCreditReturned, p.snap.NetCreditOwn = nil, 0, 600
	p.onNetCreditReturnedLocked(l.ctx, body)
	if len(p.snap.NetReturnsWait) != 1 || p.snap.NetCreditOwn != 600 {
		t.Fatalf("behind: %d wait, %d sat open", len(p.snap.NetReturnsWait), p.snap.NetCreditOwn)
	}
	view.cap.Store(-1)
	p.retryReturnsLocked(l.ctx)
	if len(p.snap.NetReturnsWait) != 0 || p.snap.NetCreditOwn != 0 || p.snap.NetCreditReturned != 600 {
		t.Fatalf("caught up: %d wait, %d sat open", len(p.snap.NetReturnsWait), p.snap.NetCreditOwn)
	}
}

// TestNetInboxCapPerPeriod: a payee holds at most keys.MaxNetTries
// unchecked NET_SETTLEMENT bodies of one period.
func TestNetInboxCapPerPeriod(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	q := l.stB.Paid
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := 0; i < keys.MaxNetTries+3; i++ {
		beef := make([]byte, 40)
		beef[0], beef[4] = 1, byte(i+1)
		body, err := (&channel.NetSettlement{Period: 1, Beef: beef}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		q.onNetSettlementLocked(body)
	}
	n := 0
	for k := range q.snap.NetInbox {
		if p, _ := netInboxPeriod(k); p == 1 {
			n++
		}
	}
	if n != keys.MaxNetTries {
		t.Fatalf("%d bodies of period 1 held", n)
	}
}

// TestNetCreditWaitsForBurial: a further try is credit only once the
// period is final and the try itself is buried netBury blocks; a further
// version of the try that paid is never credit.
func TestNetCreditWaitsForBurial(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	held := holdFirstTry(l)
	l.next(900_000, 300_000)
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	first := submitHeld(t, l, held())
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	beef, err := l.chain.AtomicBEEF(*first.TxID())
	if err != nil {
		t.Fatal(err)
	}
	// Mined, not buried: no credit yet.
	s, q := l.stB.Pays, l.stB.Paid
	s.mu.Lock()
	r := *s.netRecAtLocked(1)
	acked := false
	wait := s.creditLateLocked(l.ctx, q, &r, beef, first.TxID(), func(uint64) { acked = true }, func(string, string) {})
	s.mu.Unlock()
	// Buried, the period taken as not final: the credit waits too.
	if err := l.chain.MineEmpty(netBury); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	notFinal := r
	notFinal.State = netMined
	waitNF := s.creditLateLocked(l.ctx, q, &notFinal, beef, first.TxID(), func(uint64) { acked = true }, func(string, string) {})
	s.mu.Unlock()
	if !wait || !waitNF || acked {
		t.Fatalf("credit before burial (wait %v) or before the period is final (wait %v)", wait, waitNF)
	}
	if _, peer, _ := netCredits(l.stB.Pays); peer != 0 {
		t.Fatalf("credited before burial: %d", peer)
	}
	l.mine(netBury)
	if _, peer, _ := netCredits(l.stB.Pays); peer != 600 {
		t.Fatalf("credit once buried: %d", peer)
	}
	// A further version of try 2, the try that paid: no credit.
	paid := l.forgeNet(func(p *settle.NetParams) { p.Try, p.NetSat = 2, 1 })
	l.sendNet(1, l.mineBEEF(paid))
	l.mine(netBury)
	if _, peer, total := netCredits(l.stB.Pays); peer != 600 || total != 600 {
		t.Fatalf("a version of the paying try credited: %d", peer)
	}
	if countEvents(l.stB.Pays, "net_refused", "the try that paid") == 0 {
		t.Fatal("not refused as the try that paid")
	}
}

// TestNetUnsettledRestoresCredit: a period whose payment used credit and
// is given up unsettled gives the credit back to the payer's count.
func TestNetUnsettledRestoresCredit(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	held := holdFirstTry(l)
	l.next(900_000, 300_000)
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	submitHeld(t, l, held())
	l.mine(1)
	l.mine(netBury)
	if own, _, _ := netCredits(l.stA.Pays); own != 600 {
		t.Fatalf("A's credit at B %d", own)
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return conflictSubmit{c, &on} })
	l.next(900_000, 300_000) // period 2, the last: uses 599 of the credit, never taken by the chain
	if r := netRecOf(t, l.stA, 2); r.Used != 599 {
		t.Fatalf("credit not used: %+v", r)
	}
	l.mineToGive(0)
	l.mine(1)
	r := netRecOf(t, l.stA, 2)
	if r.State != netUnsettled || !r.CreditBack {
		t.Fatalf("not unsettled: %+v", r)
	}
	if own, _, _ := netCredits(l.stA.Pays); own != 600 {
		t.Fatalf("the credit used by an unsettled period not restored: %d", own)
	}
}

// TestNetFinalKeepsPaidTry: a period paid by an earlier try than its
// newest keeps that try's number once it is final and its versions are
// dropped, so the try is not taken for another one when the peer credits
// it.
func TestNetFinalKeepsPaidTry(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s := l.stA.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	next, _, _ := s.netNextLocked()
	s.netPutLocked(&netRec{Period: next, Self: true, Payer: "a", State: netSettled, Txid: "aa", Try: 3,
		Vers: []netTx{{Txid: "aa", Try: 1}, {Txid: "bb", Try: 2}, {Txid: "cc", Try: 3}}})
	if r := s.netRecAtLocked(next); r == nil || r.Vers != nil || paidTry(r) != 1 {
		t.Fatalf("final record %+v", r)
	}
}

// TestNetCreditStatementBeforeAck: a credit the peer's statement brought is
// not counted again when its delayed NET_ACK comes; one the statement did
// not hold still is.
func TestNetCreditStatementBeforeAck(t *testing.T) {
	t.Parallel()
	p := newNetLink(t, nil).stA.Pays
	p.mu.Lock()
	defer p.mu.Unlock()
	one, two := chainhash.Hash{1}, chainhash.Hash{2}
	p.snap.NetLate = []*netLate{{Period: 1, Try: 2, Mined: one.String(), Sat: 600}, {Period: 2, Try: 2, Mined: two.String(), Sat: 700}}
	body, err := (&channel.NetCreditOwed{FinalPeriod: 9, CreditSat: 600}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	p.onNetCreditOwedLocked(body, []byte("{}"))
	for i := 0; i < 2; i++ {
		p.onNetCreditLocked(&channel.NetAck{Period: 1, Txid: one, CreditSat: 600})
		if p.snap.NetCreditOwn != 600 {
			t.Fatalf("%d sat open after the ack, want the 600 the statement brought", p.snap.NetCreditOwn)
		}
	}
	p.onNetCreditLocked(&channel.NetAck{Period: 2, Txid: two, CreditSat: 700})
	if p.snap.NetCreditOwn != 1_300 {
		t.Fatalf("%d sat open, want 1300", p.snap.NetCreditOwn)
	}
}
