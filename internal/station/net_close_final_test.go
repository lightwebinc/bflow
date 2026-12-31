package station

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// dropCloses loses every close notice s sends while on is set.
func dropCloses(s Sovereign, on *atomic.Bool) {
	s.Pays.mu.Lock()
	defer s.Pays.mu.Unlock()
	s.Pays.sendDrop = func(typ string) bool { return on.Load() && typ == channel.TypeClose }
}

// closedThrough steps, 30 seconds apart, until both stations have closed,
// and fails unless both did through period want with the same documents,
// every period final.
func (l *netLink) closedThrough(want uint64) {
	l.t.Helper()
	for i := 0; i < 80 && (!l.stA.Pays.Info().Closed || !l.stB.Pays.Info().Closed); i++ {
		l.clock.Set(l.clock.Now().Add(30 * time.Second))
		l.step()
	}
	sameDocs(l.t, l)
	for name, s := range map[string]Sovereign{"A": l.stA, "B": l.stB} {
		th, _ := s.NetThrough()
		if !s.Pays.Info().Closed || !s.Paid.Info().Closed || closePeriod(s) != want || th != want {
			l.t.Fatalf("%s: closed %v, final period %d, through %d, want %d; %+v", name, s.Pays.Info().Closed, closePeriod(s), th, want, s.Ledger())
		}
	}
}

// TestNetCloseNoticesCross: A closes in period 2 and B, told nothing, in
// period 3, having carried a change in period 2. A's notice comes through
// at last and B's answer is on its way as A gives way to B's: both close
// through 3, and B pays what it owes for it.
func TestNetCloseNoticesCross(t *testing.T) {
	t.Parallel()
	for _, carry := range []uint64{200_000, 0} { // with nothing carried B takes A's period at once
		l := newNetLink(t, func(c *contract.Contract) { c.Settlement.LookaheadPeriods = 3 })
		if !l.stA.SideA() {
			t.Skip("lab keys")
		}
		l.next(900_000, 300_000)
		var dropA, dropB atomic.Bool
		dropCloses(l.stA, &dropA)
		dropCloses(l.stB, &dropB)
		dropA.Store(true)
		_, end2, _ := summary.PeriodBounds(l.ab.c, 2)
		l.clock.Set(end2.Add(-10 * time.Second))
		if err := l.stA.Close(l.ctx, "a"); err != nil {
			t.Fatal(err)
		}
		l.next(carry, 0)
		if err := l.stB.Close(l.ctx, "b"); err != nil {
			t.Fatal(err)
		}
		l.quiesce()
		l.next(0, 900_000)
		cw := enforce.TermsOf(l.ab.c).CreditWindow()
		l.clock.Set(end2.Add(cw))
		dropA.Store(false)
		dropB.Store(true)
		l.stA.noticeClose()
		l.quiesce()
		_ = l.stB.Step(l.ctx)
		l.quiesce()
		l.clock.Set(l.clock.Now().Add(time.Second))
		_ = l.stA.Step(l.ctx)
		l.quiesce()
		dropB.Store(false)
		l.closedThrough(3)
		if v := l.view(l.stB, 3); v.State != netSettled {
			t.Fatalf("carry %d: period 3 on B: %+v", carry, v)
		}
	}
}

// TestNetCloseFollowsPeerThatCannotMove: the lane is down for longer
// than two credit windows, so A records period 2 as final, writes off its
// change and closes alone. B carried that change and names period 3 first;
// told that A still stands at 2 it follows and writes it off too.
func TestNetCloseFollowsPeerThatCannotMove(t *testing.T) {
	t.Parallel()
	for _, own := range []bool{false, true} { // B closes too
		l := newNetLink(t, nil)
		if !l.stA.SideA() {
			t.Skip("lab keys")
		}
		l.next(900_000, 300_000)
		// The lane goes down as A closes: A's notice does not reach B, whose
		// period 2 reconciles as the lane's last act.
		var drop atomic.Bool
		drop.Store(true)
		dropCloses(l.stA, &drop)
		dropCloses(l.stB, &drop)
		_, end2, _ := summary.PeriodBounds(l.ab.c, 2)
		l.clock.Set(end2.Add(-30 * time.Second))
		if err := l.stA.Close(l.ctx, "a"); err != nil {
			t.Fatal(err)
		}
		l.next(200_000, 0)
		if own {
			if err := l.stB.Close(l.ctx, "b"); err != nil {
				t.Fatal(err)
			}
		}
		l.ab.link.Close()
		l.ba.link.Close()
		drop.Store(false)
		l.clock.Set(l.clock.Now().Add(2 * enforce.TermsOf(l.ab.c).CreditWindow()))
		for _, s := range []Sovereign{l.stA, l.stB} {
			_ = s.Step(l.ctx) // the lane is down
		}
		if !l.stA.Pays.Info().Closed || l.stB.Pays.Info().Closed {
			t.Fatal("A has not closed alone")
		}
		l.up()
		l.closedThrough(2)
		for _, s := range []Sovereign{l.stA, l.stB} {
			if v := l.view(s, 2); v.WrittenOff != 200 || v.Sat != 0 {
				t.Fatalf("own %v: period 2: %+v", own, v)
			}
		}
	}
}

// TestNetCloseWriteOffUndone: a station that followed its peer to the last
// period it recorded goes back to the later one, the change carried again,
// when the peer turns out to have moved there; and a peer that names one
// and then the other for ever moves it no more than maxCloseMoves times.
func TestNetCloseWriteOffUndone(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	l.next(200_000, 0)
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	b := l.stB.Pays
	carried := func(want uint64, wrote bool) {
		t.Helper()
		b.mu.Lock()
		defer b.mu.Unlock()
		_, pos, paidPos := b.netNextLocked()
		if b.snap.NetClose.Period != want || (pos == paidPos) != wrote {
			t.Fatalf("final period %d, position %d paid %d; want %d, written off %v", b.snap.NetClose.Period, pos, paidPos, want, wrote)
		}
	}
	hear := func(p uint64) {
		l.stB.Paid.mu.Lock()
		l.stB.Paid.onCloseNoticeLocked(&channel.Close{Reason: "x", FinalPeriod: p})
		l.stB.Paid.mu.Unlock()
		l.stB.adoptClose()
		l.stB.noticeClose()
	}
	hear(2)
	carried(3, false)
	l.clock.Set(l.clock.Now().Add(2*cw + time.Second))
	hear(2)
	carried(2, true)
	l.stB.closeIfPaid(l.ctx)
	if b.Info().Closed {
		t.Fatal("closed while the peer may have moved")
	}
	l.clock.Set(l.clock.Now().Add(cw + time.Second))
	hear(3)
	carried(3, false)
	for i := 0; i < 40; i++ {
		l.clock.Set(l.clock.Now().Add(2*cw + time.Second))
		hear(uint64(2 + i%2)) //nolint:gosec // small
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if n := b.snap.NetClose.Moves; n != maxCloseMoves {
		t.Fatalf("moved %d times, want %d", n, maxCloseMoves)
	}
}

// TestNetCloseReconnectsDoNotHold: a peer that never names a final period
// and drops the lane every minute does not keep the close open.
func TestNetCloseReconnectsDoNotHold(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	if err := l.stA.Close(l.ctx, "x"); err != nil {
		t.Fatal(err)
	}
	mute := func() {
		l.stA.Paid.mu.Lock()
		l.stA.Paid.snap.NetCloseNotice = nil
		l.stA.Paid.mu.Unlock()
	}
	mute()
	l.period++
	l.meterBoth(l.period, 900_000, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, l.period)
	l.clock.Set(end.Add(3 * time.Second))
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	limit := l.clock.Now().Add(time.Duration(maxCloseRestarts+3) * 2 * cw)
	for !l.stA.Pays.Info().Closed {
		if l.clock.Now().After(limit) {
			t.Fatalf("still open; %+v", l.stA.Pays.snap.NetClose)
		}
		l.ab.link.Close()
		l.ba.link.Close()
		l.up()
		for j := 0; j < 3; j++ {
			l.clock.Set(l.clock.Now().Add(20 * time.Second))
			l.halvesOnly()
			mute()
			if err := l.stA.Step(l.ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestNetCloseBacklogPaid: a close after a long outage in which one side
// owes for every period, more of them than its give-up count has steps for
// at netBuildsPerStep each: every period is paid.
func TestNetCloseBacklogPaid(t *testing.T) {
	t.Setenv("TMPDIR", modelTmp()) // thousands of saves
	for sb, periods := range map[uint64]int{1: 100, 6: 200} {
		if raceOn && sb == 6 {
			continue // slow
		}
		l := newNetLink(t, func(c *contract.Contract) { c.Enforcement.SettleBlocks = sb })
		if !l.stA.SideA() {
			t.Skip("lab keys")
		}
		if give := payerGive(l.ab.c); sb == 1 && periods <= netBuildsPerStep*give {
			t.Fatalf("a backlog of %d is no test of a bound of %d blocks", periods, give)
		}
		l.next(900_000, 0)
		l.ab.link.Close()
		l.ba.link.Close()
		more := func() {
			l.period++
			l.meterBoth(l.period, 900_000, 0)
			_, end, _ := summary.PeriodBounds(l.ab.c, l.period)
			l.clock.Set(end.Add(3 * time.Second))
			for _, h := range []*netHalf{l.ab, l.ba} {
				h.sv.Step(l.ctx)
				h.payer.Step(l.ctx)
			}
			for _, s := range []Sovereign{l.stA, l.stB} {
				_ = s.Step(l.ctx)
			}
		}
		for i := 0; i < periods; i++ {
			more()
		}
		if err := l.stA.Close(l.ctx, "x"); err != nil {
			t.Fatal(err)
		}
		more()
		l.up()
		for i := 0; i < 60; i++ {
			l.clock.Set(l.clock.Now().Add(time.Second))
			l.step()
		}
		if n := countEvents(l.stA.Pays, "net_unsettled", ""); n != 0 {
			t.Errorf("settle_blocks %d: %d periods given up", sb, n)
		}
		a, _ := l.stA.NetThrough()
		b, _ := l.stB.NetThrough()
		if a != l.period || b != l.period || !l.stA.Pays.Info().Closed || !l.stB.Pays.Info().Closed {
			t.Errorf("settle_blocks %d: through %d and %d, want %d", sb, a, b, l.period)
		}
	}
}

// failWallet answers err while it is set.
type failWallet struct {
	Wallet
	mu  sync.Mutex
	err error
}

func (w *failWallet) set(err error) { w.mu.Lock(); w.err = err; w.mu.Unlock() }

func (w *failWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	w.mu.Lock()
	err := w.err
	w.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	return w.Wallet.Inputs(ctx, sats)
}

// submitErr answers err to every Submit while it is set.
type submitErr struct {
	Chain
	err *atomic.Pointer[error]
}

func (c submitErr) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if e := c.err.Load(); e != nil {
		return chainhash.Hash{}, *e
	}
	return c.Chain.Submit(ctx, raw)
}

// TestNetGiveUpCountsTries: a period is given up after payerGive blocks in
// which paying it was really tried: the wallet said no, or the chain
// refused the transaction. Blocks in which the wallet could not be reached
// or had not answered, the broadcaster gave no verdict, or the step was
// stopped, do not count: the period is paid once they do.
func TestNetGiveUpCountsTries(t *testing.T) {
	t.Parallel()
	waiting := ErrNotAnswered
	denied := errors.New("user denied the request")
	refused := errors.New("realchain: the network refused the transaction: REJECTED")
	for _, tc := range []struct {
		name           string
		wallet, submit error
		dead           bool
		gives          bool
	}{
		{"wallet denies, holds or is over its budget", denied, nil, false, true},
		{"wallet has not answered or cannot be reached", waiting, nil, false, false},
		{"chain refuses", nil, refused, false, true},
		{"broadcaster has not answered", nil, waiting, false, false},
		{"broadcaster refuses connections", nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connect: connection refused")}, false, false},
		{"broadcaster resets connections", nil, errors.New("publish: arcade: read: connection reset by peer"), false, false},
		{"broadcaster does not answer a dial", nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}, false, false},
		{"broadcaster answers 503", nil, errors.New("publish: arcade answered 503: overloaded"), false, false},
		{"broadcaster answers 429", nil, errors.New("publish: arcade answered 429: slow down"), false, false},
		{"broadcaster has no verdict", nil, errors.New("realchain: the network's verdict on the transaction is still out"), false, false},
		{"stopped", nil, nil, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
			if !l.stA.SideA() {
				t.Skip("lab keys")
			}
			a := l.stA.Pays
			var sub atomic.Pointer[error]
			setChain(a, func(c Chain) Chain { return submitErr{c, &sub} })
			fw := &failWallet{Wallet: a.cfg.Wallet}
			a.mu.Lock()
			a.cfg.Wallet = fw
			a.mu.Unlock()
			fw.set(denied)
			l.next(900_000, 300_000)
			l.next(0, 0)
			_, end, _ := summary.PeriodBounds(l.ab.c, 2)
			l.clock.Set(end.Add(time.Hour))
			fw.set(tc.wallet)
			if tc.submit != nil {
				sub.Store(&tc.submit)
			}
			ctx := l.ctx
			if tc.dead {
				dead, stop := context.WithCancel(l.ctx)
				stop()
				ctx = dead
			}
			for i := 0; i < payerGive(l.ab.c)+5; i++ {
				if err := l.chain.MineEmpty(1); err != nil {
					t.Fatal(err)
				}
				l.stA.pay(ctx)
			}
			if got := countEvents(a, "net_unsettled", "") > 0; got != tc.gives {
				t.Fatalf("given up %v, want %v", got, tc.gives)
			}
			if tc.gives {
				return
			}
			fw.set(nil)
			sub.Store(nil)
			l.mine(1)
			if v := l.view(l.stA, 1); v.State != netSettled {
				t.Fatalf("answered again: %+v", v)
			}
		})
	}
}

// TestNetLateNeverEnds: an earlier try whose coin can never be spent back
// is watched only while its period is held, so such tries do not pile up
// and stop the ledger.
func TestNetLateNeverEnds(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	s := l.stA.Pays
	for i, sat := range []uint64{1_000, 1} { // no change lock; less than the fee plus dust
		ins, change, err := s.cfg.Wallet.Inputs(l.ctx, sat)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			change = nil
		}
		s.mu.Lock()
		s.snap.NetLate = append(s.snap.NetLate, &netLate{Period: 1, Try: 2 + i, Sat: 600, Vers: []netTx{{Txid: chainhash.HashH([]byte{byte(i)}).String()}}, //nolint:gosec // small
			Coin: openRecOf(channel.OpenParams{Inputs: ins, ChangeLock: change})})
		s.mu.Unlock()
	}
	l.step()
	s.mu.Lock()
	if n := len(s.snap.NetLate); n != 2 {
		t.Fatalf("%d tries watched while the period is held, want 2", n)
	}
	s.snap.NetDone = nil // the period leaves
	s.mu.Unlock()
	l.step()
	s.mu.Lock()
	defer s.mu.Unlock()
	if n := len(s.snap.NetLate); n != 0 {
		t.Fatalf("%d tries watched for ever", n)
	}
}

// TestNetLateCreditedOnceFromSettled: a first try that mines after its
// period left the holder's NetDone is credited exactly once: across a
// reorganization that takes its block away before it is final, proofs sent
// again, and a restart of the holder's ledger.
func TestNetLateCreditedOnceFromSettled(t *testing.T) {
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
	l.next(900_000, 300_000)
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, 1).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	b := l.stB.Pays
	b.mu.Lock()
	b.snap.NetDone = nil
	paid := b.snap.NetSettled[1]
	b.mu.Unlock()
	if paid == "" {
		t.Fatal("the payment is not on file")
	}
	first, err := transaction.NewTransactionFromBytes(held[0])
	if err != nil {
		t.Fatal(err)
	}
	submit := func() {
		if _, err := l.chain.Submit(first); err != nil {
			t.Fatal(err)
		}
	}
	submit()
	credited := func(what string, own, peer, total uint64) {
		t.Helper()
		a := l.stA.Pays
		a.mu.Lock()
		gotOwn := a.snap.NetCreditOwn
		a.mu.Unlock()
		b := l.stB.Pays
		b.mu.Lock()
		defer b.mu.Unlock()
		if gotOwn != own || b.snap.NetCreditPeer != peer || b.snap.NetCreditTotal != total {
			t.Fatalf("%s: A counts %d, B %d (total %d); want %d, %d, %d", what, gotOwn, b.snap.NetCreditPeer, b.snap.NetCreditTotal, own, peer, total)
		}
	}
	l.mine(1)
	credited("mined, not final", 0, 0, 0)
	if err := l.chain.Reorg(1); err != nil {
		t.Fatal(err)
	}
	l.step()
	credited("reorganized away", 0, 0, 0)
	l.clock.Set(l.clock.Now().Add(enforce.TermsOf(l.ab.c).CreditWindow())) // the proof is sent again
	l.mine(1)
	l.mine(netBury)
	l.step()
	credited("final", 600, 600, 600)
	replay := func(what string) {
		for _, id := range []string{first.TxID().String(), paid} {
			beef, err := l.stA.Pays.cfg.Chain.AtomicBEEF(l.ctx, l.txid(id))
			if err != nil {
				t.Fatal(err)
			}
			body, err := (&channel.NetSettlement{Period: 1, Beef: beef}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				q := l.stB.Paid
				q.mu.Lock()
				q.onNetSettlementLocked(body)
				q.mu.Unlock()
				l.step()
			}
		}
		credited(what, 600, 600, 600)
	}
	replay("proofs sent again")
	l.ba.link.Close()
	st, err := Restore(l.ctx, l.ba.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	if l.ba.link, err = st.Connect(l.ctx, l.ba.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.ba.link.Close)
	l.ba.payer, l.stB.Pays = st, st
	l.step()
	replay("after a restart")
}

// TestNetProofAskedAgainPastDone: the payee's headers leave the block of a
// payment it had acknowledged, after the period left the payer's NetDone:
// the proof goes again, at most once each half credit window.
func TestNetProofAskedAgainPastDone(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	l.mine(netBury)
	a := l.stA.Pays
	var proofs atomic.Int32
	a.mu.Lock()
	txid := a.snap.NetSettled[1]
	a.snap.NetDone = nil
	a.sendDrop = func(typ string) bool {
		if typ == channel.TypeNetSettlement {
			proofs.Add(1)
		}
		return false
	}
	a.mu.Unlock()
	if txid == "" {
		t.Fatal("period 1 is not settled")
	}
	refuse := func(txid string, want int32) {
		t.Helper()
		b, err := (&channel.NetRefused{Period: 1, Txid: l.txid(txid), Reason: channel.NetProofFailed}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			a.mu.Lock()
			a.onNetRefusedLocked(b)
			a.mu.Unlock()
			l.stA.pay(l.ctx)
		}
		if n := proofs.Load(); n != want {
			t.Fatalf("%d proofs sent, want %d", n, want)
		}
	}
	refuse(chainhash.HashH([]byte("other")).String(), 0)
	refuse(txid, 1)
	l.clock.Set(l.clock.Now().Add(enforce.TermsOf(l.ab.c).CreditWindow()))
	refuse(txid, 2)
}

// TestNetReturnWaitsForClose: B owes A credit. B closes through 3 and moves
// to 2, final already, as A names it: the close may still move back, so the
// credit is not returned, stated or written off yet. A names 3 and pays it with the
// credit: what B gives back, on chain and off its price, is what it counted.
func TestNetReturnWaitsForClose(t *testing.T) {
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
	submitHeld(t, l, held())
	l.mine(1)
	l.mine(netBury)
	l.step()
	if own, _, _ := netCredits(l.stA.Pays); own != 600 {
		t.Fatalf("A's credit at B: %d", own)
	}
	l.next(300_000, 300_000) // nets to zero
	var muteA, muteB atomic.Bool
	dropCloses(l.stA, &muteA)
	dropCloses(l.stB, &muteB)
	muteA.Store(true)
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	hear := func(p uint64) { // A's notice, which A is not closing yet to send
		t.Helper()
		q := l.stB.Paid
		q.mu.Lock()
		q.onCloseNoticeLocked(&channel.Close{Reason: "x", FinalPeriod: p})
		q.mu.Unlock()
		if err := l.stB.Step(l.ctx); err != nil {
			t.Fatal(err)
		}
		l.quiesce()
	}
	_, end, _ := summary.PeriodBounds(l.ab.c, 3)
	l.clock.Set(end.Add(-5 * time.Second))
	if err := l.stB.Close(l.ctx, "b"); err != nil {
		t.Fatal(err)
	}
	l.quiesce()
	muteB.Store(true)
	hear(2)
	b := l.stB.Pays
	b.mu.Lock()
	at, returns, stated := b.snap.NetClose.Period, len(b.snap.NetReturns), b.snap.NetOwedSent
	b.mu.Unlock()
	if at != 2 || returns != 0 || stated != "" {
		t.Fatalf("B at %d: %d returns, statement %q", at, returns, stated)
	}
	l.clock.Set(l.clock.Now().Add(cw + time.Second))
	hear(3)
	muteA.Store(false)
	muteB.Store(false)
	l.next(900_000, 300_000)
	l.mine(1)
	l.mine(netBury)
	l.closedThrough(3)
	l.mine(1)
	used := l.view(l.stB, 3).Used
	b.mu.Lock()
	defer b.mu.Unlock()
	var returned uint64
	for _, r := range b.snap.NetReturns {
		returned += r.Sat
	}
	if used != 599 || used+returned+b.snap.NetWrittenOffPeer != b.snap.NetCreditTotal || b.snap.NetCreditPeer != 0 {
		t.Fatalf("used %d, returned %d, written off %d of %d; open %d", used, returned, b.snap.NetWrittenOffPeer, b.snap.NetCreditTotal, b.snap.NetCreditPeer)
	}
}

// TestNetCloseNoticeKeepsUnackedBound: a close notice of the peer that
// names a period far ahead does not lift the bound on periods paid and not
// acknowledged; it is lifted once that period has ended.
func TestNetCloseNoticeKeepsUnackedBound(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:05:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	l.mine(netBury)
	s := l.stA.Pays
	s.mu.Lock()
	for i := 0; i < maxNetOpen; i++ {
		s.snap.NetDone = append([]*netRec{{Period: 1, Self: true, State: netSettled, Txid: "x"}}, s.snap.NetDone...)
	}
	s.mu.Unlock()
	q := l.stA.Paid
	q.mu.Lock()
	q.onCloseNoticeLocked(&channel.Close{Reason: "x", FinalPeriod: lastPeriod(l.ab.c)})
	q.mu.Unlock()
	for l.period+1 < lastPeriod(l.ab.c) {
		l.next(900_000, 300_000)
	}
	if th, _ := l.stA.NetThrough(); th != 1 {
		t.Fatalf("through %d with %d unacknowledged", th, maxNetOpen)
	}
	l.next(900_000, 300_000)
	l.mine(netBury)
	if th, _ := l.stA.NetThrough(); th != lastPeriod(l.ab.c) {
		t.Fatalf("the final period has ended: through %d", th)
	}
}
