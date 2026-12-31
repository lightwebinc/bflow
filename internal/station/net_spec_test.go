package station

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// refusals records the reasons of the NET_REFUSED st sends.
func refusals(st *Station) func() []string {
	var mu sync.Mutex
	var got []string
	st.mu.Lock()
	st.sendTap = func(typ string, body []byte) bool {
		if typ == channel.TypeNetRefused {
			if m, err := channel.DecodeNetRefused(body); err == nil {
				mu.Lock()
				got = append(got, m.Reason)
				mu.Unlock()
			}
		}
		return false
	}
	st.mu.Unlock()
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), got...)
	}
}

// TestNetRefusedReasonCodes: the net payee answers with the reason codes
// of the protocol's table, not with text: underpaid for output 0 below
// what is owed, not_this_period for a token of another document, period
// or contract.
func TestNetRefusedReasonCodes(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	got := refusals(l.stB.Paid)
	l.stA.Pays.SetWithhold(l.ctx, true)
	l.next(900_000, 300_000)
	cases := []struct {
		f    func(p *settle.NetParams)
		want string
	}{
		{func(p *settle.NetParams) { p.NetSat-- }, channel.NetUnderpaid},
		{func(p *settle.NetParams) { p.Payload.SummaryHash[0] ^= 1 }, channel.NetNotThisPeriod},
		{func(p *settle.NetParams) { p.Period, p.Payload.Seq = 2, 2 }, channel.NetNotThisPeriod},
		{func(p *settle.NetParams) { p.Payload.ContractHash[0] ^= 1 }, channel.NetNotThisPeriod},
	}
	for i, c := range cases {
		l.sendNet(1, l.mineBEEF(l.forgeNet(c.f)))
		l.step()
		if r := got(); len(r) != i+1 || r[i] != c.want {
			t.Fatalf("case %d: reasons %q, want %q last", i, r, c.want)
		}
	}
}

// TestNetRefusalFinality: the payer stops sending a transaction refused
// with a final reason, and re-pays the period with its next try; underpaid
// and proof_failed are sent again.
func TestNetRefusalFinality(t *testing.T) {
	for _, r := range []string{channel.NetMalformed, channel.NetNotThisPeriod, channel.NetPaidByThisTry, channel.NetNotHeld, channel.NetTryCredited} {
		if !channel.NetRefusalFinal(r) || !netStops(r) {
			t.Fatalf("%s does not stop", r)
		}
	}
	if channel.NetRefusalFinal(channel.NetUnderpaid) || netStops(channel.NetUnderpaid) || netStops(channel.NetProofFailed) || channel.NetRefusalFinal("other") {
		t.Fatal("underpaid, proof_failed or an unknown reason stops")
	}
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	noMining(l.stA.Pays)
	countSends(l.stA.Pays, channel.TypeNetSettlement, true) // never acknowledged
	l.next(900_000, 300_000)
	if _, err := l.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	l.step()
	r := netRecOf(t, l.stA, 1)
	if r.State != netMined {
		t.Fatalf("setup: %+v", r)
	}
	first := r.Txid
	id, _ := chainhash.NewHashFromHex(first)
	refuse := func(reason string) {
		b, err := (&channel.NetRefused{Period: 1, Txid: *id, Reason: reason}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		l.stA.Pays.mu.Lock()
		l.stA.Pays.onNetRefusedLocked(b)
		l.stA.Pays.mu.Unlock()
	}
	refuse(channel.NetUnderpaid)
	if r := netRecOf(t, l.stA, 1); len(r.Stopped) != 0 {
		t.Fatalf("stopped by underpaid: %+v", r)
	}
	refuse(channel.NetNotThisPeriod)
	l.step()
	r = netRecOf(t, l.stA, 1)
	if !r.stopped(first) || tryOf(r.Try) != 2 || r.Txid == first {
		t.Fatalf("not stopped and re-paid: %+v", r)
	}
	if countEvents(l.stA.Pays, "net_peer_refused", "for good (not_this_period)") != 1 {
		t.Fatal("final refusal not logged")
	}
	// The stopped transaction is never sent again; try 2 is.
	stoppedSends := 0
	l.stA.Pays.mu.Lock()
	l.stA.Pays.sendTap = func(typ string, body []byte) bool {
		if typ == channel.TypeNetSettlement {
			if m, err := channel.DecodeNetSettlement(body); err == nil && bytes.Equal(m.Beef[4:36], id[:]) {
				stoppedSends++
			}
		}
		return false
	}
	l.stA.Pays.mu.Unlock()
	for i := 0; i < 6; i++ {
		l.clock.Set(l.clock.Now().Add(time.Minute))
		l.mine(1)
	}
	if stoppedSends != 0 {
		t.Fatalf("the stopped transaction was sent %d times", stoppedSends)
	}
}

// TestNetCreditOwedOnNewConnection: the statement of open credit goes
// again on every new connection, not only on its backoff.
func TestNetCreditOwedOnNewConnection(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s, q := l.stA.Pays, l.stA.Paid
	var n atomic.Int64
	q.mu.Lock()
	q.sendTap = func(typ string, _ []byte) bool {
		if typ == channel.TypeNetCreditOwed {
			n.Add(1)
		}
		return true
	}
	q.mu.Unlock()
	s.mu.Lock()
	s.snap.NetBase = &netBase{Period: s.finalPeriodLocked()}
	s.snap.NetCreditPeer, s.snap.NetCreditTotal = 500, 500
	s.cfg.Wallet = nil // the return waits: the credit stays open
	s.mu.Unlock()
	l.stA.creditReturn(l.ctx)
	l.stA.creditReturn(l.ctx)
	if got := n.Load(); got != 1 {
		t.Fatalf("%d statements before a new connection, want 1", got)
	}
	q.mu.Lock()
	q.attaches++ // a new connection
	q.mu.Unlock()
	l.stA.creditReturn(l.ctx)
	l.stA.creditReturn(l.ctx)
	if got := n.Load(); got != 2 {
		t.Fatalf("%d statements after a new connection, want 2", got)
	}
}

// TestNetCreditDustWrittenOff: open credit below dust is stated once and
// then written off by both stations: the owing station sends no further
// statement, even on a new connection, and the owed station, holding the
// statement, closes its own count. Neither is then held back from the
// floor by it.
func TestNetCreditDustWrittenOff(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s, q := l.stA.Pays, l.stA.Paid
	var n atomic.Int64
	var last []byte
	q.mu.Lock()
	q.sendTap = func(typ string, body []byte) bool {
		if typ == channel.TypeNetCreditOwed {
			n.Add(1)
			last = append([]byte(nil), body...)
		}
		return true
	}
	q.mu.Unlock()
	s.mu.Lock()
	s.snap.NetBase = &netBase{Period: s.finalPeriodLocked()}
	s.snap.NetCreditPeer, s.snap.NetCreditTotal = 10, 10
	s.mu.Unlock()
	for i := 0; i < 3; i++ {
		l.stA.creditReturn(l.ctx)
	}
	q.mu.Lock()
	q.attaches++ // a new connection
	q.mu.Unlock()
	l.stA.creditReturn(l.ctx)
	if got := n.Load(); got != 1 {
		t.Fatalf("%d statements, want 1", got)
	}
	s.mu.Lock()
	peer, off := s.snap.NetCreditPeer, s.snap.NetWrittenOffPeer
	st := s.netCreditStatementLocked(s.finalPeriodLocked())
	s.mu.Unlock()
	if peer != 0 || off != 10 || st.CreditSat-st.UsedSat-st.ReturnedSat != 10 {
		t.Fatalf("owing station: open %d, written off %d, statement %+v", peer, off, st)
	}
	// The owed station (B's payer half) takes the statement and writes off.
	b := l.stB.Pays
	b.mu.Lock()
	b.snap.NetBase = &netBase{Period: b.finalPeriodLocked()}
	b.snap.NetCreditOwn = 10
	b.onNetCreditOwedLocked(last, last)
	own, offOwn := b.snap.NetCreditOwn, b.snap.NetWrittenOffOwn
	b.mu.Unlock()
	if own != 0 || offOwn != 10 {
		t.Fatalf("owed station: open %d, written off %d", own, offOwn)
	}
	// The same statement again changes nothing.
	b.mu.Lock()
	b.onNetCreditOwedLocked(last, last)
	own, offOwn = b.snap.NetCreditOwn, b.snap.NetWrittenOffOwn
	b.mu.Unlock()
	if own != 0 || offOwn != 10 || countEvents(b, "net_credit_disagrees", "") != 0 {
		t.Fatalf("owed station after a repeat: open %d, written off %d", own, offOwn)
	}
}

// TestNetWrittenOffFinalNotMovable: a final period written off at a close
// cannot give way to a later one (its change would be carried instead);
// the same period paying nothing and writing nothing off can.
func TestNetWrittenOffFinalNotMovable(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(-30 * time.Second))
	if err := l.stA.Close(l.ctx, "link_end"); err != nil {
		t.Fatal(err)
	}
	l.step()
	l.next(200_000, 0) // below the minimum: written off
	l.step()
	s := l.stA.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.netRecAtLocked(2)
	if r == nil || r.WrittenOff != 200 || 2 == lastPeriod(s.c) {
		t.Fatalf("setup: %+v", r)
	}
	if s.closeMovableLocked(2) {
		t.Fatal("a written-off final period can give way")
	}
	r.WrittenOff = 0
	if !s.closeMovableLocked(2) {
		t.Fatal("a period paying nothing cannot give way")
	}
	r.WrittenOff = 200
}

// TestNetUnminedLateTriesExpire: an unmined late try of a period no longer
// held is no longer watched; one of a held period is.
func TestNetUnminedLateTriesExpire(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	l.mine(netBury)
	s := l.stA.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.netRecAtLocked(1) == nil {
		t.Fatal("period 1 not held")
	}
	fake := strings.Repeat("ab", 32)
	s.snap.NetLate = []*netLate{
		{Period: 1, Try: 2, Sat: 600, Vers: []netTx{{Txid: fake, Try: 2}}},
		{Period: 99, Try: 2, Sat: 600, Vers: []netTx{{Txid: fake, Try: 2}}},
	}
	s.lateLocked(l.ctx, l.clock.Now(), 1)
	if len(s.snap.NetLate) != 1 || s.snap.NetLate[0].Period != 1 {
		t.Fatalf("late tries: %+v", s.snap.NetLate)
	}
	if countEventsLocked(s, "net_late_expired", "period 99") != 1 {
		t.Fatal("expiry not said")
	}
}

// countEventsLocked is countEvents with st.mu held.
func countEventsLocked(st *Station, kind, substr string) int {
	n := 0
	for _, e := range st.snap.Events {
		if e.Kind == kind && strings.Contains(e.Detail, substr) {
			n++
		}
	}
	return n
}

// TestNetTokensCap: the tokens kept for the sweeper stop at maxNetTokens,
// the oldest dropped first and each said once.
func TestNetTokensCap(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s := l.stA.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap.NetTokens = nil
	for i := 1; i <= maxNetTokens+5; i++ {
		s.addTokenLocked(netToken{Period: uint64(i), Txid: fmt.Sprintf("%064x", i), Sat: 1})
	}
	if n := len(s.snap.NetTokens); n != maxNetTokens || s.snap.NetTokens[0].Period != 6 || s.snap.NetTokens[n-1].Period != maxNetTokens+5 {
		t.Fatalf("%d tokens, first %d", n, s.snap.NetTokens[0].Period)
	}
	if got := countEventsLocked(s, "net_token_dropped", ""); got != 5 {
		t.Fatalf("%d drops said, want 5", got)
	}
}

// TestNetUnsettledPaidByLateMine: a period given up unsettled (its try
// refused by the chain as a conflict) whose try then mines after all is
// paid: the peer counts the proof and the payer holds it settled.
func TestNetUnsettledPaidByLateMine(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, func(c *contract.Contract) { c.ExpiresAt = "2026-09-28T00:02:00Z" })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	var on atomic.Bool
	on.Store(true)
	setChain(l.stA.Pays, func(c Chain) Chain { return conflictSubmit{c, &on} })
	l.next(900_000, 300_000)
	l.next(0, 0)
	_, end, _ := summary.PeriodBounds(l.ab.c, 2)
	l.clock.Set(end.Add(time.Hour))
	l.step()
	l.mineToGive(0)
	l.mine(1)
	r := netRecOf(t, l.stA, 1)
	if r.State != netUnsettled {
		t.Fatalf("not unsettled: %+v", r)
	}
	s := l.stA.Pays
	s.mu.Lock()
	var raw string
	for _, x := range s.snap.NetLate {
		if x.Period == 1 && len(x.Vers) > 0 {
			raw = x.Vers[0].Raw
		}
	}
	s.mu.Unlock()
	b, err := hex.DecodeString(raw)
	if err != nil || len(b) == 0 {
		t.Fatalf("no try watched: %v", err)
	}
	on.Store(false)
	if _, err := l.chain.SubmitRaw(b); err != nil {
		t.Fatal(err)
	}
	l.mine(1)
	for i := 0; i < netBury+2; i++ {
		l.clock.Set(l.clock.Now().Add(time.Minute))
		l.mine(1)
	}
	va, vb := l.view(l.stA, 1), l.view(l.stB, 1)
	if va.State != netSettled || vb.State != netSettled || va.Txid != vb.Txid {
		t.Fatalf("not paid by the late mine: A %+v B %+v", va, vb)
	}
	if countEvents(s, "net_late_paid", "given up unsettled") != 1 {
		t.Fatal("not said")
	}
}

// TestStallResendBackoff: a peer that reconciles nothing gets the
// unreconciled own summaries again, each wait twice the last, up to
// maxStallEvery steps.
func TestStallResendBackoff(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	c := r.payer.Contract()
	for n := uint64(1); n <= 2; n++ {
		if _, err := r.payer.Ingest(flowsReading(c, netLinkID, n, 1, 1000)); err != nil {
			t.Fatal(err)
		}
		_, end, _ := summary.PeriodBounds(c, n)
		r.clock.Set(end.Add(3 * time.Second))
		if n == 1 {
			r.step()
		} else {
			r.payer.Step(r.ctx) // the payee does not step: its summary of 2 never comes
			r.quiesce()
		}
	}
	s := r.payer
	var sends int
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m.Closed() <= s.rec.Last() || s.conn == nil {
		t.Fatalf("setup: closed %d reconciled %d", s.m.Closed(), s.rec.Last())
	}
	s.sendHook = func(typ string) {
		if typ == lane.TypeMeterSummary {
			sends++
		}
	}
	var at []int
	for step := 1; step <= 300; step++ {
		before := sends
		s.resendAheadLocked()
		if sends > before {
			at = append(at, step)
		}
	}
	var gaps []int
	prev := 0
	for _, a := range at {
		gaps = append(gaps, a-prev)
		prev = a
	}
	// The first comes within two steps (the count ran during the stations'
	// own steps); each wait after it doubles, up to maxStallEvery.
	want := []int{4, 8, 16, 32, 64, 64, 64}
	if len(gaps) < len(want)+1 || gaps[0] > 2 {
		t.Fatalf("resends after %v steps", gaps)
	}
	for i, w := range want {
		if gaps[i+1] != w {
			t.Fatalf("resends after %v steps, want 1 or 2 then %v", gaps, want)
		}
	}
}

// TestPeerHeldBound: past maxPeerHeldBytes of the peer's unreconciled
// summaries a later period's is dropped (sent again later), while the
// next period to reconcile is still taken.
func TestPeerHeldBound(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	s := r.payer
	big, _ := json.Marshal(fmt.Sprintf("%s%s:%d", sumRefPrefix, strings.Repeat("0", 64), maxPeerHeldBytes))
	s.mu.Lock()
	s.snap.Peer[50] = big // stands for the peer's summaries held: at the bound
	s.mu.Unlock()
	c := r.payer.Contract()
	q := r.payee()
	for n := uint64(1); n <= 2; n++ {
		if _, err := q.Ingest(flowsReading(c, netLinkID, n, 1, 1000)); err != nil {
			t.Fatal(err)
		}
	}
	_, end, _ := summary.PeriodBounds(c, 2)
	r.clock.Set(end.Add(3 * time.Second))
	r.sv.Step(r.ctx) // the payee closes and sends 1 and 2; the payer does not step
	r.quiesce()
	s.mu.Lock()
	_, got1 := s.snap.Peer[1]
	_, got2 := s.snap.Peer[2]
	last := s.rec.Last()
	s.mu.Unlock()
	if last != 0 || !got1 || got2 {
		t.Fatalf("reconciled %d; the next period held %v, the later one held %v", last, got1, got2)
	}
	if countEvents(s, "lane_refused", "unreconciled summaries hold") == 0 {
		t.Fatal("the drop is not said")
	}
}

// TestOrphanPagesPruned: over many periods, a paged summary that the
// state no longer names is removed once its period's dispute window has
// passed, so the side directory stays bounded; one the journal names is
// kept.
func TestOrphanPagesPruned(t *testing.T) {
	t.Parallel()
	r := newRig(t, func(c *contract.Contract) { c.Enforcement.DisputeWindowSec = 60 })
	r.start()
	s := r.payer
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := s.sums.dir
	if dir == "" {
		t.Fatal("no side directory")
	}
	page := func(n uint64) json.RawMessage {
		// Two page envelopes stand for a paged summary: any JSON array
		// goes to a side file.
		raw := json.RawMessage(fmt.Sprintf(`[{"n":%d,"p":1,"pad":%q},{"n":%d,"p":2}]`, n, strings.Repeat("x", 4096), n))
		ref, err := s.sums.put(raw)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	files := func() (int, int64) {
		es, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		var size int64
		for _, e := range es {
			if fi, err := e.Info(); err == nil {
				size += fi.Size()
			}
		}
		return len(es), size
	}
	kept := page(0)
	s.ops = append(s.ops, op{K: opReconcile, N: 0, A: kept}) // the journal names it
	s.orphanSumLocked(kept, 0)
	start := r.clock.Now()
	maxFiles := 0
	for n := uint64(1); n <= 200; n++ {
		now := start.Add(time.Duration(n) * time.Minute)
		// A settlement at depth for the period opens its window.
		s.snap.Settlements = append(s.snap.Settlements, Settlement{Period: n, DepthAt: fmtTime(now), Verified: true})
		s.snap.Own[n] = page(n)
		s.orphanSumLocked(s.snap.Own[n], n)
		s.snap.Own[n] = json.RawMessage(`null`) // rebuilt: the side file is an orphan
		s.pruneSumsLocked(now)
		if f, _ := files(); f > maxFiles {
			maxFiles = f
		}
	}
	s.pruneSumsLocked(start.Add(300 * time.Minute))
	f, _ := files()
	if maxFiles > 4 || f != 1 {
		t.Fatalf("side files: at most %d over 200 periods, %d at the end (want at most 4, then 1)", maxFiles, f)
	}
	if _, err := s.sums.get(kept); err != nil {
		t.Fatalf("the journal's summary was removed: %v", err)
	}
	if len(s.snap.SumOrphans) != 0 {
		t.Fatalf("orphans left: %v", s.snap.SumOrphans)
	}
}

// TestNetCreditReturnDeadline: credit open for this station past
// settle_blocks x (1 + stale_windows) blocks after the final period is
// final, or after a later grant, is recorded unpaid, a fault of the peer, once; the credit stays
// open.
func TestNetCreditReturnDeadline(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s := l.stA.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	due := contract.SettleBlocksOf(s.c) * (1 + contract.StaleWindowsOf(s.c))
	s.snap.NetBase = &netBase{Period: s.finalPeriodLocked()}
	s.snap.NetCreditOwn = 500
	s.snap.NetEnd = &netEnd{Period: s.finalPeriodLocked(), Seen: due - 1}
	s.creditDueLocked()
	if countEventsLocked(s, "net_credit_unpaid", "") != 0 {
		t.Fatal("a fault before the deadline")
	}
	s.snap.NetEnd.Seen = due
	s.creditDueLocked()
	s.creditDueLocked()
	if countEventsLocked(s, "net_credit_unpaid", "500 sat") != 1 || s.snap.NetCreditOwn != 500 {
		t.Fatalf("fault said %d times, credit %d", countEventsLocked(s, "net_credit_unpaid", ""), s.snap.NetCreditOwn)
	}
	// Credit granted late: the deadline counts from the grant.
	l2 := newNetLink(t, nil)
	q := l2.stA.Pays
	q.mu.Lock()
	defer q.mu.Unlock()
	q.snap.NetBase = &netBase{Period: q.finalPeriodLocked()}
	q.snap.NetEnd = &netEnd{Period: q.finalPeriodLocked(), Seen: 10}
	q.snap.NetCreditOwn = 500
	q.creditGrantedLocked()
	q.snap.NetEnd.Seen = due + 9
	q.creditDueLocked()
	if countEventsLocked(q, "net_credit_unpaid", "") != 0 {
		t.Fatal("a fault before the deadline counted from a late grant")
	}
	q.snap.NetEnd.Seen = due + 10
	q.creditDueLocked()
	if countEventsLocked(q, "net_credit_unpaid", "") != 1 {
		t.Fatal("no fault at the deadline counted from a late grant")
	}
}

// TestSharesInput: a try whose coin shares an outpoint with the paying
// try's coin is never ended.
func TestSharesInput(t *testing.T) {
	t.Parallel()
	a := &openRec{Inputs: []inputRec{{Tx: "aa", Vout: 0}, {Tx: "bb", Vout: 1}}}
	b := &openRec{Inputs: []inputRec{{Tx: "bb", Vout: 1}}}
	c := &openRec{Inputs: []inputRec{{Tx: "bb", Vout: 2}}}
	if !sharesInput(a, b) || sharesInput(a, c) || sharesInput(nil, a) || sharesInput(a, nil) {
		t.Fatal("sharesInput")
	}
}
