package station

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
)

// dropSend loses what st sends and drop names.
func dropSend(st *Station, drop func(typ string) bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.sendDrop = drop
}

// windows passes n credit windows, half a one a step.
func (l *netLink) windows(n int) {
	l.t.Helper()
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	for i := 0; i < 2*n; i++ {
		l.clock.Set(l.clock.Now().Add(cw / 2))
		l.step()
	}
}

// allPaid checks both stations closed through want, each period on both
// ledgers, final, and nothing said unpaid.
func (l *netLink) allPaid(want uint64) {
	l.t.Helper()
	l.closedThrough(want)
	first := uint64(1)
	if want > maxNetDone {
		first = want - maxNetDone + 1 // older final periods are not kept
	}
	for name, s := range map[string]Sovereign{"A": l.stA, "B": l.stB} {
		in := s.Pays.Info()
		if in.NetOwed.Periods != 0 || in.NetOwing.Periods != 0 {
			l.t.Fatalf("%s: unpaid: owed %+v, owing %+v; %+v", name, in.NetOwed, in.NetOwing, s.Ledger())
		}
		for p := first; p <= want; p++ {
			if v := l.view(s, p); v.State != netSettled && v.State != netNone {
				l.t.Fatalf("%s: period %d is %s", name, p, v.State)
			}
		}
	}
}

// TestCloseLatePeriodsPaid: A closes and none of its notices reach B until A
// has closed, so B records periods past A's final one. Both stations metered
// them, so once B is told, A records them too and each is paid, whoever
// owes them.
func TestCloseLatePeriodsPaid(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		ab, ba uint64
		lost   bool // B's summaries of the last period are lost too, until A has closed
	}{
		"A owes": {900_000, 300_000, false}, "B owes": {300_000, 900_000, false},
		"A owes, summary lost": {900_000, 300_000, true}, "B owes, summary lost": {300_000, 900_000, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newNetLink(t, nil)
			l.next(900_000, 300_000)
			var drop, dropSum atomic.Bool
			drop.Store(true)
			dropSend(l.stA.Pays, func(typ string) bool { return typ == channel.TypeClose && drop.Load() })
			for _, st := range []*Station{l.stB.Pays, l.stB.Paid} {
				dropSend(st, func(typ string) bool { return typ == lane.TypeMeterSummary && dropSum.Load() })
			}
			if err := l.stA.Close(l.ctx, "early"); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 12 && !l.stA.Pays.Info().Closed; i++ {
				dropSum.Store(tc.lost && i > 0)
				l.next(tc.ab, tc.ba)
			}
			final := closePeriod(l.stA)
			through, _ := l.stB.Pays.ledgerThrough()
			if !l.stA.Pays.Info().Closed || through <= final {
				t.Fatalf("A closed %v through %d, B recorded through %d: the test proves nothing", l.stA.Pays.Info().Closed, final, through)
			}
			dropSum.Store(false)
			drop.Store(false)
			l.windows(20)
			if got := closePeriod(l.stB); got < through {
				t.Fatalf("B closed through %d and had recorded through %d", got, through)
			}
			l.allPaid(closePeriod(l.stB))
		})
	}
}

// ledgerThrough is the last period recorded and the position there.
func (s *Station) ledgerThrough() (uint64, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next, pos, _ := s.netNextLocked()
	return next - 1, pos
}

// lastClose is the last close event of st.
func lastClose(st *Station) string {
	out := ""
	for _, e := range st.Events() {
		if e.Kind == "close" {
			out = e.Detail
		}
	}
	return out
}

// TestCloseSaysPeerOwes: A cannot record the later periods any more (it has
// returned credit), so it pays nothing for them. B closes all the same and
// says so, in its log and in Info; the periods stay on its ledger.
func TestCloseSaysPeerOwes(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	var drop atomic.Bool
	drop.Store(true)
	dropCloses(l.stA, &drop)
	if err := l.stA.Close(l.ctx, "early"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12 && !l.stA.Pays.Info().Closed; i++ {
		l.next(900_000, 300_000)
	}
	a, b := l.stA.Pays, l.stB.Pays
	a.mu.Lock()
	a.snap.NetReturns = []netReturn{{N: 1, Announced: true}}
	a.mu.Unlock()
	final := closePeriod(l.stA)
	through, _ := b.ledgerThrough()
	want := NetUnpaid{First: final + 1, Last: through}
	for p := final + 1; p <= through; p++ {
		want.Periods++
		want.Sat += l.view(l.stB, p).Sat
	}
	if want.Periods == 0 || want.Sat == 0 {
		t.Fatalf("A closed through %d, B recorded through %d: the test proves nothing", final, through)
	}
	drop.Store(false)
	l.windows(20)
	in := b.Info()
	if !in.Closed || closePeriod(l.stB) != through || in.NetOwed != want || in.NetOwing.Periods != 0 {
		t.Fatalf("closed %v through %d, unpaid %+v, want through %d and %+v", in.Closed, closePeriod(l.stB), in.NetOwed, through, want)
	}
	if got := lastClose(b); !strings.Contains(got, "the peer has not paid "+want.String()) || strings.Contains(got, "settled") {
		t.Fatalf("said %q", got)
	}
	if countEvents(a, "net_close_refused", "are not paid") != 1 {
		t.Fatalf("A says nothing of it: %+v", a.Events())
	}
}

// TestCloseSaysOwnUnmined: B closes while its own last payment is not mined:
// it says so, and says when everything is paid.
func TestCloseSaysOwnUnmined(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(300_000, 900_000)
	b := l.stB.Pays
	b.mu.Lock()
	b.cfg.Policy.MineOnBroadcast = false
	b.mu.Unlock()
	if err := l.stB.Close(l.ctx, "early"); err != nil {
		t.Fatal(err)
	}
	l.next(300_000, 900_000)
	for i := 0; i < 20 && !b.Info().Closed; i++ {
		l.clock.Set(l.clock.Now().Add(time.Second))
		l.step()
	}
	in := b.Info()
	if !in.Closed || in.NetOwing.Periods != 1 || in.NetOwing.Sat == 0 || in.NetOwed.Periods != 0 {
		t.Fatalf("closed %v, owing %+v, owed %+v", in.Closed, in.NetOwing, in.NetOwed)
	}
	if got := lastClose(b); !strings.Contains(got, "this station's payment of "+in.NetOwing.String()+" is not mined") {
		t.Fatalf("said %q", got)
	}
	l.mine(netBury + 1)
	l.step()
	if in := b.Info(); in.NetOwing.Periods != 0 || countEvents(b, "net_unpaid", "every period metered before the close is recorded and paid now") != 1 {
		t.Fatalf("owing %+v; %+v", in.NetOwing, b.Events())
	}
}

// TestClosePartitionPaysAll: A is told of B's later final period and takes
// it, and its answer never reaches B: the lanes are down for a while. However
// long, B does not take the silence for A standing by its first period, and
// both pay every period once the lanes are back.
func TestClosePartitionPaysAll(t *testing.T) {
	t.Parallel()
	for _, windows := range []int{2, 6, 12, 40} {
		l := newNetLink(t, nil)
		l.next(900_000, 300_000)
		l.clock.Set(l.clock.Now().Add(30 * time.Second))
		var dropClose, mute atomic.Bool
		dropClose.Store(true)
		for _, st := range []*Station{l.stA.Pays, l.stA.Paid} {
			dropSend(st, func(typ string) bool {
				switch {
				case mute.Load():
					return true
				case typ != channel.TypeClose:
					return false
				case dropClose.Load():
					return true
				}
				mute.Store(true) // this notice gets through, nothing after it
				return false
			})
		}
		if err := l.stA.Close(l.ctx, "early"); err != nil {
			t.Fatal(err)
		}
		l.next(300_000, 900_000)
		l.next(300_000, 900_000)
		dropClose.Store(false)
		l.step()
		mute.Store(true)
		l.down(1)
		cw := enforce.TermsOf(l.ab.c).CreditWindow()
		for i := 0; i < 2*windows; i++ {
			l.clock.Set(l.clock.Now().Add(cw / 2))
			for _, h := range []*netHalf{l.ab, l.ba} {
				h.sv.Step(l.ctx)
				h.payer.Step(l.ctx)
			}
			for _, s := range []Sovereign{l.stA, l.stB} {
				if err := s.Step(l.ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		if l.stB.Pays.Info().Closed {
			t.Fatalf("%d windows: B closed on A's silence, through %d; A's final period is %d", windows, closePeriod(l.stB), closePeriod(l.stA))
		}
		for _, st := range []*Station{l.stA.Pays, l.stA.Paid} {
			dropSend(st, nil)
		}
		l.up()
		l.allPaid(4)
	}
}

// TestCloseEndsWithoutPeer: the peer never comes back. The close ends at
// the contract's end, with what was recorded, or with nothing recorded.
func TestCloseEndsWithoutPeer(t *testing.T) {
	t.Parallel()
	for _, recorded := range []uint64{0, 2} {
		l := newNetLink(t, endsAfter(90))
		for p := uint64(0); p < recorded; p++ {
			l.next(300_000, 900_000)
		}
		b := l.stB.Pays
		if err := l.stB.AskClose("early"); err != nil {
			t.Fatal(err)
		}
		l.ab.link.Close()
		l.ba.link.Close()
		step := func(at time.Time) {
			l.clock.Set(at)
			for _, h := range []*netHalf{l.ab, l.ba} {
				h.sv.Step(l.ctx)
				h.payer.Step(l.ctx)
			}
			if err := l.stB.Step(l.ctx); err != nil {
				t.Fatal(err)
			}
		}
		end := l.ab.c.End()
		step(end.Add(-time.Second))
		if b.Info().Closed {
			t.Fatalf("recorded %d: closed before the contract's end: %+v", recorded, b.Events())
		}
		// At once, but for the periods still to close on its own meter.
		for i := 0; i < 5; i++ {
			step(end.Add(time.Duration(i) * time.Second))
		}
		in := b.Info()
		if !in.Closed || !l.stB.Paid.Info().Closed {
			t.Fatalf("recorded %d: still open at the contract's end: %+v", recorded, b.Events())
		}
		if n, _ := b.ledgerThrough(); n != recorded {
			t.Fatalf("recorded through %d, want %d", n, recorded)
		}
		open := NetUnpaid{Periods: 1, First: recorded + 1, Last: recorded + 1}
		if in.NetOpen != open || !strings.Contains(lastClose(b), fmt.Sprintf("period %d is not recorded", recorded+1)) {
			t.Fatalf("recorded %d: open %+v, said %q", recorded, in.NetOpen, lastClose(b))
		}
		if ns, err := StateNet(l.ba.pcfg.StatePath); err != nil || ns.Open != 1 || !ns.Closed || LedgerFinal(b) {
			t.Fatalf("recorded %d: the state file says %+v, %v", recorded, ns, err)
		}
	}
}

// alone steps both stations with the lanes down, every half minute for d.
func (l *netLink) alone(d time.Duration) {
	l.t.Helper()
	for end := l.clock.Now().Add(d); l.clock.Now().Before(end); {
		l.clock.Set(l.clock.Now().Add(30 * time.Second))
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		for _, s := range []Sovereign{l.stA, l.stB} {
			if err := s.Step(l.ctx); err != nil {
				l.t.Fatal(err)
			}
		}
	}
}

// restartBoth restores every half of both stations from its state file (the
// lanes are down).
func (l *netLink) restartBoth() {
	l.t.Helper()
	for i, h := range []*netHalf{l.ab, l.ba} {
		h.sv.Close()
		cfg, dir := h.sv.cfg, filepath.Join(filepath.Dir(h.pcfg.StatePath), []string{"a-b", "b-a"}[i]+"-payee")
		var err error
		if h.sv, err = NewServer(l.ctx, cfg, dir); err != nil {
			l.t.Fatal(err)
		}
		if err := h.sv.Listen("127.0.0.1:0"); err != nil {
			l.t.Fatal(err)
		}
		if h.payer, err = Restore(l.ctx, h.pcfg); err != nil {
			l.t.Fatal(err)
		}
	}
	l.stA = Sovereign{Pays: l.ab.payer, Paid: l.ba.payee(l.t)}
	l.stB = Sovereign{Pays: l.ba.payer, Paid: l.ab.payee(l.t)}
}

// TestCloseEndThenPeerReturns: the lanes are down over the contract's end
// while a close is under way. Each station closes alone, says which periods
// are not recorded, and once the lanes are back every period through the
// final one asked for is recorded and paid by both, across a restart too.
func TestCloseEndThenPeerReturns(t *testing.T) {
	t.Parallel()
	type tcase struct {
		name    string
		ends    uint64 // the contract's minute of end; its last period is one less
		back    time.Duration
		both    bool // both asked to close at the last period; else A alone, B not told
		restart bool
		// lost: A's payee half has reconciled period 3 and its own summary of
		// it never came to B before the lanes went down. B's paying half,
		// closed by then, sends its own again, which A answers.
		lost bool
	}
	var cases []tcase
	for _, both := range []bool{true, false} {
		for _, back := range []time.Duration{3 * time.Minute, 6 * time.Minute, 2 * time.Hour} {
			cases = append(cases, tcase{"", 8, back, both, false, false}, tcase{"", 8, back, both, true, false})
		}
	}
	// More periods than a peer keeps ahead of the last one reconciled.
	cases = append(cases, tcase{"", 90, 6 * time.Minute, true, false, false}, tcase{"", 90, 6 * time.Minute, true, true, false})
	cases = append(cases, tcase{"", 8, 6 * time.Minute, true, false, true})
	for _, tc := range cases {
		t.Run(fmt.Sprintf("end %d back %s both %v restart %v lost %v", tc.ends, tc.back, tc.both, tc.restart, tc.lost), func(t *testing.T) {
			if tc.ends > 64 {
				sizeTest(t)
			}
			t.Parallel()
			var end time.Time
			l := newNetLink(t, func(c *contract.Contract) {
				end = c.Start().Add(time.Duration(tc.ends) * time.Minute)
				c.ExpiresAt = end.UTC().Format("2006-01-02T15:04:05Z")
			})
			last := lastPeriod(l.ab.c)
			final := uint64(3)
			l.next(900_000, 300_000)
			if tc.both {
				final = last
				for _, s := range []Sovereign{l.stA, l.stB} {
					s.Pays.mu.Lock()
					s.Pays.snap.NetClose = &netClose{At: fmtTime(l.clock.Now()), Reason: "end", Period: last, Own: true}
					s.Pays.mu.Unlock()
				}
			}
			l.next(900_000, 300_000)
			if tc.lost {
				var lose atomic.Bool
				lose.Store(true)
				q := l.stA.Paid
				q.mu.Lock()
				q.closeDrop = lose.Load
				q.sendDrop = func(typ string) bool { return lose.Load() && typ == lane.TypeMeterSummary }
				q.mu.Unlock()
				l.next(900_000, 300_000)
				lose.Store(false)
				if got, lacks := q.Info().Reconciled, l.stB.Pays.Info().Reconciled; got != 3 || lacks != 2 {
					t.Fatalf("reconciled through %d and %d, want 3 and 2", got, lacks)
				}
			}
			l.ab.link.Close()
			l.ba.link.Close()
			if !tc.both {
				if err := l.stA.AskClose("early"); err != nil {
					t.Fatal(err)
				}
			}
			l.down(int(last - l.period)) //nolint:gosec // a few periods
			l.alone(end.Add(tc.back).Sub(l.clock.Now()))
			a := l.stA.Pays
			if in := a.Info(); in.Closed {
				first := uint64(3)
				if tc.lost {
					first++ // A recorded period 3
				}
				want := NetUnpaid{Periods: int(final - first + 1), First: first, Last: final} //nolint:gosec // a few periods
				if in.NetOpen != want || strings.Contains(lastClose(a), "is paid") || in.Unpaid() == "" {
					t.Fatalf("open %+v, want %+v; said %q", in.NetOpen, want, lastClose(a))
				}
			} else if !tc.both || tc.back > 5*time.Minute {
				t.Fatalf("A is open %s after the contract's end", tc.back)
			}
			if tc.restart {
				l.restartBoth()
				if in := l.stA.Pays.Info(); in.Closed && in.NetOpen.Periods == 0 {
					t.Fatal("the restart lost the open periods")
				}
			}
			l.up()
			for i := 0; i < 60; i++ {
				l.clock.Set(l.clock.Now().Add(30 * time.Second))
				l.step()
			}
			l.allPaid(final)
			for name, s := range map[string]Sovereign{"A": l.stA, "B": l.stB} {
				if in := s.Pays.Info(); in.NetOpen.Periods != 0 || in.Unpaid() != "" {
					t.Fatalf("%s: still open: %+v, %q", name, in.NetOpen, in.Unpaid())
				}
			}
		})
	}
}

// TestCloseMetersBeforeItEnds: a station whose meter record is late closes at
// the contract's end only once it has metered its periods, as nothing is
// metered after.
func TestCloseMetersBeforeItEnds(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, endsAfter(90))
	l.next(300_000, 900_000)
	if err := l.stB.AskClose("early"); err != nil {
		t.Fatal(err)
	}
	l.ab.link.Close()
	l.ba.link.Close()
	b, q := l.stB.Pays, l.stB.Paid
	// No step since: nothing past period 1 is metered when the end comes.
	l.clock.Set(l.ab.c.End())
	if err := l.stB.Step(l.ctx); err != nil {
		t.Fatal(err)
	}
	if b.Info().Closed {
		t.Fatal("closed before period 2 was metered")
	}
	l.clock.Set(l.ab.c.End().Add(3 * time.Second))
	l.stepOne(l.stB)
	if in := b.Info(); in.Closed {
		t.Fatalf("closed with its meter at period %d of 90", in.MeterClosed)
	}
	l.stepOne(l.stB)
	if in := b.Info(); !in.Closed || in.NetOpen.Periods != 1 || q.Info().MeterClosed < 90 {
		t.Fatalf("closed %v, open %+v, metered %d", in.Closed, in.NetOpen, q.Info().MeterClosed)
	}
}

// TestLateFinalTakesWrittenOffCredit: B has a little credit at A and uses it
// in a period A does not record before it has closed and written that credit
// off. A records the period late and takes the payment, less the credit.
func TestLateFinalTakesWrittenOffCredit(t *testing.T) {
	t.Parallel()
	const credit = 10
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	var drop atomic.Bool
	drop.Store(true)
	dropCloses(l.stA, &drop)
	if err := l.stA.Close(l.ctx, "early"); err != nil {
		t.Fatal(err)
	}
	a, b := l.stA.Pays, l.stB.Pays
	l.next(300_000, 900_000)
	a.mu.Lock()
	a.snap.NetCreditPeer, a.snap.NetCreditTotal = credit, credit
	a.mu.Unlock()
	b.mu.Lock()
	b.snap.NetCreditOwn = credit
	b.mu.Unlock()
	for i := 0; i < 12 && !a.Info().Closed; i++ {
		l.next(300_000, 900_000)
	}
	a.mu.Lock()
	off := a.snap.NetWrittenOffPeer
	a.mu.Unlock()
	if off != credit {
		t.Fatalf("A wrote off %d: the test proves nothing", off)
	}
	drop.Store(false)
	l.windows(20)
	l.allPaid(closePeriod(l.stB))
	a.mu.Lock()
	defer a.mu.Unlock()
	used := uint64(0)
	for _, r := range a.snap.NetDone {
		if !r.Self {
			used += r.Used
		}
	}
	if used != credit || a.snap.NetWrittenOffPeer != 0 || a.snap.NetCreditPeer != 0 {
		t.Fatalf("used %d of %d, %d still written off, %d open", used, credit, a.snap.NetWrittenOffPeer, a.snap.NetCreditPeer)
	}
}
