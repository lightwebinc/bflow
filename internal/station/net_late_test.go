package station

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	for name, s := range map[string]Sovereign{"A": l.stA, "B": l.stB} {
		in := s.Pays.Info()
		if in.NetOwed.Periods != 0 || in.NetOwing.Periods != 0 {
			l.t.Fatalf("%s: unpaid: owed %+v, owing %+v; %+v", name, in.NetOwed, in.NetOwing, s.Ledger())
		}
		for p := uint64(1); p <= want; p++ {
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
	if in := b.Info(); in.NetOwing.Periods != 0 || countEvents(b, "net_unpaid", "every period recorded before the close is paid now") != 1 {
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
		l := newNetLink(t, nil)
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
		step(end)
		in := b.Info()
		if !in.Closed || !l.stB.Paid.Info().Closed {
			t.Fatalf("recorded %d: still open at the contract's end: %+v", recorded, b.Events())
		}
		if n, _ := b.ledgerThrough(); n != recorded {
			t.Fatalf("recorded through %d, want %d", n, recorded)
		}
	}
}
