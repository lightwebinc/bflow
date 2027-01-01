package station

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// reconnect connects a star half again, to its host's lane now.
func (s *star) reconnect(hf *starHalf) {
	s.t.Helper()
	if hf.conn != nil {
		hf.conn.Close()
	}
	var err error
	if hf.conn, err = hf.payer.Connect(s.ctx, hf.to.h.Server().Addr()); err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(hf.conn.Close)
}

// noticeOf is the peer's close notice a paid half holds.
func noticeOf(st *Station) *netClose {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.snap.NetCloseNotice
}

// TestCloseBeforePairing: a station closes a link in its first period,
// before the neighbor has proposed its own half: the neighbor is told at
// once, across a restart of the closing station too, and once the
// neighbor's half comes up both stations close through the same period.
func TestCloseBeforePairing(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		s := newStar(t, nil)
		hx, p1 := s.x.h, s.p["p1"]
		// A fresh link: X's new half is accepted by P1, whose own is not
		// proposed yet.
		x, _ := hx.Link("p1")
		y, _ := p1.h.Link("x")
		for _, st := range []*Station{x.Pays, x.Paid, y.Pays, y.Paid} {
			st.mu.Lock()
			st.snap.Closed = true
			st.mu.Unlock()
		}
		mk := func(hf *starHalf) *starHalf {
			n := *hf
			n.c, n.conn = renewed(t, hf.c), nil
			n.pcfg.Contract, n.pcfg.StatePath = n.c, hf.pcfg.StatePath+".new"
			var err error
			if n.payer, err = NewPayer(n.pcfg); err != nil {
				t.Fatal(err)
			}
			return &n
		}
		out, in := mk(s.out["p1"]), mk(s.in["p1"])
		if err := hx.Attach("p1", out.payer); err != nil {
			t.Fatal(err)
		}
		if err := hx.CloseNeighbor(s.ctx, "p1", "early"); !errors.Is(err, ErrNotYet) {
			t.Fatalf("close of a half not accepted: %v", err)
		}
		s.reconnect(out)
		if err := out.payer.WaitFor(s.ctx, func(in Info) bool { return in.Status == StatusAccepted }); err != nil {
			t.Fatal(err)
		}
		if err := hx.CloseNeighbor(s.ctx, "p1", "early"); err != nil {
			t.Fatal(err)
		}
		told := p1.h.Server().Station(out.c.ChannelID)
		waitNotice := func(what string) {
			for end := time.Now().Add(20 * time.Second); noticeOf(told) == nil; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatalf("%s: the neighbor was never told", what)
				}
			}
			if n := noticeOf(told); n.Period != 1 || n.Reason != "early" {
				t.Fatalf("%s: notice %+v", what, n)
			}
		}
		waitNotice("at once")
		if restart {
			// Told again by the restarted half's own steps, still alone.
			out.conn.Close()
			told.mu.Lock()
			told.snap.NetCloseNotice = nil
			told.mu.Unlock()
			st, err := Restore(s.ctx, out.pcfg)
			if err != nil {
				t.Fatal(err)
			}
			out.payer = st
			hx.mu.Lock()
			hx.byName["p1"].pays = st
			hx.mu.Unlock()
			s.reconnect(out)
			if err := hx.StepNeighbor(s.ctx, "p1"); !errors.Is(err, ErrNotYet) {
				t.Fatalf("step unpaired: %v", err)
			}
			waitNotice("after a restart")
		}
		if err := p1.h.Attach("x", in.payer); err != nil {
			t.Fatal(err)
		}
		s.reconnect(in)
		s.out["p1"].conn.Close()
		s.in["p1"].conn.Close()
		s.out["p1"], s.in["p1"] = out, in
		s.step()
		_, end, _ := summary.PeriodBounds(out.c, 1)
		s.clock.Set(end.Add(3 * time.Second))
		for i := 0; i < 5; i++ {
			s.step()
		}
		for name, st := range map[string]*Station{"x pays": out.payer, "x is paid": out.paid(t), "p1 pays": in.payer, "p1 is paid": in.paid(t)} {
			if !st.Info().Closed {
				t.Fatalf("restart %v: %s: not closed; events %+v", restart, name, st.Events())
			}
		}
		if a, b := out.payer.snap.NetClose.Period, in.payer.snap.NetClose.Period; a != 1 || b != 1 {
			t.Fatalf("final periods %d and %d", a, b)
		}
	}
}

// TestNetNoWholePeriodRefused: a net-settle contract that ends before its
// first period does settles nothing, and a close of it could name no final
// period to the peer: neither side takes it.
func TestNetNoWholePeriodRefused(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	c := renewed(t, s.in["p1"].c)
	c.ExpiresAt = c.Start().Add(c.Period() / 2).UTC().Format("2006-01-02T15:04:05Z")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg := s.in["p1"].pcfg
	cfg.Contract, cfg.StatePath = c, ""
	if _, err := NewPayer(cfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("proposed: %v", err)
	}
	q := s.x.h.Server().cfg
	if err := q.assent(c, contract.RolePayee, true); !errors.Is(err, ErrConfig) {
		t.Fatalf("accepted: %v", err)
	}
}

// TestCloseNoticeAfterLongOutage: the lanes drop with the close and come
// back only after the station stopped sending its notice every step. The
// peer is told on the new connection, and closes.
func TestCloseNoticeAfterLongOutage(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	l.ab.link.Close()
	l.ba.link.Close()
	if err := l.stA.Close(l.ctx, "early"); err != nil {
		t.Fatal(err)
	}
	l.down(20)
	if bound, ok := l.stA.Pays.netResendBoundLocked(); !ok || !l.clock.Now().After(bound) {
		t.Fatalf("the outage ends before the resend bound %v", bound)
	}
	l.up()
	notices := 0
	l.stA.Pays.mu.Lock()
	l.stA.Pays.sendTap = func(typ string, _ []byte) bool {
		if typ == channel.TypeClose {
			notices++
		}
		return false
	}
	l.stA.Pays.mu.Unlock()
	for i := 0; i < 30; i++ {
		l.clock.Set(l.clock.Now().Add(time.Second))
		l.step()
	}
	if notices == 0 {
		t.Fatal("no notice on the new connection")
	}
	for name, st := range map[string]*Station{"a pays": l.stA.Pays, "a is paid": l.stA.Paid, "b pays": l.stB.Pays, "b is paid": l.stB.Paid} {
		if !st.Info().Closed {
			t.Fatalf("%s: not closed: %+v", name, st.Events())
		}
	}
	// Past the bound, once on each new connection and no more.
	bound, _ := l.stA.Pays.netResendBoundLocked()
	l.clock.Set(bound.Add(time.Minute))
	l.step()
	for i := 0; i < 2; i++ {
		l.ab.link.Close()
		l.ba.link.Close()
		l.up()
		before := notices
		l.step()
		l.step()
		if notices != before+1 {
			t.Fatalf("%d notices on a connection after the bound", notices-before)
		}
	}
	a, _ := l.stA.NetThrough()
	b, _ := l.stB.NetThrough()
	if a != b || a != l.stA.Pays.snap.NetClose.Period {
		t.Fatalf("closed through %d and %d, final period %d", a, b, l.stA.Pays.snap.NetClose.Period)
	}
}

// TestCloseNoticeLostPastBound: on a lane that stays up, every close notice
// A sends is lost until past its resend bound (B refused them as stale, say,
// its clock being wrong). A goes on telling B twice a credit window, so B
// hears of the close on the same connection once notices get through again,
// and A then says no more than it owes an answer.
func TestCloseNoticeLostPastBound(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	var drop atomic.Bool
	drop.Store(true)
	sent := 0
	a := l.stA.Pays
	a.mu.Lock()
	a.sendDrop = func(typ string) bool {
		if typ != channel.TypeClose {
			return false
		}
		sent++
		return drop.Load()
	}
	a.mu.Unlock()
	read := func() (notices int, conns uint64, past bool) {
		a.mu.Lock()
		defer a.mu.Unlock()
		bound, ok := a.netResendBoundLocked()
		return sent, a.attaches, ok && a.now().After(bound)
	}
	if err := l.stA.Close(l.ctx, "early"); err != nil {
		t.Fatal(err)
	}
	cw := enforce.TermsOf(l.ab.c).CreditWindow()
	pass := func(windows int) { // half a credit window a step
		for i := 0; i < 2*windows; i++ {
			l.clock.Set(l.clock.Now().Add(cw / 2))
			l.step()
		}
	}
	for i := 0; ; i++ {
		if _, _, past := read(); past {
			break
		}
		if i > 100 {
			t.Fatal("the resend bound never passes")
		}
		pass(1)
	}
	before, conns, _ := read()
	pass(4)
	if n, _, _ := read(); n-before != 8 {
		t.Fatalf("%d notices in 4 credit windows past the bound, want 8", n-before)
	}
	if noticeOf(l.stB.Paid) != nil {
		t.Fatal("B was told: the test proves nothing")
	}
	drop.Store(false)
	pass(1)
	if n := noticeOf(l.stB.Paid); n == nil || n.Period != closePeriod(l.stA) || closePeriod(l.stB) == 0 {
		t.Fatalf("B does not close: notice %+v, its final period %d", n, closePeriod(l.stB))
	}
	before, now, _ := read()
	if now != conns {
		t.Fatal("the lane was connected again")
	}
	pass(20)
	if n, _, _ := read(); n-before > maxCloseAnswers {
		t.Fatalf("%d notices to a peer that has answered", n-before)
	}
	// B recorded a period past A's final one while it was not told, and A
	// has closed and records nothing more: B closes through its own last.
	if !l.stB.Pays.Info().Closed || !l.stB.Paid.Info().Closed {
		t.Fatalf("B stays open: A's final period %d, B's %d; %+v", closePeriod(l.stA), closePeriod(l.stB), l.stB.Pays.Events())
	}
	through, _ := l.stB.NetThrough()
	if got := closePeriod(l.stB); got <= closePeriod(l.stA) || got != through {
		t.Fatalf("B closed through %d, recorded through %d, A's final period %d", got, through, closePeriod(l.stA))
	}
	for _, v := range append(l.stA.Ledger(), l.stB.Ledger()...) {
		if v.State == netOwe {
			t.Fatalf("closed with period %d owed: %+v", v.Period, v)
		}
	}
}
