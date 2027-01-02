package station

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/summary"
)

// endsAfter ends a contract min minutes after its start.
func endsAfter(min int) func(c *contract.Contract) {
	return func(c *contract.Contract) {
		c.ExpiresAt = c.Start().Add(time.Duration(min) * time.Minute).UTC().Format("2006-01-02T15:04:05Z")
	}
}

// stepOne is one pass of a daemon over one station: its halves, then it.
func (l *netLink) stepOne(s Sovereign) {
	l.t.Helper()
	s.Paid.Step(l.ctx)
	s.Pays.Step(l.ctx)
	if err := s.Step(l.ctx); err != nil {
		l.t.Fatal(err)
	}
}

// TestCloseWaitsForOwnMeter: A is down from period 3 to past the contract's
// end, more periods than one step closes, and its first steps come before
// its lanes. Its close waits until it has closed them all, so each is
// recorded and paid by both: also when A asked for an early close and B, not
// told, for a later one.
func TestCloseWaitsForOwnMeter(t *testing.T) {
	t.Parallel()
	for _, early := range []bool{false, true} {
		t.Run(fmt.Sprintf("early %v", early), func(t *testing.T) {
			t.Parallel()
			l := newNetLink(t, endsAfter(90))
			last := lastPeriod(l.ab.c)
			final := last
			l.next(900_000, 300_000)
			l.next(900_000, 300_000)
			l.ab.link.Close()
			l.ba.link.Close()
			if early {
				if err := l.stA.AskClose("early"); err != nil {
					t.Fatal(err)
				}
				final = 80
			} else {
				for _, s := range []Sovereign{l.stA, l.stB} {
					s.Pays.mu.Lock()
					s.Pays.snap.NetClose = &netClose{At: fmtTime(l.clock.Now()), Reason: "end", Period: last, Own: true}
					s.Pays.mu.Unlock()
				}
			}
			// Use in a period past the first 64 after A's last.
			used := l.period + 68
			l.ab.cum += 900_000
			l.ba.cum += 300_000
			use := func(s Sovereign) {
				t.Helper()
				for _, x := range []struct {
					st  *Station
					h   *netHalf
					use uint64
				}{{l.ab.payer, l.ab, 900_000}, {l.ab.payee(t), l.ab, 900_000}, {l.ba.payer, l.ba, 300_000}, {l.ba.payee(t), l.ba, 300_000}} {
					if x.st != s.Pays && x.st != s.Paid {
						continue
					}
					if _, err := x.st.Ingest(netReading(x.h.c, used, x.h.cum, x.use)); err != nil {
						t.Fatal(err)
					}
				}
			}
			for l.period < last {
				l.period++
				if l.period == used {
					use(l.stB)
				}
				if early && l.period == final {
					if err := l.stB.AskClose("late"); err != nil {
						t.Fatal(err)
					}
				}
				_, end, _ := summary.PeriodBounds(l.ab.c, l.period)
				l.clock.Set(end.Add(3 * time.Second))
				l.stepOne(l.stB)
			}
			l.clock.Set(l.ab.c.End().Add(10 * time.Minute))
			a := l.stA.Pays
			for i := 0; i < 3; i++ {
				l.clock.Set(l.clock.Now().Add(time.Second))
				l.stepOne(l.stA)
				if i == 0 && !a.Info().Closed {
					use(l.stA)
				}
				if in := a.Info(); in.Closed && in.MeterClosed < last {
					t.Fatalf("step %d: closed with its meter at period %d of %d; %s", i+1, in.MeterClosed, last, lastClose(a))
				}
			}
			if !a.Info().Closed {
				t.Fatal("A did not close without its peer")
			}
			l.up()
			for i := 0; i < 60; i++ {
				l.clock.Set(l.clock.Now().Add(30 * time.Second))
				l.step()
			}
			l.allPaid(final)
			if v, w := l.view(l.stA, used), l.view(l.stB, used); v.Sat == 0 || v.Txid == "" || v.Txid != w.Txid {
				t.Fatalf("period %d: %+v, %+v", used, v, w)
			}
			// The log never takes back that all is paid.
			said := ""
			for _, e := range a.Events() {
				if e.Kind != "net_unpaid" {
					continue
				}
				if said != "" {
					t.Fatalf("said %q, then %q", said, e.Detail)
				}
				if strings.Contains(e.Detail, "paid now") {
					said = e.Detail
				}
			}
			if said == "" {
				t.Fatal("never said that all is paid")
			}
		})
	}
}

// TestCloseOpenPeriodsCounted: a link that closed without its peer counts
// every period through its final one as open, those its meter never closed
// included.
func TestCloseOpenPeriodsCounted(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	a := l.stA.Pays
	a.mu.Lock()
	defer a.mu.Unlock()
	a.snap.Closed, a.snap.NetClose = true, &netClose{Period: 5, Own: true, Gone: true}
	if got, want := a.netOpenLocked(), (NetUnpaid{Periods: 4, First: 2, Last: 5}); got != want {
		t.Fatalf("open %+v, want %+v", got, want)
	}
}

// TestCloseResendsSlowly: A's summaries come through and B's do not, until
// A, closed, has sent its own again as often as it does at the usual pace.
// From then on both go on, at most once in four credit windows, and the link
// heals on the same connection once B's come through.
func TestCloseResendsSlowly(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, endsAfter(8))
	l.next(900_000, 300_000)
	l.ab.link.Close()
	l.ba.link.Close()
	for _, s := range []Sovereign{l.stA, l.stB} {
		s.Pays.mu.Lock()
		s.Pays.snap.NetClose = &netClose{At: fmtTime(l.clock.Now()), Reason: "end", Period: 7, Own: true}
		s.Pays.mu.Unlock()
	}
	l.down(6)
	l.alone(8 * time.Minute)
	for _, st := range []*Station{l.stB.Pays, l.stB.Paid} {
		dropSend(st, func(typ string) bool { return typ == lane.TypeMeterSummary })
	}
	l.up()
	a := l.stA.Pays
	sends := func() int {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.closedSends
	}
	halves := func() {
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		l.quiesce()
	}
	for i := 0; sends() < maxClosedSends; i++ {
		if i > 2*maxClosedSends*maxStallEvery {
			t.Fatalf("%d resends after %d steps", sends(), i)
		}
		halves()
	}
	// 50 steps in each of 24 credit windows: one resend in 200 to 264 steps,
	// 4 to 6 in all. The usual pace, every 64 steps, would make it 18.
	cw := a.resendSlow() / closeGiveWindows
	for i := 0; i < 24*50; i++ {
		l.clock.Set(l.clock.Now().Add(cw / 50))
		halves()
	}
	if n := sends() - maxClosedSends; n < 4 || n > 6 {
		t.Fatalf("%d more resends in 24 credit windows, want 4 to 6", n)
	}
	if a.Info().NetOpen.Periods == 0 {
		t.Fatal("A lacks nothing: the test proves nothing")
	}
	dropSend(l.stB.Pays, nil)
	dropSend(l.stB.Paid, nil)
	for i := 0; i < 600; i++ {
		l.clock.Set(l.clock.Now().Add(cw / 20))
		l.step()
		if a.Info().NetOpen.Periods == 0 && i > 20 && a.Info().Unpaid() == "" && l.stB.Pays.Info().Unpaid() == "" {
			break
		}
	}
	l.allPaid(7)
}

// TestCreditUsedPastIsKept: credit used in a period past the peer's final
// one is counted however many final periods follow. Such a period is not
// acknowledged, as the peer has not recorded it, and an unacknowledged
// period stays on the ledger. So the peer's statement gives it only once.
func TestCreditUsedPastIsKept(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	b := l.stB.Pays
	b.mu.Lock()
	defer b.mu.Unlock()
	const used = 300
	for p := uint64(2); p < 2+3*maxNetDone; p++ {
		r := &netRec{Period: p, Self: true, Sat: 600, State: netSettled, Txid: fmt.Sprintf("%064x", p)}
		if p == 2 {
			r.Used = used
		}
		b.netPutLocked(r)
	}
	body, err := (&channel.NetCreditOwed{FinalPeriod: 1, CreditSat: used}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	b.onNetCreditOwedLocked(body, []byte("{}"))
	if b.snap.NetCreditOwn != 0 {
		t.Fatalf("%d sat of credit taken a second time", b.snap.NetCreditOwn)
	}
	// Acknowledged, they go: the peer has recorded them, so its statement
	// names a final period no earlier, and counts the credit used.
	for _, r := range b.snap.NetDone {
		r.Acked = true
	}
	b.trimDoneLocked()
	if len(b.snap.NetDone) != maxNetDone {
		t.Fatalf("%d final periods kept", len(b.snap.NetDone))
	}
	body, err = (&channel.NetCreditOwed{FinalPeriod: 1 + 3*maxNetDone, CreditSat: used, UsedSat: used}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	b.onNetCreditOwedLocked(body, []byte("{}"))
	if b.snap.NetCreditOwn != 0 {
		t.Fatalf("%d sat of credit taken a second time", b.snap.NetCreditOwn)
	}
}
