package station

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// linkMeter reads a half's records one a poll, from the first on, and let of
// them in all. It says where it is.
type linkMeter struct {
	hf     *ppHalf
	n, let int
	// creep is the end of the newest record of somebody else, which it reads
	// one of a step (crept: not yet in this one) before its own.
	creep time.Time
	crept bool
}

func (m *linkMeter) Poll(context.Context) ([]meter.Reading, error) {
	switch {
	case m.n == len(m.hf.readings):
		return nil, nil
	case m.crept:
		m.crept = false
		return nil, nil
	case m.n >= m.let:
		return nil, errNoAnswer
	}
	r := m.hf.readings[m.n]
	m.n++
	return []meter.Reading{linkReading(m.hf.link, m.hf.c, r.n, r.cum, r.delta)}, nil
}

func (m *linkMeter) Position() (meter.Position, bool) {
	if m.n == len(m.hf.readings) {
		return meter.Position{All: true}, true
	}
	if !m.creep.IsZero() {
		return meter.Position{Through: m.creep}, true
	}
	_, end, _ := summary.PeriodBounds(m.hf.c, uint64(m.n))
	return meter.Position{Through: end}, true
}

// ppMetered is a prepaid link whose four meters are read by Pollers. Use goes
// on while a station is down.
type ppMetered struct {
	*prepaidNet
	use  uint64
	pace map[*ppNode]int // records a step; 0: all there are, below: none
	ms   map[*Station]*Poller
	// Until busy, the meters of x read records of others, a little faster
	// than the clock.
	busy, creep time.Time
}

// tick passes d and steps what runs.
func (l *ppMetered) tick(d time.Duration) {
	l.t.Helper()
	l.clock.Set(l.clock.Now().Add(d))
	for {
		_, end, err := summary.PeriodBounds(l.halves[0].c, l.period+1)
		if err != nil || l.clock.Now().Before(end) || end.After(l.halves[0].c.End()) {
			break
		}
		l.period++
		for _, hf := range l.halves {
			hf.cum += l.use
			hf.readings = append(hf.readings, ppReading{l.period, hf.cum, l.use})
		}
	}
	l.connect()
	l.creep = l.creep.Add(d + 2*time.Second)
	for _, hf := range l.halves {
		for _, e := range []struct {
			n  *ppNode
			st *Station
		}{{hf.from, hf.payer}, {hf.to, hf.paid()}} {
			if e.n.h == nil || e.st == nil {
				continue
			}
			p := l.ms[e.st]
			if p == nil {
				m := &linkMeter{hf: hf}
				if e.st.Info().MeterClosed > 0 {
					m.n = int(e.st.Info().MeterClosed) //nolint:gosec // few
					m.let = m.n
				}
				p = NewPoller(m)
				l.ms[e.st] = p
			}
			m := p.a.(*linkMeter)
			if m.let += l.pace[e.n]; l.pace[e.n] == 0 {
				m.let = 1 << 20
			}
			m.let = max(m.let, 0)
			m.creep, m.crept = time.Time{}, false
			if e.n.name == "x" && l.clock.Now().Before(l.busy) {
				m.let, m.creep, m.crept = m.n, l.creep, true
			}
			for want := max(min(m.let, len(hf.readings)), m.n); ; {
				err := p.FeedStation(l.ctx, e.st)
				if m.n == want && p.out == nil && (p.read || err != nil || len(p.rest) > 0) {
					break
				}
			}
		}
	}
	for _, n := range l.live() {
		n.h.StepChannels(l.ctx)
	}
	l.quiesce()
	for _, n := range l.live() {
		for _, v := range n.h.Neighbors() {
			_ = n.h.StepNeighbor(l.ctx, v.Name)
		}
	}
	l.quiesce()
}

// run passes d in steps of 10 s and checks each.
func (l *ppMetered) run(d time.Duration, check func()) {
	l.t.Helper()
	for end := l.clock.Now().Add(d); l.clock.Now().Before(end); {
		l.tick(10 * time.Second)
		if check != nil {
			check()
		}
	}
}

// withhold loses every METER_SUMMARY of st: the one sent as a period closes,
// and each one sent again.
func withhold(st *Station) {
	drop(st, lane.TypeMeterSummary)
	st.mu.Lock()
	st.closeDrop = func() bool { return true }
	st.mu.Unlock()
}

func (l *ppMetered) restart(n *ppNode) { l.down(n); l.up(n) }

// TestPrepaidDowntime: station x of a link prepaid both ways is down for
// five periods, and reads one record every 10 s when it is back, over three
// more restarts. Its neighbor is not cut off for it, and each close, asked
// for or by expiry, pays for every period through its last one, in both
// directions. What does not answer is waited for no longer than documented.
func TestPrepaidDowntime(t *testing.T) {
	for _, name := range []string{"closed later", "closed when back", "closed while down", "expired while down",
		"neighbor signs nothing", "neighbor withholds", "dead meter", "busy meter", "neighbor gone"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := &ppMetered{use: 1_000_000, pace: map[*ppNode]int{}, ms: map[*Station]*Poller{}}
			l.prepaidNet = newPrepaidNet(t, prepaidOpts{mutate: func(c *contract.Contract) {
				switch name {
				case "expired while down", "neighbor withholds", "dead meter", "busy meter":
					c.ExpiresAt = canon.FormatTime(c.Start().Add(14 * time.Minute))
				}
			}})
			x, p1, in, out := l.nodes["x"], l.nodes["p1"], l.half("p1", "x"), l.half("x", "p1")
			funded := func(hf *ppHalf) {
				t.Helper()
				if q := hf.paid(); !q.Info().Closed && hf.gateOf(t) != enforce.ActionFunded {
					t.Fatalf("%s: %s: gate %s\n%s", l.clock.Now().Format(time.TimeOnly), hf.link, hf.gateOf(t), ppDump(q))
				}
			}
			l.start()
			l.mine(3)
			l.run(10*time.Minute, func() { funded(in); funded(out) })
			l.down(x)
			l.run(time.Minute, nil)
			if name == "closed while down" {
				l.closeAll("p1")
			}
			l.run(4*time.Minute+30*time.Second, nil)
			l.pace[x] = 1
			if name == "dead meter" {
				l.pace[x] = -1
			}
			hold := SilentHold(in.c)
			limit := 2*hold + in.payer.closeOverdue() + time.Minute
			if name == "busy meter" {
				l.pace[x] = 0
				l.creep, l.busy = in.c.Start(), l.clock.Now().Add(limit)
				limit *= 2
			}
			l.up(x)
			back := l.clock.Now()
			switch name {
			case "closed when back":
				l.closeAll("x")
			case "neighbor signs nothing":
				drop(in.payer, channel.TypeCommitment, channel.TypeClose)
			case "neighbor withholds":
				withhold(in.payer)
				withhold(out.paid())
			}
			for range 3 {
				l.run(20*time.Second, func() { funded(in) })
				l.restart(x)
			}
			exact := true
			switch name {
			case "neighbor signs nothing":
				for in.gateOf(t) == enforce.ActionFunded {
					if l.clock.Now().After(back.Add(hold + 30*time.Second)) {
						t.Fatalf("still served\n%s", ppDump(in.paid()))
					}
					l.tick(10 * time.Second)
				}
				l.run(3*time.Minute, nil)
				l.run(2*time.Minute, func() { funded(out) })
				return
			case "neighbor gone":
				l.down(p1)
				l.closeAll("x")
				best := in.paid().Info().BestCum
				for i := 0; i < 250 && !x.h.PrepaidClosed("p1"); i++ {
					_, _ = l.chain.Mine()
					l.tick(10 * time.Second)
				}
				if !x.h.PrepaidClosed("p1") || ppPaid(in.paid().Info()) != best {
					t.Fatalf("x ends with %d of %d\n%s\n%s", ppPaid(in.paid().Info()), best, ppDump(in.paid()), ppDump(out.payer))
				}
				return
			case "neighbor withholds", "dead meter", "busy meter":
				exact = false
			case "closed later":
				l.run(5*time.Minute, func() { funded(in) })
				l.run(3*time.Minute, func() { funded(in); funded(out) })
				l.closeAll("x")
				back = l.clock.Now()
			}
			signed := func(hf *ppHalf) bool { return hf.payer.Info().Closed || hf.payer.Info().Closing }
			for !signed(in) || !signed(out) {
				if l.clock.Now().After(back.Add(limit)) {
					t.Fatalf("no close %s after\n%s\n%s", limit, ppDump(in.payer), ppDump(out.payer))
				}
				if exact {
					l.run(30*time.Second, func() { funded(in) })
				} else {
					l.run(30*time.Second, nil)
					if name != "busy meter" {
						l.restart(x)
					}
				}
			}
			// A close that the neighbor refuses ends at the refund lock time.
			for i := 0; i < 200 && (!l.closed(in) || !l.closed(out)); i++ {
				_, _ = l.chain.Mine()
				l.tick(10 * time.Second)
			}
			for _, hf := range l.halves {
				if !l.closed(hf) {
					t.Fatalf("%s is open\n%s\n%s", hf.link, ppDump(hf.payer), ppDump(hf.paid()))
				}
				n, paid := hf.payer.Info().Reconciled, ppPaid(hf.payer.Info())
				if name == "busy meter" && hf == out && paid != 14*l.use/1000 {
					t.Fatalf("x pays %d before its own meter has read all\n%s", paid, ppDump(hf.payer))
				}
				if !exact { // what both had counted before is paid
					if paid < 9*l.use/1000 || paid > hf.cum/1000 {
						t.Fatalf("%s paid %d of %d\n%s", hf.link, paid, hf.cum/1000, ppDump(hf.payer))
					}
					continue
				}
				if n < hf.payer.snap.CloseAskPeriod || paid != n*l.use/1000 {
					t.Fatalf("%s paid %d over period %d, asked for %d\n%s\n%s", hf.link, paid, n, hf.payer.snap.CloseAskPeriod, ppDump(hf.payer), ppDump(hf.paid()))
				}
				for _, st := range []*Station{hf.payer, hf.paid()} {
					if countEvents(st, "flagged", "")+countEvents(st, "dispute", "") != 0 {
						t.Fatalf("flagged: %s", ppDump(st))
					}
				}
			}
		})
	}
}

// TestPrepaidWaitsWithNoLeg: x is asked to close with no leg funded and use in
// the running period, and its meter reads others' records first, over
// restarts. A neighbor that reports is paid for that use by a next leg. With
// one that does not, the waits for x's meter, for the summary and for the
// running period do not add up: the half ends giveUpBlocks after the close
// was asked for.
func TestPrepaidWaitsWithNoLeg(t *testing.T) {
	for _, withheld := range []bool{false, true} {
		t.Run(fmt.Sprintf("withheld %v", withheld), func(t *testing.T) {
			t.Parallel()
			net, hf := headroomSettled(t)
			l := &ppMetered{prepaidNet: net, use: 1_000_000, pace: map[*ppNode]int{}, ms: map[*Station]*Poller{}}
			x := l.nodes["x"]
			l.tick(time.Minute)
			l.creep, l.busy = hf.c.Start(), l.clock.Now().Add(5*time.Minute)
			if withheld {
				l.busy = hf.c.End()
				withhold(hf.paid())
			} else {
				l.use = 0
				hf.w.set(false)
			}
			l.closeAll("x")
			blocks := 0
			for ; !hf.payer.Info().Closed; blocks++ {
				if blocks > giveUpBlocks+2 {
					t.Fatalf("open %d blocks after the close was asked for\n%s", blocks, ppDump(hf.payer))
				}
				l.run(30*time.Second, nil)
				if blocks < 6 || withheld {
					l.restart(x)
				}
				if _, err := l.chain.Mine(); err != nil {
					t.Fatal(err)
				}
			}
			if paid := ppPaid(hf.payer.Info()); !withheld && paid != hf.cum/1000 {
				t.Fatalf("paid %d of %d\n%s", paid, hf.cum/1000, ppDump(hf.payer))
			}
			t.Logf("closed after %d blocks", blocks)
		})
	}
}
