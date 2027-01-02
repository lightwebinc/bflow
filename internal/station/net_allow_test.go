package station

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/summary"
)

// shortRun reconciles periods of use on a net-settle payee half, of which lost
// is not billed, and returns for how many in a row at most the peer was short,
// and when it first was (0: never). old is the rule with nothing bounded.
func shortRun(periods uint64, bp uint64, old bool, period func(n uint64) (use, lost uint64)) (most, first uint64) {
	var was *netMeter
	var own, billed, run uint64
	var recent [3]uint64
	for n := uint64(1); n <= periods; n++ {
		use, lost := period(n)
		own, billed = own+use, billed+use-lost
		recent[n%3] = use
		m := &netMeter{Period: n, Own: own, Billed: billed}
		if !old {
			m.allow(was, max(recent[0], recent[1], recent[2]), bp)
		}
		if was = m; satAdd(billed, m.allowed(bp)) >= own {
			run = 0
			continue
		}
		if run++; first == 0 {
			first = n
		}
		most = max(most, run)
	}
	return most, first
}

// The tolerance a peer does not use is kept for it, for netSaved periods' use
// at most. A peer whose path loses within the tolerance on average is short as
// rarely as with no bound, whatever its loss comes in.
func TestNetAllow(t *testing.T) {
	t.Parallel()
	const bp = 100
	for _, honest := range []uint64{1_000, 10_000, 100_000} {
		stops := func(old bool) uint64 {
			_, first := shortRun(honest+2_000, bp, old, func(n uint64) (uint64, uint64) {
				if n > honest {
					return 1_000, 1_000 // it reports nothing
				}
				return 1_000, 0
			})
			return first - 1 - honest
		}
		now, was := stops(false), stops(true)
		if now > netSaved+1 || now > was {
			t.Errorf("after %d periods with no difference: %d not reported are allowed, %d before", honest, now, was)
		}
		t.Logf("after %d periods with no difference, %d not reported are allowed, %d with no bound", honest, now, was)
	}
	// A dishonest one gets no more than the tolerance of all its use.
	if _, first := shortRun(1_000, bp, false, func(uint64) (uint64, uint64) { return 1_000, 11 }); first != 1 {
		t.Errorf("1.1%% low: first short at period %d", first)
	}
	// Parts of a satoshi add up.
	if most, _ := shortRun(1_000, bp, false, func(n uint64) (uint64, uint64) { return 30, (n * 30 / 100) - (n-1)*30/100 }); most != 0 {
		t.Error("loss at the tolerance, 30 sat a period: short")
	}
	longer := 0
	for seed := uint64(1); seed <= 600; seed++ {
		burst := []float64{1, 0.3, 0.05}[seed%3]
		mean := []float64{0.005, 0.008}[seed%2]
		loss := func() func(uint64) (uint64, uint64) {
			x := rand.New(rand.NewPCG(seed, 3))
			return func(uint64) (uint64, uint64) {
				use := 500 + x.Uint64N(2_500)
				if x.Float64() >= mean/burst {
					return use, 0
				}
				return use, uint64(float64(use) * burst)
			}
		}
		now, _ := shortRun(3_000, bp, false, loss())
		was, _ := shortRun(3_000, bp, true, loss())
		if now > was {
			longer++
		}
	}
	if longer > 0 {
		t.Errorf("%d of 600 honest runs are short for longer", longer)
	}
}

// The same at the gate of a link, for a peer that has reported much use and
// then reports nothing. What a state file from before
// the bound was kept had saved is bounded too.
func TestNetSavedTolerance(t *testing.T) {
	t.Parallel()
	const honest = 60 // periods' use
	l := newNetLink(t, func(c *contract.Contract) { c.Settlement.ReconciliationToleranceBp = 5_000 })
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next((honest-4)*900_000, 0) // one period's use, soon no recent one
	for range 4 {
		l.next(900_000, 0)
	}
	l.stB.Paid.mu.Lock()
	nm := *l.stB.Paid.snap.NetMeter
	l.stB.Paid.snap.NetMeter.Allowed = nil
	l.stB.Paid.mu.Unlock()
	if nm.Allowed == nil || *nm.Allowed != netSaved*900 {
		t.Fatalf("%+v", nm)
	}
	silent := 0
	for ; countEvents(l.stB.Paid, "net_short", "short beyond") == 0; silent++ {
		if silent > honest+2 {
			t.Fatal("never short")
		}
		l.period++
		l.ab.cum += 900_000
		if _, err := l.ab.payee(t).Ingest(netReading(l.ab.c, l.period, l.ab.cum, 900_000)); err != nil {
			t.Fatal(err)
		}
		_, end, _ := summary.PeriodBounds(l.ab.c, l.period)
		l.clock.Set(end.Add(3 * time.Second))
		l.step()
	}
	if silent > 2*netSaved+2 { // each period not reported adds half its use
		t.Fatalf("short after %d periods not reported", silent)
	}
}
