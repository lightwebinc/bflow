package station

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// The worst debt follows the gate: the unpaid period and settle_blocks at
// full rate, settle_blocks x stale_windows at the throttle's, then
// lapse_action.
func TestNetExposure(t *testing.T) {
	ex := summary.ExampleSchedule() // 1 sat per 1,000 bytes
	mk := func(f func(c *contract.Contract)) *contract.Contract {
		c := summary.ExampleContractV4("exposure", contract.SchemaFlow5V1, []string{"l"}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		c.Enforcement.SettleBlocks, c.Enforcement.StaleWindows, c.Enforcement.LapseAction = 3, 2, contract.LapseDrop
		c.Pricing.MinimumSettlementSat = 546
		if f != nil {
			f(c)
		}
		return c
	}
	th := enforce.Throttle{BytesPerSecond: 1_000}
	for _, tc := range []struct {
		name      string
		c         *contract.Contract
		sched     *summary.Schedule
		rate      uint64
		throttle  enforce.Throttle
		escalates bool
		sat       uint64
		why       string
	}{
		// (60 + 3x600) s x 1 MB/s + 2x3x600 s x 1 kB/s = 1,863.6 MB.
		{name: "drop", c: mk(nil), sched: ex, rate: 1_000_000, throttle: th, sat: 1_863_600 + 545},
		{name: "throttle passes nothing", c: mk(nil), sched: ex, rate: 1_000_000, sat: 1_860_000 + 545},
		{name: "a throttle above the rate", c: mk(nil), sched: ex, rate: 1_000, throttle: enforce.Throttle{BytesPerSecond: 1 << 40}, sat: 1_860 + 3_600 + 545},
		{name: "throttled for ever", c: mk(func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseThrottle }), sched: ex, rate: 1_000_000, throttle: th, why: "never stopped"},
		// max_unsettled_periods (3) periods more at the throttle.
		{name: "throttled, then suspended", c: mk(func(c *contract.Contract) { c.Enforcement.LapseAction = contract.LapseThrottle }), sched: ex, rate: 1_000_000, throttle: th, escalates: true, sat: 1_863_600 + 180 + 545},
		{name: "throttled and only told", c: mk(func(c *contract.Contract) {
			c.Enforcement.LapseAction, c.Enforcement.DelinquencyAction = contract.LapseThrottle, "notify"
		}), sched: ex, rate: 1_000_000, throttle: th, escalates: true, why: "never stopped"},
		{name: "no rate", c: mk(nil), sched: ex, throttle: th, why: "max_bytes_per_second"},
		{name: "no schedule", c: mk(nil), rate: 1, why: "schedule"},
		{name: "a rate past any bound", c: mk(nil), sched: ex, rate: math.MaxUint64, sat: math.MaxUint64/1_000 + 1 + 545},
	} {
		e := NetExposureOf(tc.c, tc.sched, tc.rate, tc.throttle, tc.escalates)
		if e.Full != 31*time.Minute {
			t.Errorf("%s: %s at full rate, want 31m", tc.name, e.Full)
		}
		if tc.why != "" {
			if e.Known || !strings.Contains(e.Why, tc.why) || !strings.Contains(e.String(), tc.why) {
				t.Errorf("%s: %+v, want not known (%s)", tc.name, e, tc.why)
			}
			continue
		}
		if !e.Known || e.Sat != tc.sat {
			t.Errorf("%s: %+v, want %d sat", tc.name, e, tc.sat)
		}
	}
}

// The debt is what the neighbor used above what this station used, from the
// first byte metered until the payment is proven; the other station reads 0.
func TestNetDebt(t *testing.T) {
	s := newStar(t, nil)
	debt := func(h *Host, name string) uint64 {
		t.Helper()
		v, ok := h.NetDebt(name)
		if !ok {
			t.Fatalf("no debt for %s", name)
		}
		return v
	}
	if _, ok := s.x.h.NetDebt("c"); ok {
		t.Fatal("a debt for a customer that prepays")
	}
	in, out := s.in["p1"], s.out["p1"]
	// Within period 1: p1 used 900 sat of x's, x 200 of p1's.
	for hf, b := range map[*starHalf]uint64{in: 900_000, out: 200_000} {
		hf.cum = b
		for _, st := range []*Station{hf.payer, hf.paid(t)} {
			if _, err := st.Ingest(linkReading(hf.link, hf.c, 1, b, b)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if x, p := debt(s.x.h, "p1"), debt(s.p["p1"].h, "x"); x != 700 || p != 0 {
		t.Fatalf("debts %d and %d, want 700 and 0", x, p)
	}
	_, end, _ := summary.PeriodBounds(in.c, 1)
	s.clock.Set(end.Add(3 * time.Second))
	s.step()
	s.step()
	if x, p := debt(s.x.h, "p1"), debt(s.p["p1"].h, "x"); x != 0 || p != 0 {
		t.Fatalf("debts %d and %d after the payment", x, p)
	}
	if e, ch, ok := s.x.h.NetExposure("p1", 1_000, enforce.Throttle{}, false); !ok || !e.Known || ch != in.payer.Channel().String() {
		t.Fatalf("exposure %+v of %s, %v", e, ch, ok)
	}
}
