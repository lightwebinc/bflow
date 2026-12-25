package station

import (
	"errors"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/summary"
)

func TestCheckRxTeePricing(t *testing.T) {
	c := summary.ExampleContract("rx", contract.SchemaUsageV1, []string{"paid"}, []string{contract.DirEgress})
	for _, tc := range []struct {
		dims []string
		ok   bool
	}{
		{[]string{"egress.bytes"}, true},
		{[]string{"egress.bytes", "egress.packets", "ingress.txs"}, true},
		{[]string{"egress.bytes", "egress.txs"}, false},
		{[]string{"egress.bytes.tx"}, false},
		{[]string{"ingress.packets.tx"}, false},
	} {
		sc := &summary.Schedule{Prices: map[string]summary.Price{}, Rounding: summary.RoundingCeil, Schema: summary.SchemaRates}
		for _, d := range tc.dims {
			sc.Prices[d] = summary.Price{Per: 1000, Sat: 1}
		}
		ref, err := sc.Ref()
		if err != nil {
			t.Fatal(err)
		}
		cc := *c
		cc.Pricing.RateScheduleRef = ref
		err = CheckRxTeePricing(&cc, map[string]*summary.Schedule{ref: sc})
		if tc.ok != (err == nil) || (err != nil && !errors.Is(err, ErrTeePricing)) {
			t.Errorf("%v: %v", tc.dims, err)
		}
		// Priced on a segment only: refused the same.
		seg := *c
		seg.Segments = []contract.Segment{{RateScheduleRef: ref}}
		if err := CheckRxTeePricing(&seg, map[string]*summary.Schedule{ref: sc}); tc.ok != (err == nil) {
			t.Errorf("segment %v: %v", tc.dims, err)
		}
	}
	// The lab example schedule passes.
	sch, err := LoadSchedules(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckRxTeePricing(c, sch); err != nil {
		t.Error(err)
	}
}
