package summary

import (
	"bytes"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

func FuzzDecode(f *testing.F) {
	c := usageContract()
	b, _ := Empty(c, 1).Encode()
	f.Add(b)
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, in []byte) {
		s, err := Decode(in)
		if err != nil {
			return
		}
		out, err := s.Encode()
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("accepted summary does not re-encode to itself: %v", err)
		}
		_, _ = s.UsageRoot()
	})
}

func FuzzDecodeMeterSummary(f *testing.F) {
	c := usageContract()
	m, _ := BuildMeterSummary(c, 1, []leaf.Leaf{usageLeaf(c, 1, "cu_lab000000001", leaf.ClassAll, contract.DirEgress, 10)})
	b, _ := m.Encode()
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		m, err := DecodeMeterSummary(in)
		if err != nil {
			return
		}
		out, err := m.Encode()
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("accepted meter summary does not re-encode to itself: %v", err)
		}
		for _, raw := range m.Leaves {
			_, _ = leaf.DecodeAny(raw)
		}
	})
}

func FuzzDecodeSchedule(f *testing.F) {
	b, _ := ExampleSchedule().Encode()
	f.Add(b)
	f.Fuzz(func(t *testing.T, in []byte) {
		s, err := DecodeSchedule(in)
		if err != nil {
			return
		}
		if _, err := s.Ref(); err != nil {
			t.Fatalf("accepted schedule has no ref: %v", err)
		}
	})
}

// FuzzRate: the rating never panics, refuses rather than wraps on overflow,
// and never falls when usage grows.
func FuzzRate(f *testing.F) {
	f.Add(uint64(1001), uint64(3), uint64(1000), uint64(7), uint64(0))
	f.Add(^uint64(0), ^uint64(0), uint64(1), uint64(1), uint64(5))
	f.Fuzz(func(t *testing.T, units, sat, per, more, baseUnits uint64) {
		if per == 0 {
			per = 1
		}
		s := sched(map[string]Price{"egress.bytes": {Per: per, Sat: sat}})
		base := SegmentBase{Units: map[string]uint64{"egress.bytes": baseUnits}}
		r1, err := RateUnits(map[string]uint64{"egress.bytes": units}, base, s)
		if err != nil {
			return
		}
		if units < baseUnits {
			t.Fatal("units below base rated")
		}
		u2 := units + more
		if u2 < units {
			return
		}
		r2, err := RateUnits(map[string]uint64{"egress.bytes": u2}, base, s)
		if err != nil {
			return
		}
		if r2 < r1 {
			t.Fatalf("rating fell: %d then %d", r1, r2)
		}
	})
}
