package summary

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

var update = flag.Bool("update", false, "rewrite golden files")

var both = []string{contract.DirEgress, contract.DirIngress}

func usageContract() *contract.Contract {
	return ExampleContract("summary", contract.SchemaUsageV1, []string{"cu_lab000000001", "cu_lab000000002"}, both)
}

func usageLeaf(c *contract.Contract, n uint64, consumer, class, dir string, b uint64) leaf.UsageV1 {
	s, e, _ := PeriodBounds(c, n)
	return leaf.UsageV1{
		Bytes: b, BytesCumulative: b * n, Class: class, ConsumerID: consumer, Dir: dir, EdgeID: "edge-a",
		Packets: b / 10, PacketsCumulative: b / 10 * n, PeriodEnd: canon.FormatTime(e), PeriodStart: canon.FormatTime(s),
		SchemaID: leaf.SchemaUsageV1, Txs: 1, TxsCumulative: n,
	}
}

func TestEmptySummary(t *testing.T) {
	c := usageContract()
	s := Empty(c, 1)
	b, err := s.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if err := got.CheckContract(c); err != nil {
		t.Fatal(err)
	}
	r, err := Rate(got, ExampleSchedule())
	if err != nil || r != 0 {
		t.Fatalf("empty summary rates %d, %v", r, err)
	}
	if _, err := s.UsageRoot(); err != nil {
		t.Fatal(err)
	}
	if s.PeriodStart != c.EffectiveFrom || s.PeriodEnd != c.EffectiveFrom {
		t.Fatal("empty summary period is not effective_from")
	}
}

func TestSummaryRefusals(t *testing.T) {
	c := usageContract()
	good, _ := Empty(c, 1).Encode()
	cases := map[string][]byte{
		"unknown key":       bytes.Replace(good, []byte(`{"channel_id"`), []byte(`{"a":1,"channel_id"`), 1),
		"seq zero":          bytes.Replace(good, []byte(`"seq":1`), []byte(`"seq":0`), 1),
		"null dims":         bytes.Replace(good, []byte(`"dims":{}`), []byte(`"dims":null`), 1),
		"dim of other dir":  bytes.Replace(good, []byte(`"dims":{}`), []byte(`"dims":{"ingress.bytes":1}`), 1),
		"dim class all":     bytes.Replace(good, []byte(`"dims":{}`), []byte(`"dims":{"egress.bytes.all":1}`), 1),
		"root without leaf": bytes.Replace(good, []byte(`"leaf_root":"e3`), []byte(`"leaf_root":"01`), 1),
		"leaf without root": bytes.Replace(good, []byte(`"leaf_count":0`), []byte(`"leaf_count":1`), 1),
		"zero empty root":   bytes.Replace(good, []byte(`"leaf_root":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"`), []byte(`"leaf_root":"0000000000000000000000000000000000000000000000000000000000000000"`), 1),
		"bad direction":     bytes.Replace(good, []byte(`"ingress":{`), []byte(`"inward":{`), 1),
		"oversized":         append(good, bytes.Repeat([]byte(" "), Limits.MaxBytes)...),
	}
	for name, doc := range cases {
		if bytes.Equal(doc, good) {
			t.Fatalf("%s: mutation did not apply", name)
		}
		if _, err := Decode(doc); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	other := ExampleContract("other", contract.SchemaUsageV1, []string{"cu_lab000000001"}, both)
	if err := Empty(c, 1).CheckContract(other); !errors.Is(err, ErrContract) {
		t.Error("summary of another channel passed CheckContract")
	}
}

func TestPeriods(t *testing.T) {
	c := usageContract()
	st := c.Start()
	s, e, err := PeriodBounds(c, 1)
	if err != nil || !s.Equal(st) || !e.Equal(st.Add(time.Minute)) {
		t.Fatalf("period 1: %v %v %v", s, e, err)
	}
	for _, tc := range []struct {
		d  time.Duration
		n  uint64
		ok bool
	}{
		{0, 0, false}, {-time.Second, 0, false}, {time.Nanosecond, 1, true}, {time.Second, 1, true},
		{time.Minute, 1, true}, {time.Minute + time.Nanosecond, 2, true}, {2 * time.Minute, 2, true},
		{2*time.Minute + time.Second, 3, true},
	} {
		n, ok := PeriodOf(c, st.Add(tc.d))
		if n != tc.n || ok != tc.ok {
			t.Errorf("PeriodOf(start+%v) = %d %v, want %d %v", tc.d, n, ok, tc.n, tc.ok)
		}
	}
	if _, _, err := PeriodBounds(c, 0); err == nil {
		t.Error("period 0 accepted")
	}
}

func TestMeterSummary(t *testing.T) {
	c := usageContract()
	leaves := []leaf.Leaf{
		usageLeaf(c, 2, "cu_lab000000001", leaf.ClassAll, leaf.DirEgress, 1000),
		usageLeaf(c, 2, "cu_lab000000001", "tx", leaf.DirEgress, 600),
		usageLeaf(c, 2, "cu_lab000000002", leaf.ClassAll, leaf.DirIngress, 50),
	}
	m, err := BuildMeterSummary(c, 2, leaves)
	if err != nil {
		t.Fatal(err)
	}
	if m.Directions[leaf.DirEgress].UnitsDelta != 1000 || m.Directions[leaf.DirEgress].LeafCount != 2 {
		t.Fatalf("egress totals: %+v", m.Directions[leaf.DirEgress])
	}
	b, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMeterSummary(b)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := got.Encode(); !bytes.Equal(again, b) {
		t.Fatal("meter summary does not round-trip")
	}
	if _, err := got.UsageRoot(); err != nil {
		t.Fatal(err)
	}
	// Refusals at build.
	if _, err := BuildMeterSummary(c, 3, leaves); !errors.Is(err, ErrContract) {
		t.Error("leaves of another period accepted")
	}
	stranger := usageLeaf(c, 2, "cu_stranger", leaf.ClassAll, leaf.DirEgress, 1)
	if _, err := BuildMeterSummary(c, 2, []leaf.Leaf{stranger}); !errors.Is(err, ErrContract) {
		t.Error("a subject outside the contract accepted")
	}
	// The leaf count is checked before the leaves are decoded.
	many := `{"channel_id":"` + c.ChannelID + `","directions":{},"leaf_schema":"usage-v1","leaves":[` +
		strings.TrimSuffix(strings.Repeat(`{},`, MaxMeterLeaves+1), ",") + `],"period_end":"2026-09-28T00:02:00Z","period_start":"2026-09-28T00:01:00Z","seq":2}`
	if _, err := DecodeMeterSummary([]byte(many)); !errors.Is(err, ErrInvalid) {
		t.Errorf("%d leaves accepted: %v", MaxMeterLeaves+1, err)
	}
	if _, err := DecodeMeterSummary(make([]byte, MaxMeterBytes+1)); !errors.Is(err, canon.ErrTooLarge) {
		t.Error("oversized meter summary accepted")
	}
}

func sched(prices map[string]Price) *Schedule {
	return &Schedule{Prices: prices, Rounding: RoundingCeil, Schema: SchemaRates}
}

func TestScheduleRefusals(t *testing.T) {
	cases := map[string]map[string]Price{
		"class all":        {"egress.bytes.all": {Per: 1, Sat: 1}},
		"per zero":         {"egress.bytes": {Per: 0, Sat: 1}},
		"both levels":      {"egress.bytes": {Per: 1, Sat: 1}, "egress.bytes.tx": {Per: 1, Sat: 1}},
		"unknown field":    {"egress.flops": {Per: 1, Sat: 1}},
		"unknown dir":      {"sideways.bytes": {Per: 1, Sat: 1}},
		"too many parts":   {"egress.bytes.tx.x": {Per: 1, Sat: 1}},
		"class uppercase":  {"egress.bytes.TX": {Per: 1, Sat: 1}},
		"empty class part": {"egress.bytes.": {Per: 1, Sat: 1}},
	}
	for name, p := range cases {
		if err := sched(p).Validate(); !errors.Is(err, ErrSchedule) {
			t.Errorf("%s: %v", name, err)
		}
	}
	s := ExampleSchedule()
	b, _ := s.Encode()
	if got, err := DecodeSchedule(b); err != nil || got.Prices["egress.bytes"].Per != 1000 {
		t.Fatal(err)
	}
	bad := *s
	bad.Rounding = "floor"
	if bad.Validate() == nil {
		t.Error("floor rounding accepted")
	}
}

func TestRateUnits(t *testing.T) {
	// EXAMPLE rates, not commercial terms.
	s := sched(map[string]Price{
		"egress.bytes.tx":    {Per: 1000, Sat: 3},
		"egress.bytes.block": {Per: 1000, Sat: 1},
		"egress.packets":     {Per: 1, Sat: 0},
		"ingress.bytes":      {Per: 1, Sat: 0},
	})
	units := map[string]uint64{"egress.bytes.tx": 1001, "egress.bytes.block": 999, "egress.packets": 50, "ingress.bytes": 1 << 40}
	got, err := RateUnits(units, SegmentBase{Units: map[string]uint64{}}, s)
	if err != nil {
		t.Fatal(err)
	}
	// ceil(1001*3/1000)=4, ceil(999/1000)=1
	if got != 5 {
		t.Fatalf("rate %d, want 5", got)
	}
	base := SegmentBase{Sat: 100, Units: map[string]uint64{"egress.bytes.tx": 1000}}
	got, _ = RateUnits(units, base, s)
	// 100 + ceil(1*3/1000)=1 + 1
	if got != 102 {
		t.Fatalf("rate over base %d, want 102", got)
	}
	below := SegmentBase{Units: map[string]uint64{"egress.bytes.tx": 2000}}
	if _, err := RateUnits(units, below, s); !errors.Is(err, ErrRate) {
		t.Fatal("units below segment_base accepted")
	}
	huge := sched(map[string]Price{"egress.bytes": {Per: 1, Sat: math.MaxUint64}})
	if _, err := RateUnits(map[string]uint64{"egress.bytes": 2}, SegmentBase{Units: map[string]uint64{}}, huge); !errors.Is(err, ErrOverflow) {
		t.Fatal("product overflow accepted")
	}
	sum := sched(map[string]Price{"egress.bytes": {Per: 1, Sat: 1}, "egress.txs": {Per: 1, Sat: 1}})
	if _, err := RateUnits(map[string]uint64{"egress.bytes": math.MaxUint64, "egress.txs": 1}, SegmentBase{Units: map[string]uint64{}}, sum); !errors.Is(err, ErrOverflow) {
		t.Fatal("sum overflow accepted")
	}
	if _, err := RateUnits(map[string]uint64{"egress.bytes": 1}, SegmentBase{Sat: math.MaxUint64, Units: map[string]uint64{}}, sum); !errors.Is(err, ErrOverflow) {
		t.Fatal("base plus rating overflow accepted")
	}
	// 128-bit product that fits after division.
	big := sched(map[string]Price{"egress.bytes": {Per: 1 << 32, Sat: 1 << 32}})
	if v, err := RateUnits(map[string]uint64{"egress.bytes": 1 << 40}, SegmentBase{Units: map[string]uint64{}}, big); err != nil || v != 1<<40 {
		t.Fatalf("128-bit product: %d %v", v, err)
	}
}

func TestRatePinned(t *testing.T) {
	c := usageContract()
	s := Empty(c, 1)
	other := sched(map[string]Price{"egress.bytes": {Per: 1000, Sat: 2}})
	if _, err := Rate(s, other); !errors.Is(err, ErrRate) {
		t.Fatal("a schedule other than the pinned one rated the summary")
	}
}

// TestScheduleGolden pins the example schedule's bytes and reference.
func TestScheduleGolden(t *testing.T) {
	b, _ := ExampleSchedule().Encode()
	ref, _ := ExampleSchedule().Ref()
	doc := []byte(fmt.Sprintf("%s\n%s\n", b, ref))
	path := filepath.Join("testdata", "schedule-example.txt")
	if *update {
		if err := os.WriteFile(path, doc, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(doc, want) {
		t.Fatalf("schedule golden differs:\n%s", doc)
	}
}

func TestScheduleAgainstContract(t *testing.T) {
	c := usageContract() // metered egress and ingress, billed egress only
	if err := ExampleSchedule().CheckContract(c); err != nil {
		t.Fatal(err)
	}
	free := sched(map[string]Price{"egress.bytes": {Per: 1000, Sat: 1}, "ingress.bytes": {Per: 1, Sat: 0}})
	if err := free.CheckContract(c); err != nil {
		t.Fatalf("ingress at rate zero refused: %v", err)
	}
	billedIngress := sched(map[string]Price{"ingress.bytes": {Per: 1, Sat: 1}})
	if err := billedIngress.CheckContract(c); !errors.Is(err, ErrSchedule) {
		t.Fatal("a schedule billing unbilled ingress accepted")
	}
	egressOnly := ExampleContract("e", contract.SchemaUsageV1, []string{"cu_a"}, []string{contract.DirEgress})
	if err := free.CheckContract(egressOnly); !errors.Is(err, ErrSchedule) {
		t.Fatal("a schedule pricing an unmetered direction accepted")
	}
}

// TestMeterSummaryOffChannel: off_channel is absent when empty (a summary
// without it encodes as before), round-trips when set, and must be sorted,
// unique and inside the window of OffWindow periods up to the summary's.
func TestMeterSummaryOffChannel(t *testing.T) {
	c := usageContract()
	m, err := BuildMeterSummary(c, 70, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := m.Encode()
	if bytes.Contains(b, []byte("off_channel")) {
		t.Fatalf("empty off_channel encoded: %s", b)
	}
	a, z := "cu_lab000000001", "cu_lab000000002"
	m.OffChannel = []OffMark{{7, a}, {69, a}, {69, z}, {70, a}}
	if b, err = m.Encode(); err != nil {
		t.Fatal(err)
	}
	got, err := DecodeMeterSummary(b)
	if err != nil || len(got.OffChannel) != 4 || got.OffChannel[1] != (OffMark{69, a}) {
		t.Fatalf("%v %+v", err, got)
	}
	for _, bad := range [][]OffMark{
		{{69, z}, {69, a}}, {{69, a}, {69, a}}, {{70, a}, {69, a}}, {{69, ""}},
		{{0, a}}, {{71, a}}, {{6, a}},
	} {
		m.OffChannel = bad
		if _, err := m.Encode(); !errors.Is(err, ErrInvalid) {
			t.Fatalf("off_channel %v: %v", bad, err)
		}
	}
}
