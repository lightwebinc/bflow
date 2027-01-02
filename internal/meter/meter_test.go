package meter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

var both = []string{contract.DirEgress, contract.DirIngress}

func usageContract() *contract.Contract {
	return summary.ExampleContract("meter", contract.SchemaUsageV1, []string{"cu_lab000000001", "cu_lab000000002"}, both)
}

// byKey indexes leaves by "consumer/edge/class/direction".
func byKey(ls []leaf.Leaf) map[string]leaf.UsageV1 {
	out := map[string]leaf.UsageV1{}
	for _, l := range ls {
		u := l.(leaf.UsageV1)
		out[fmt.Sprintf("%s/%s/%s/%s", u.ConsumerID, u.EdgeID, u.Class, u.Dir)] = u
	}
	return out
}

func newMeter(t *testing.T, c *contract.Contract) *Meter {
	t.Helper()
	m, err := New(Config{Contract: c})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// TestUsageRecordFile runs the recorded listener file through the adapter
// and the Meter: dedup, a pre-start seed, a lost record carried by the
// aggregate cumulative, an epoch reset, an idle heartbeat, and refusals.
func TestUsageRecordFile(t *testing.T) {
	c := usageContract()
	f, err := os.Open("testdata/usage-records.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	a := NewUsageRecordLines(f, UsageRecordConfig{Contract: c, EdgeID: "lab-edge-cfg"})
	m := newMeter(t, c)
	n, err := Pump(context.Background(), a, m)
	if n == 0 || (err != nil && !errors.Is(err, io.EOF)) {
		t.Fatalf("pump: %d %v", n, err)
	}
	if a.Refused != 2 {
		t.Fatalf("refused %d lines, want 2", a.Refused)
	}
	st := m.Stats()
	if st.Replayed != 1 || st.PreStart != 1 {
		t.Fatalf("stats %+v", st)
	}
	var got [5]map[string]leaf.UsageV1
	for p := uint64(1); p <= 4; p++ {
		ls, err := m.Close(p)
		if err != nil {
			t.Fatal(err)
		}
		got[p] = byKey(ls)
	}
	all := "cu_lab000000001/lab-edge-1/all/egress"
	if u := got[1][all]; u.BytesCumulative != 1000 || u.Bytes != 1000 {
		t.Fatalf("period 1 all: %+v (the pre-start lifetime must not count)", u)
	}
	if len(got[2]) != 0 {
		t.Fatalf("period 2 had no record but emitted %v", got[2])
	}
	if u := got[3][all]; u.BytesCumulative != 3700 || u.Bytes != 2700 {
		t.Fatalf("period 3 all: %+v (must carry the lost period 2)", u)
	}
	if u := got[4][all]; u.BytesCumulative != 4000 || u.Bytes != 300 {
		t.Fatalf("period 4 all after the restart: %+v", u)
	}
	tx := "cu_lab000000001/lab-edge-1/tx/egress"
	if u := got[4][tx]; u.BytesCumulative != 1600 {
		t.Fatalf("per-class cumulative %+v (lost detail stays lost; unattributed recovers it)", u)
	}
	if u := got[1]["cu_lab000000001/lab-edge-1/block/egress"]; u.BytesCumulative != 400 {
		t.Fatalf("block %+v", u)
	}
	if u := got[4]["cu_lab000000001/lab-edge-1/all/ingress"]; u.BytesCumulative != 60 {
		t.Fatalf("ingress %+v", u)
	}
	hb, ok := got[1]["cu_lab000000002/lab-edge-cfg/all/egress"]
	if !ok || hb.BytesCumulative != 0 {
		t.Fatalf("idle heartbeat not kept: %+v", got[1])
	}
	for k := range got[1] {
		if strings.HasPrefix(k, "cu_stranger") {
			t.Fatal("a non-subject consumer was metered")
		}
	}
	// Leaves carry the contract period, not the meter's.
	if p := got[3][all]; p.PeriodStart != "2026-09-28T00:02:00Z" || p.PeriodEnd != "2026-09-28T00:03:00Z" {
		t.Fatalf("period bounds %s %s", p.PeriodStart, p.PeriodEnd)
	}
	u := m.Units()
	if u["egress.bytes"] != 4000 || u["egress.bytes.tx"] != 1600 || u["ingress.bytes"] != 60 {
		t.Fatalf("units %v", u)
	}
}

func wire(consumer string, minute int, epoch int64, b, total uint64) UsageWire {
	st := time.Date(2026, 9, 28, 0, minute-1, 0, 0, time.UTC)
	return UsageWire{
		ConsumerID: consumer, EdgeID: "lab-edge-1", Bytes: b, BytesTotal: total, Epoch: epoch,
		RecordID:    fmt.Sprintf("lab-edge-1/%s/%d", consumer, st.Add(time.Minute).UnixNano()),
		PeriodStart: st.Format(time.RFC3339), PeriodEnd: st.Add(time.Minute).Format(time.RFC3339),
	}
}

func TestPullResponses(t *testing.T) {
	c := usageContract()
	mk := func(gen uint64, ws ...UsageWire) []byte {
		var parts []string
		for _, w := range ws {
			b, _ := canon.Marshal(w)
			parts = append(parts, string(b))
		}
		return []byte(fmt.Sprintf(`{"usage":[%s],"cursor":9,"generation":%d}`, strings.Join(parts, ","), gen))
	}
	r1 := wire("cu_lab000000001", 1, 7, 100, 100)
	r2 := wire("cu_lab000000001", 2, 7, 50, 150)
	a := NewUsageRecordPull([][]byte{mk(11, r1), mk(12, r1, r2)}, UsageRecordConfig{Contract: c})
	m := newMeter(t, c)
	for {
		_, err := Pump(context.Background(), a, m)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if m.Stats().Replayed != 1 {
		t.Fatalf("the new journal's re-send was not deduplicated: %+v", m.Stats())
	}
	l1, _ := m.Close(1)
	l2, _ := m.Close(2)
	// The generation change is a reset signal: period 2 adds its delta.
	if byKey(l1)["cu_lab000000001/lab-edge-1/all/egress"].BytesCumulative != 100 ||
		byKey(l2)["cu_lab000000001/lab-edge-1/all/egress"].BytesCumulative != 150 {
		t.Fatalf("pull: %v %v", l1, l2)
	}
	if _, err := DecodePullResponse([]byte(`{"usage":{}}`)); err == nil {
		t.Fatal("usage object accepted")
	}
	big := `{"usage":[` + strings.TrimSuffix(strings.Repeat(`{},`, MaxPullRecords+1), ",") + `]}`
	if _, err := DecodePullResponse([]byte(big)); err == nil {
		t.Fatal("too many records accepted")
	}
	cls := `{"consumer_id":"x","classes":{` + strings.TrimSuffix(strings.Repeat(`"c":{},`, 1), ",")
	for i := 0; i < MaxClasses+1; i++ {
		cls += fmt.Sprintf(`,"c%d":{}`, i)
	}
	if _, err := DecodeUsageWire([]byte(cls + "}}")); err == nil {
		t.Fatal("too many classes accepted")
	}
	if _, err := DecodeUsageWire(make([]byte, MaxRecordBytes+1)); err == nil {
		t.Fatal("oversized record accepted")
	}
}

func TestMeterRules(t *testing.T) {
	c := usageContract()
	cfg := UsageRecordConfig{Contract: c}
	m := newMeter(t, c)
	ingest := func(w UsageWire) bool {
		r, ok, err := cfg.Map(&w, 0)
		if err != nil || !ok {
			t.Fatalf("map: %v %v", ok, err)
		}
		got, err := m.Ingest(r)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	ingest(wire("cu_lab000000001", 1, 1, 100, 100))
	// An older record of the same key and epoch arriving late is stale.
	w := wire("cu_lab000000001", 1, 1, 90, 90)
	w.RecordID = "other-id"
	if ingest(w) {
		t.Fatal("stale record accepted")
	}
	// A reading far ahead of the open period is refused.
	far := wire("cu_lab000000001", 30, 1, 1, 101)
	r, _, _ := cfg.Map(&far, 0)
	if _, err := m.Ingest(r); !errors.Is(err, ErrReading) {
		t.Fatal("a reading 30 periods ahead accepted")
	}
	if _, err := m.Close(2); !errors.Is(err, ErrOrder) {
		t.Fatal("closed out of order")
	}
	l1, _ := m.Close(1)
	// A late reading for a closed period lands in the open one.
	late := wire("cu_lab000000001", 1, 1, 0, 120)
	late.PeriodEnd = time.Date(2026, 9, 28, 0, 1, 0, 0, time.UTC).Add(time.Second).Format(time.RFC3339)
	late.PeriodStart = time.Date(2026, 9, 28, 0, 0, 30, 0, time.UTC).Format(time.RFC3339)
	late.RecordID = "late"
	ingest(late)
	l2, _ := m.Close(2)
	if byKey(l1)["cu_lab000000001/lab-edge-1/all/egress"].BytesCumulative != 100 ||
		byKey(l2)["cu_lab000000001/lab-edge-1/all/egress"].BytesCumulative != 120 {
		t.Fatalf("late: %v %v", l1, l2)
	}
	// A counter that falls within its epoch falls back to the delta; the
	// channel-local cumulative never falls.
	fall := wire("cu_lab000000001", 3, 1, 5, 10)
	ingest(fall)
	l3, _ := m.Close(3)
	if u := byKey(l3)["cu_lab000000001/lab-edge-1/all/egress"]; u.BytesCumulative != 125 || u.Bytes != 5 {
		t.Fatalf("fall: %+v", u)
	}
	// Records without an id, or with an inverted period, are refused.
	bad := wire("cu_lab000000001", 4, 1, 1, 11)
	bad.RecordID = ""
	if _, _, err := cfg.Map(&bad, 0); err == nil {
		t.Fatal("record without an id mapped")
	}
	if _, err := m.Ingest(Reading{RecordID: "x", PeriodStart: time.Now(), PeriodEnd: time.Now().Add(-time.Second)}); err == nil {
		t.Fatal("inverted period accepted")
	}
}

func TestKeyCapacity(t *testing.T) {
	c := usageContract()
	m, _ := New(Config{Contract: c, MaxKeys: 2})
	w := wire("cu_lab000000001", 1, 1, 10, 10)
	w.Classes = map[string]ClassVolume{"tx": {Bytes: 5}, "block": {Bytes: 5}}
	r, _, _ := UsageRecordConfig{Contract: c}.Map(&w, 0)
	if _, err := m.Ingest(r); err != nil {
		t.Fatal(err)
	}
	if m.Stats().SamplesRefused == 0 {
		t.Fatal("key capacity not enforced")
	}
}

func TestFlow5Synth(t *testing.T) {
	c := summary.ExampleContract("flow", contract.SchemaFlow5V1, []string{"link-a"}, []string{contract.DirEgress})
	mk := func(bp uint64, lose map[uint64]bool) *Flow5Synth {
		s, err := NewFlow5Synth(Flow5SynthConfig{Contract: c, Link: "link-a", Flows: 3, Seed: 42, BytesPerPeriod: 10_000, ScaleBp: bp, Epoch: 1, Lose: lose})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	a, b, low := mk(0, nil), mk(0, nil), mk(9_950, map[uint64]bool{2: true})
	ma, mlow := newMeter(t, c), newMeter(t, c)
	for p := uint64(1); p <= 4; p++ {
		ra, _ := a.Poll(context.Background())
		rb, _ := b.Poll(context.Background())
		if fmt.Sprint(ra[0].Leaves) != fmt.Sprint(rb[0].Leaves) {
			t.Fatal("same seed, different traffic")
		}
		for _, r := range ra {
			_, _ = ma.Ingest(r)
		}
		rl, _ := low.Poll(context.Background())
		if p == 2 && len(rl) != 0 {
			t.Fatal("a lost period was reported")
		}
		for _, r := range rl {
			_, _ = mlow.Ingest(r)
		}
	}
	var la, ll []leaf.Leaf
	for p := uint64(1); p <= 4; p++ {
		la, _ = ma.Close(p)
		ll, _ = mlow.Close(p)
	}
	ua, ul := ma.Units(), mlow.Units()
	if ul["egress.bytes"] >= ua["egress.bytes"] || ul["egress.bytes"]*10_000 < ua["egress.bytes"]*9_940 {
		t.Fatalf("scaled meter reads %d against %d", ul["egress.bytes"], ua["egress.bytes"])
	}
	if len(la) != 3 || len(ll) != 3 {
		t.Fatalf("flows %d %d", len(la), len(ll))
	}
	if _, err := NewFlow5Synth(Flow5SynthConfig{Contract: usageContract(), Link: "l", Flows: 1}); err == nil {
		t.Fatal("flow5 synth on a usage-v1 contract")
	}
}

// epochReading is a cumulative egress "all" reading of epoch over seconds
// [s, e) after the contract start.
func epochReading(c0 time.Time, s, e int, epoch, cum, delta uint64, id string) Reading {
	ps, pe := c0.Add(time.Duration(s)*time.Second), c0.Add(time.Duration(e)*time.Second)
	l := leaf.UsageV1{Bytes: delta, BytesCumulative: cum, Class: leaf.ClassAll, ConsumerID: "cu_lab000000001",
		Dir: leaf.DirEgress, EdgeID: "lab-edge-1", PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
		SchemaID: leaf.SchemaUsageV1}
	return Reading{Subject: "cu_lab000000001", Direction: leaf.DirEgress, PeriodStart: ps, PeriodEnd: pe,
		Units: delta, UnitsCum: cum, Epoch: epoch, RecordID: id, Leaves: []Sample{{Leaf: l, Cumulative: true}}}
}

// TestLateOlderEpochRecordIsStale: a record of epoch 1 delayed past the
// start of epoch 2, whose volume a later epoch-1 cumulative already carried,
// adds nothing and does not reset epoch 2's counters.
func TestLateOlderEpochRecordIsStale(t *testing.T) {
	c := usageContract()
	m := newMeter(t, c)
	c0 := c.Start()
	for _, r := range []Reading{
		epochReading(c0, 0, 10, 1, 100, 100, "a1"),
		epochReading(c0, 20, 30, 1, 300, 100, "a3"), // carries a2's gap: +200
		epochReading(c0, 30, 40, 2, 50, 50, "b1"),   // restart: +50
		epochReading(c0, 10, 20, 1, 200, 100, "a2"), // late, inside a3's cumulative
		epochReading(c0, 40, 50, 2, 80, 30, "b2"),   // epoch 2 continues: +30
		epochReading(c0, 25, 35, 1, 310, 10, "a4"),  // epoch 1's tail, past its mark: +10
	} {
		if _, err := m.Ingest(r); err != nil {
			t.Fatal(err)
		}
	}
	if got := m.Units()["egress.bytes"]; got != 390 {
		t.Fatalf("owed units %d, want 390", got)
	}
	ls, err := m.Close(1)
	if err != nil {
		t.Fatal(err)
	}
	if u := byKey(ls)["cu_lab000000001/lab-edge-1/all/egress"]; u.BytesCumulative != 390 {
		t.Fatalf("cumulative %d, want 390", u.BytesCumulative)
	}
	if m.Stats().Stale != 1 {
		t.Fatalf("stats %+v", m.Stats())
	}
}

// TestEvictedEpochReplayDropped: past MaxEpochMarks the oldest epoch's mark
// is evicted, and a cumulative sample of an unknown epoch ending at or
// before the evicted mark is dropped rather than counted as a fresh reset.
func TestEvictedEpochReplayDropped(t *testing.T) {
	c := usageContract()
	m := newMeter(t, c)
	c0 := c.Start()
	for e := 1; e <= MaxEpochMarks+1; e++ {
		if _, err := m.Ingest(epochReading(c0, e*2, e*2+1, uint64(e), 10, 10, fmt.Sprintf("e%d", e))); err != nil {
			t.Fatal(err)
		}
	}
	ok, err := m.Ingest(epochReading(c0, 1, 2, 1, 5, 5, "e1-late"))
	if err != nil || ok {
		t.Fatalf("late evicted-epoch record accepted: %v %v", ok, err)
	}
	if got := m.Units()["egress.bytes"]; got != uint64(10*(MaxEpochMarks+1)) {
		t.Fatalf("units %d", got)
	}
}

// TestBoundedMembersCaseFold: encoding/json matches keys without case, so
// "Classes" must not slip past the MaxClasses bound.
func TestBoundedMembersCaseFold(t *testing.T) {
	var b strings.Builder
	b.WriteString(`{"consumer_id":"cu_lab000000001","Classes":{`)
	for i := 0; i < MaxClasses+6; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `"c%02d":{"bytes":1,"packets":1,"txs":1}`, i)
	}
	b.WriteString(`}}`)
	if _, err := DecodeUsageWire([]byte(b.String())); !errors.Is(err, ErrWire) {
		t.Fatalf("fold variant of classes accepted: %v", err)
	}
	if _, err := DecodeUsageWire([]byte(`{"consumer_id":"cu_lab000000001","classes":{},"claſses":{}}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("Unicode fold variant accepted: %v", err)
	}
}

// TestLatestEndInChannelClamped: LatestEnd moves only on an in-channel
// period_end and never past now plus one period, so a reading before the
// channel or far in the future cannot pin it (and silence the station's
// settle delay).
func TestLatestEndInChannelClamped(t *testing.T) {
	c := usageContract()
	c0 := c.Start()
	now := c0.Add(10 * time.Second)
	m, err := New(Config{Contract: c, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	p := c.Period()
	if _, err := m.Ingest(epochReading(c0, -int(2*p/time.Second), -int(p/time.Second), 1, 10, 10, "pre")); err != nil {
		t.Fatal(err)
	}
	if !m.LatestEnd().IsZero() {
		t.Fatalf("a reading before the channel moved LatestEnd to %s", m.LatestEnd())
	}
	if _, err := m.Ingest(epochReading(c0, 0, 10, 1, 20, 10, "a")); err != nil {
		t.Fatal(err)
	}
	if got := m.LatestEnd(); !got.Equal(c0.Add(10 * time.Second)) {
		t.Fatalf("LatestEnd %s after an in-channel reading", got)
	}
	far := int(3 * p / time.Second)
	if _, err := m.Ingest(epochReading(c0, far-10, far, 1, 30, 10, "far")); err != nil {
		t.Fatal(err)
	}
	if got, lim := m.LatestEnd(), now.Add(p); !got.Equal(lim) {
		t.Fatalf("LatestEnd %s after a far reading, want clamped to %s", got, lim)
	}
}

// TestReached: a period is reached by an accepted reading that
// covers its end (starts before it, ends at or after it), aligned or not,
// and over a multi-period span; a reading wholly in the next period does
// not reach it, nor does a stale reading; Close prunes.
func TestReached(t *testing.T) {
	c := usageContract()
	c0 := c.Start()
	p := int(c.Period() / time.Second)
	fresh := func(rs ...Reading) *Meter {
		t.Helper()
		m, err := New(Config{Contract: c, Now: func() time.Time { return c0.Add(time.Hour) }})
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rs {
			if _, err := m.Ingest(r); err != nil {
				t.Fatal(err)
			}
		}
		return m
	}
	// wholly in period 2 (starts at period 1's end): period 1 not reached.
	m := fresh(epochReading(c0, p, 2*p, 1, 10, 10, "next"))
	if m.Reached(1) || !m.Reached(2) {
		t.Fatalf("a period 2 reading: reached(1)=%v reached(2)=%v", m.Reached(1), m.Reached(2))
	}
	// Stale (older than one already taken): reaches nothing more.
	m = fresh(epochReading(c0, p, 2*p, 1, 10, 10, "next"), epochReading(c0, p/2, p+p/2, 1, 5, 5, "stale"))
	if m.Stats().Stale != 1 || m.Reached(1) {
		t.Fatalf("stale reading: %+v reached(1)=%v", m.Stats(), m.Reached(1))
	}
	// Unaligned (a source on its own boundaries): covers period 1's end.
	m = fresh(epochReading(c0, p/2+7, p+p/2+7, 1, 10, 10, "unaligned"))
	if !m.Reached(1) || m.Reached(2) {
		t.Fatalf("unaligned: reached(1)=%v reached(2)=%v", m.Reached(1), m.Reached(2))
	}
	if _, err := m.Close(1); err != nil {
		t.Fatal(err)
	}
	if m.Reached(1) {
		t.Fatal("close did not prune period 1")
	}
	// A multi-period span reaches every end it covers, not one past it.
	m = fresh(epochReading(c0, p-3, 3*p+5, 1, 10, 10, "span"))
	if !m.Reached(1) || !m.Reached(2) || !m.Reached(3) || m.Reached(4) {
		t.Fatalf("span: %v %v %v %v", m.Reached(1), m.Reached(2), m.Reached(3), m.Reached(4))
	}
}

// Used counts a late reading in the closed periods, and Early only what
// comes, after Join, from before the joined period's end.
func TestMeterUsedAndEarly(t *testing.T) {
	c := usageContract()
	m := newMeter(t, c)
	iv := int(c.Settlement.IntervalSec)
	in := func(n int, units uint64) {
		t.Helper()
		r := epochReading(c.Start(), (n-1)*iv, n*iv, 1, units, units, fmt.Sprintf("%d-%d", n, units))
		r.Leaves[0].Cumulative = false // deltas: none is stale to another
		if ok, err := m.Ingest(r); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	dim := ""
	sum := func(u map[string]uint64) uint64 {
		if dim == "" {
			for d, v := range u {
				if v > 0 {
					dim = d
				}
			}
		}
		return u[dim]
	}
	in(1, 100)
	in(2, 20)
	sum(m.Units())
	if _, err := m.Close(1); err != nil {
		t.Fatal(err)
	}
	in(1, 3) // late
	early := func() map[string]uint64 {
		u, _ := m.Early()
		return u
	}
	if a, b, e := sum(m.Used(1)), sum(m.Units()), early(); a != 103 || b != 123 || len(e) != 0 || sum(m.ClosedUnits()) != 100 {
		t.Fatalf("through 1: %d, in all %d, early %v", a, b, e)
	}
	if err := m.Join(1); err != nil {
		t.Fatal(err)
	}
	in(1, 7)
	in(3, 1)
	if e := sum(early()); e != 7 || sum(m.Used(1)) != 110 || sum(m.Used(2)) != 130 || sum(m.Units()) != 131 {
		t.Fatalf("early %d, through 1 %d, 2 %d", e, sum(m.Used(1)), sum(m.Used(2)))
	}
	if _, err := m.Close(2); err != nil {
		t.Fatal(err)
	}
	if a := sum(m.Used(2)); a != 130 || sum(early()) != 7 {
		t.Fatalf("through 2 after its close: %d", a)
	}
}

// TestMeterMadeUp: a cumulative that makes up for lost records holds use that
// may be of each of their periods, until its own is closed.
func TestMeterMadeUp(t *testing.T) {
	c := usageContract()
	m := newMeter(t, c)
	iv, cum := int(c.Settlement.IntervalSec), uint64(0)
	in := func(n int, units uint64, lost bool) {
		t.Helper()
		if cum += units; lost {
			return
		}
		if ok, err := m.Ingest(epochReading(c.Start(), (n-1)*iv, n*iv, 1, cum, units, fmt.Sprint(n))); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	used := func(n uint64, want uint64) {
		t.Helper()
		for d, u := range m.Used(n) {
			if u != want && u != 0 {
				t.Fatalf("through %d: %s %d, want %d", n, d, u, want)
			}
		}
	}
	in(1, 100, false)
	if _, err := m.Close(1); err != nil {
		t.Fatal(err)
	}
	if err := m.Join(1); err != nil {
		t.Fatal(err)
	}
	for n, units := range []uint64{10, 20, 30} {
		in(n+2, units, true)
	}
	in(5, 7, false)
	used(1, 100) // it had read 1
	used(2, 160) // all it made up for
	used(4, 160)
	used(5, 167)
	if e, _ := m.Early(); len(e) != 0 {
		t.Fatalf("early %v: none is of 1", e)
	}
	for n := uint64(2); n <= 5; n++ {
		if _, err := m.Close(n); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Join(5); err != nil {
		t.Fatal(err)
	}
	in(6, 5, true)
	in(7, 5, false)
	if _, through := m.Early(); through != 5 {
		t.Fatalf("early through %d: 6 is after the join", through)
	}
	if err := m.Join(8); err != nil {
		t.Fatal(err)
	}
	in(8, 5, true)
	in(9, 5, true)
	in(10, 5, false)
	if _, through := m.Early(); through != 9 {
		t.Fatalf("early through %d, want 9", through)
	}
}

// TestTimely tells the use of earlier periods apart from a period's own: a
// record that came after its period closed, and what a cumulative makes up
// for lost ones. A steady source one period behind counts as one period.
func TestTimely(t *testing.T) {
	m := newMeter(t, usageContract())
	cfg := UsageRecordConfig{Contract: usageContract()}
	at := func(n int) string {
		return usageContract().Start().Add(time.Duration(n) * time.Minute).Format(time.RFC3339)
	}
	cum := uint64(0)
	take := func(n int, bytes uint64) {
		t.Helper()
		cum += bytes
		r, ok, err := cfg.Map(&UsageWire{ConsumerID: "cu_lab000000001", EdgeID: "e", Bytes: bytes, BytesTotal: cum, Epoch: 1,
			RecordID: fmt.Sprint(n), PeriodStart: at(n - 1), PeriodEnd: at(n)}, 0)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		if _, err := m.Ingest(r); err != nil {
			t.Fatal(err)
		}
	}
	check := func(n, want, over uint64) {
		t.Helper()
		st := m.Export()
		if err := m.Import(st); err != nil {
			t.Fatal(err)
		}
		if u, o := m.Timely(n); u["egress.bytes"] != want || o != over {
			t.Fatalf("period %d: %d over %d, want %d over %d", n, u["egress.bytes"], o, want, over)
		}
		if _, err := m.Close(n); err != nil {
			t.Fatal(err)
		}
	}
	take(1, 10)
	check(1, 10, 0)
	check(2, 10, 0) // its record comes after it closed
	check(3, 10, 0) // and so does this one's
	take(2, 10)
	take(3, 10)
	take(4, 7)
	check(4, 17, 2)
	take(5, 10)
	check(5, 47, 0)
	cum += 20 // the records of 6 and 7 are lost
	check(6, 47, 0)
	check(7, 47, 0)
	take(8, 10)
	check(8, 57, 2)
	check(9, 77, 0)
	take(9, 10)
	check(10, 77, 1)
}
