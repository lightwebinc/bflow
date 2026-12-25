package meter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/rxmeter"
)

// fakeClock is a settable clock for rxmeter.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (f *fakeClock) Now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.now }
func (f *fakeClock) add(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

func newRx(t *testing.T, clk *fakeClock, interval time.Duration, channel string) *rxmeter.Counter {
	t.Helper()
	c, err := rxmeter.New(rxmeter.Config{ConsumerID: "cu_lab000000001", EdgeID: "lab-edge-1", ChannelID: channel,
		Interval: interval, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// rxScenario drives a Counter through every shape it emits: a fresh partial
// after start, full periods, idle heartbeats, a Reset (its final partial and
// the fresh partial after it), and the shutdown Flush partial.
func rxScenario(clk *fakeClock, rx *rxmeter.Counter, interval time.Duration) {
	step := interval / 4
	for i := 0; i < 12; i++ { // three periods of traffic
		rx.Add(1000, 1, 1)
		clk.add(step)
	}
	clk.add(3 * interval) // idle: heartbeats
	rx.Tick()
	clk.add(interval/3 + 7*time.Millisecond)
	rx.Add(500, 1, 1)
	rx.Reset()
	for i := 0; i < 10; i++ {
		rx.Add(700, 1, 2)
		clk.add(step)
	}
	clk.add(interval / 5)
	rx.Add(300, 1, 1)
	rx.Flush()
}

func allRecords(rx *rxmeter.Counter) []rxmeter.Record {
	recs, _ := rx.Records(0, 1<<20, "")
	return recs
}

// TestRxmeterPassesTee: every record the Counter emits, served on its own
// tee, passes bflow's UsageTee (decode, Map, channel, misaligned) with
// nothing refused, and the readings carry the Counter's totals.
func TestRxmeterPassesTee(t *testing.T) {
	c := usageContract()
	interval := c.Period()
	clk := &fakeClock{now: time.Unix(1_790_000_000, 0).Truncate(interval).Add(interval/3 + 123*time.Millisecond)}
	rx := newRx(t, clk, interval, c.ChannelID)
	srv := httptest.NewServer(rx)
	t.Cleanup(srv.Close)
	tee, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: srv.URL + "/v1/usage/tee"})
	if err != nil {
		t.Fatal(err)
	}
	var got []Reading
	poll := func() {
		rs, err := tee.Poll(context.Background())
		if err != nil {
			t.Fatalf("poll: %v", err)
		}
		got = append(got, rs...)
	}
	poll()
	rxScenario(clk, rx, interval)
	poll()
	poll()
	recs := allRecords(rx)
	st := tee.Stats()
	if st.Refused != 0 || st.PeriodMismatch != 0 || st.Unstamped != 0 || st.OtherChannel != 0 {
		t.Fatalf("tee stats %+v", st)
	}
	if len(got) != len(recs) || len(recs) < 8 {
		t.Fatalf("%d readings for %d records", len(got), len(recs))
	}
	var fresh, partialEnd int
	for i, r := range recs {
		start, _ := time.Parse(time.RFC3339Nano, r.PeriodStart)
		end, _ := time.Parse(time.RFC3339Nano, r.PeriodEnd)
		if why := misaligned(start, end, interval, r.Fresh); why != "" {
			t.Errorf("record %d refused: %s", i, why)
		}
		if got[i].RecordID != r.RecordID || got[i].UnitsCum != r.BytesTotal || got[i].Units != r.Bytes {
			t.Errorf("reading %d %+v vs record %+v", i, got[i], r)
		}
		if r.Fresh {
			fresh++
		}
		if end.UnixNano()%int64(interval) != 0 {
			partialEnd++
		}
	}
	if fresh != 2 || partialEnd != 2 {
		t.Errorf("fresh %d (want start + reset), final partials %d (want reset + flush)", fresh, partialEnd)
	}
}

// shapeKey classifies a period the way misaligned does.
func shapeKey(start, end time.Time, interval time.Duration, fresh bool) string {
	al := func(at time.Time) bool { return at.UnixNano()%int64(interval) == 0 }
	d := end.Sub(start)
	cmp := "eq"
	switch {
	case d <= 0:
		cmp = "nonpos"
	case d < interval:
		cmp = "lt"
	case d > interval:
		cmp = "gt"
	}
	return fmt.Sprintf("as=%v ae=%v len=%s fresh=%v", al(start), al(end), cmp, fresh)
}

// TestRxmeterShapeVectors: each shape the Counter emits (aligned, fresh
// partial after start, after Reset, final Flush partial) is a shape the
// shared vectors accept, and misaligned accepts the Counter's record; the
// fresh partial with its flag cleared is a shape the vectors refuse, and
// misaligned refuses it.
func TestRxmeterShapeVectors(t *testing.T) {
	b, err := os.ReadFile("testdata/tee-shapes.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Vectors []struct {
			Name        string    `json:"name"`
			Start       time.Time `json:"start"`
			End         time.Time `json:"end"`
			IntervalSec int64     `json:"interval_sec"`
			Fresh       bool      `json:"fresh"`
			Accept      bool      `json:"accept"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	type vec struct {
		name   string
		accept bool
	}
	byShape := map[string]vec{}
	for _, v := range f.Vectors {
		iv := time.Duration(v.IntervalSec) * time.Second
		if iv <= 0 {
			continue
		}
		k := shapeKey(v.Start, v.End, iv, v.Fresh)
		if _, ok := byShape[k]; !ok {
			byShape[k] = vec{v.Name, v.Accept}
		}
	}
	const interval = 60 * time.Second
	clk := &fakeClock{now: time.Date(2026, 9, 28, 0, 0, 17, 250_000_000, time.UTC)}
	rx := newRx(t, clk, interval, usageContract().ChannelID)
	rxScenario(clk, rx, interval)
	seen := map[string]bool{}
	var freshPartial *rxmeter.Record
	recs := allRecords(rx)
	for i := range recs {
		r := recs[i]
		start, _ := time.Parse(time.RFC3339Nano, r.PeriodStart)
		end, _ := time.Parse(time.RFC3339Nano, r.PeriodEnd)
		k := shapeKey(start, end, interval, r.Fresh)
		v, ok := byShape[k]
		if !ok {
			t.Errorf("record %d shape %s has no vector", i, k)
			continue
		}
		if !v.accept {
			t.Errorf("record %d shape %s matches refused vector %q", i, k, v.name)
		}
		if why := misaligned(start, end, interval, r.Fresh); why != "" {
			t.Errorf("record %d (%s) refused: %s", i, k, why)
		}
		if !seen[k] {
			seen[k] = true
			t.Logf("record %d %s .. %s fresh=%v: vector %q", i, r.PeriodStart, r.PeriodEnd, r.Fresh, v.name)
		}
		if r.Fresh && start.UnixNano()%int64(interval) != 0 && freshPartial == nil {
			freshPartial = &recs[i]
		}
	}
	for _, want := range []string{
		"as=true ae=true len=eq fresh=false",  // aligned
		"as=false ae=true len=lt fresh=true",  // fresh partial after start and after Reset
		"as=true ae=false len=lt fresh=false", // final partial (Reset, Flush)
	} {
		if !seen[want] {
			t.Errorf("scenario did not emit shape %s", want)
		}
	}
	if freshPartial == nil {
		t.Fatal("no fresh partial")
	}
	start, _ := time.Parse(time.RFC3339Nano, freshPartial.PeriodStart)
	end, _ := time.Parse(time.RFC3339Nano, freshPartial.PeriodEnd)
	k := shapeKey(start, end, interval, false)
	if v, ok := byShape[k]; !ok || v.accept {
		t.Errorf("unflagged partial shape %s: vector %+v, want a refusing vector", k, v)
	}
	if why := misaligned(start, end, interval, false); why == "" {
		t.Error("unflagged unaligned partial accepted")
	} else {
		t.Logf("unflagged partial refused: %s", why)
	}
}
