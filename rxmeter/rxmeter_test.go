package rxmeter

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

const iv = 5 * time.Second

func newTest(t *testing.T, cfg Config) (*Counter, *clock) {
	t.Helper()
	clk := &clock{now: time.Unix(1_790_000_002, 500_000_000)}
	cfg.ConsumerID, cfg.EdgeID, cfg.Interval, cfg.Now = "paid", "lab-edge-1", iv, clk.Now
	if cfg.Counts == nil {
		cfg.Counts = AllCounts
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c, clk
}

func all(c *Counter) []Record { r, _ := c.Records(0, 1<<20, ""); return r }

func ts(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestPeriodsTotalsHeartbeats(t *testing.T) {
	c, clk := newTest(t, Config{ChannelID: "ch1"})
	c.Add(100, 1, 1)
	clk.now = clk.now.Add(3 * time.Second) // crosses the first boundary at +2.5 s
	c.Add(50, 2, 3)
	clk.now = clk.now.Add(3 * iv)
	c.Tick()
	r := all(c)
	if len(r) != 4 {
		t.Fatalf("%d records", len(r))
	}
	if !r[0].Fresh || r[1].Fresh || r[0].Bytes != 100 || r[1].Bytes != 50 || r[1].Packets != 2 || r[1].Txs != 3 {
		t.Fatalf("records %+v", r[:2])
	}
	if ts(t, r[0].PeriodEnd).UnixNano()%int64(iv) != 0 || ts(t, r[0].PeriodStart).UnixNano()%int64(iv) == 0 {
		t.Fatalf("first period %s..%s", r[0].PeriodStart, r[0].PeriodEnd)
	}
	for i, x := range r {
		if i > 0 && (x.PeriodStart != r[i-1].PeriodEnd || ts(t, x.PeriodEnd).Sub(ts(t, x.PeriodStart)) != iv) {
			t.Errorf("record %d %s..%s", i, x.PeriodStart, x.PeriodEnd)
		}
		if x.ChannelID != "ch1" || x.Seq != uint64(i+1) || x.IntervalSec != 5 || x.EdgeID != "lab-edge-1" {
			t.Errorf("record %d %+v", i, x)
		}
	}
	if r[3].Bytes != 0 || r[3].BytesTotal != 150 || r[3].PacketsTotal != 3 || r[3].TxsTotal != 4 || r[3].Classes != nil {
		t.Errorf("heartbeat %+v", r[3])
	}
	if r[1].Classes[DefaultClass] != (ClassVolume{50, 2, 3}) {
		t.Errorf("classes %+v", r[1].Classes)
	}
	ids := map[string]bool{}
	for _, x := range r {
		if ids[x.RecordID] {
			t.Errorf("duplicate record id %s", x.RecordID)
		}
		ids[x.RecordID] = true
	}
	// Stable: the same record reads the same.
	if again := all(c); again[0].RecordID != r[0].RecordID {
		t.Error("record id changed")
	}
}

func TestResetAndFlush(t *testing.T) {
	c, clk := newTest(t, Config{ChannelID: "ch1"})
	c.Add(100, 1, 1)
	clk.now = clk.now.Add(4 * time.Second)
	c.Add(10, 1, 1)
	c.Reset()
	e0 := all(c)[0].Epoch
	c.Add(7, 1, 1)
	clk.now = clk.now.Add(iv)
	c.Add(5, 1, 1)
	clk.now = clk.now.Add(time.Second)
	c.Flush()
	c.Add(1000, 1, 1) // after Flush: not counted
	clk.now = clk.now.Add(3 * iv)
	r := all(c)
	if len(r) != 4 {
		t.Fatalf("%d records: %+v", len(r), r)
	}
	// r[1]: the pre-reset final partial; r[2]: fresh partial after Reset; r[3]: Flush partial.
	if r[1].Fresh || r[1].BytesTotal != 110 || ts(t, r[1].PeriodEnd).UnixNano()%int64(iv) == 0 {
		t.Errorf("reset partial %+v", r[1])
	}
	if !r[2].Fresh || r[2].BytesTotal != 7 || r[2].Epoch <= e0 || r[2].PeriodStart != r[1].PeriodEnd {
		t.Errorf("after reset %+v (epoch before %d)", r[2], e0)
	}
	if r[3].Fresh || r[3].BytesTotal != 12 || r[3].Epoch != r[2].Epoch || !ts(t, r[3].PeriodEnd).Equal(clk.now.Add(-3*iv)) {
		t.Errorf("flush %+v", r[3])
	}
	c.Reset() // restarts after Flush
	c.Add(1, 1, 1)
	clk.now = clk.now.Add(iv)
	c.Tick()
	if r := all(c); len(r) != 5 || !r[4].Fresh || r[4].BytesTotal != 1 {
		t.Errorf("after flush+reset %+v", r[len(r)-1])
	}
}

func TestChannelAndScale(t *testing.T) {
	c, clk := newTest(t, Config{ScaleBP: 9000})
	c.Add(1000, 1, 1)
	clk.now = clk.now.Add(3 * time.Second)
	c.SetChannel("ch2")
	c.Add(2000, 1, 1)
	clk.now = clk.now.Add(iv)
	c.Tick()
	r := all(c)
	if r[0].ChannelID != "ch2" || r[0].Bytes != 900 || r[0].Classes[DefaultClass].Bytes != 900 || r[1].BytesTotal != 2700 {
		t.Errorf("%+v", r)
	}
}

func TestTeeCursorRetention(t *testing.T) {
	c, clk := newTest(t, Config{Retain: 3})
	clk.now = clk.now.Add(10 * iv)
	srv := httptest.NewServer(c)
	defer srv.Close()
	get := func(q string) (out struct {
		Usage      []Record `json:"usage"`
		Cursor     uint64   `json:"cursor"`
		Generation uint64   `json:"generation"`
	}) {
		resp, err := http.Get(srv.URL + "/v1/usage/tee?" + q)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	a := get("since=0")
	if len(a.Usage) != 3 || a.Usage[0].Seq != 8 || a.Cursor != 10 || a.Generation != c.Generation() || a.Generation == 0 {
		t.Fatalf("%+v", a)
	}
	if b := get("since=9&limit=5"); len(b.Usage) != 1 || b.Cursor != 10 {
		t.Errorf("%+v", b)
	}
	if b := get("since=10"); len(b.Usage) != 0 || b.Cursor != 10 {
		t.Errorf("%+v", b)
	}
	if b := get("since=0&limit=1"); len(b.Usage) != 1 || b.Cursor != 8 {
		t.Errorf("%+v", b)
	}
	if b := get("since=0&consumer=other"); len(b.Usage) != 0 || b.Cursor != 10 {
		t.Errorf("%+v", b)
	}
	for _, q := range []string{"since=x", "limit=0"} {
		resp, _ := http.Get(srv.URL + "/?" + q)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: %d", q, resp.StatusCode)
		}
	}
}

func TestTeeAccess(t *testing.T) {
	c, _ := newTest(t, Config{Token: "tk"})
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/usage/tee", nil)
	req.RemoteAddr = "192.0.2.1:1234"
	req.Header.Set("Authorization", "Bearer tk")
	c.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Errorf("remote: %d", w.Code)
	}
	req.RemoteAddr = "[::1]:1234"
	w = httptest.NewRecorder()
	c.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("loopback: %d", w.Code)
	}
	req.Header.Del("Authorization")
	w = httptest.NewRecorder()
	c.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("no token: %d", w.Code)
	}
}

func TestConfig(t *testing.T) {
	for _, cfg := range []Config{{Interval: iv}, {ConsumerID: "x"}, {ConsumerID: "x", Interval: 1500 * time.Millisecond}} {
		if _, err := New(cfg); err == nil {
			t.Errorf("accepted %+v", cfg)
		}
	}
}

// TestEdges: a Reset in the same second still moves the epoch; a Reset or
// Flush inside the unaligned first period emits nothing; nothing is
// emitted after Flush.
func TestEdges(t *testing.T) {
	c, clk := newTest(t, Config{})
	c.Add(5, 1, 1)
	c.Reset()
	c.Reset()
	clk.now = clk.now.Add(time.Second)
	c.Flush()
	if r := all(c); len(r) != 0 {
		t.Fatalf("emitted %+v", r)
	}
	if c.epoch != clk.now.Unix()+1 {
		t.Errorf("epoch %d, now %d", c.epoch, clk.now.Unix())
	}
	clk.now = clk.now.Add(3 * iv)
	c.Add(5, 1, 1)
	clk.now = clk.now.Add(3 * iv)
	c.Add(5, 1, 1)
	c.Tick()
	if r := all(c); len(r) != 0 {
		t.Fatalf("emitted after Flush %+v", r)
	}
}

func TestAddBytes(t *testing.T) {
	c, clk := newTest(t, Config{})
	c.AddBytes(100, 1)
	clk.now = clk.now.Add(iv)
	c.Tick()
	r := all(c)
	if len(r) != 1 || r[0].Bytes != 100 || r[0].Packets != 1 || r[0].Txs != 0 || r[0].TxsTotal != 0 || r[0].Classes != nil {
		t.Errorf("%+v", r)
	}
}

func TestCounts(t *testing.T) {
	c, clk := newTest(t, Config{Counts: []string{"packets", "bytes"}})
	if got := c.Counts(); len(got) != 2 || got[0] != "bytes" || got[1] != "packets" {
		t.Fatalf("counts %v", got)
	}
	c.Add(10, 1, 3)
	clk.now = clk.now.Add(iv)
	c.Tick()
	if r := all(c); r[0].Txs != 0 || r[0].Classes != nil || r[0].Bytes != 10 {
		t.Errorf("%+v", r[0])
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "127.0.0.1:1"
	c.ServeHTTP(w, req)
	var d struct {
		Counts []string `json:"counts"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &d)
	if len(d.Counts) != 2 || d.Counts[1] != "packets" {
		t.Errorf("tee counts %s", w.Body.String())
	}
	def, _ := New(Config{ConsumerID: "x", Interval: iv})
	if got := def.Counts(); len(got) != 2 || got[0] != "bytes" || got[1] != "packets" {
		t.Errorf("default counts %v", got)
	}
	clk3 := &clock{now: time.Unix(1_790_000_000, 0)}
	def, _ = New(Config{ConsumerID: "x", Interval: iv, Now: clk3.Now})
	def.Add(10, 1, 4)
	clk3.now = clk3.now.Add(iv)
	def.Tick()
	if r := all(def); r[0].Txs != 0 || r[0].Classes != nil {
		t.Errorf("default counted txs or classes: %+v", r[0])
	}
	tx, clk2 := newTest(t, Config{Counts: []string{"bytes", "packets", "txs"}})
	tx.AddClass("blk", 5, 1, 2)
	clk2.now = clk2.now.Add(iv)
	tx.Tick()
	if r := all(tx); r[0].Txs != 2 || r[0].Classes != nil {
		t.Errorf("txs without classes %+v", r[0])
	}
	// Bytes alone (a byte-stream relay): packets are not recorded.
	bo, clk4 := newTest(t, Config{Counts: []string{"bytes"}})
	bo.Add(10, 3, 0)
	clk4.now = clk4.now.Add(iv)
	bo.Tick()
	if r := all(bo); r[0].Bytes != 10 || r[0].Packets != 0 || r[0].PacketsTotal != 0 {
		t.Errorf("bytes-only counter recorded packets: %+v", r[0])
	}
	if got := bo.Counts(); len(got) != 1 || got[0] != "bytes" {
		t.Errorf("bytes-only counts %v", got)
	}
	for _, bad := range [][]string{{"packets"}, {"bytes", "packets", "ingress"}, {"txs", "packets"}} {
		if _, err := New(Config{ConsumerID: "x", Interval: iv, Counts: bad}); err == nil {
			t.Errorf("accepted counts %v", bad)
		}
	}
}

// TestChannelTotals (R312): a stamped record carries the cumulatives over
// this epoch's records stamped with its channel; unstamped periods are in
// the lifetime totals only, and a new channel starts its own from zero.
func TestChannelTotals(t *testing.T) {
	c, clk := newTest(t, Config{ChannelID: "ch1"})
	step := func(ch string, b int) Record {
		c.SetChannel(ch)
		c.Add(b, 1, 1)
		clk.now = clk.now.Add(iv)
		c.Tick()
		r := all(c)
		return r[len(r)-1]
	}
	chTotal := func(r Record) int64 {
		if r.ChannelBytesTotal == nil {
			return -1
		}
		if r.ChannelPacketsTotal == nil || r.ChannelTxsTotal == nil {
			t.Fatalf("channel totals partly set %+v", r)
		}
		return int64(*r.ChannelBytesTotal)
	}
	var lastSeries uint64
	for i, tc := range []struct {
		ch           string
		b            int
		total, chTot int64
		newRun       bool
	}{
		{"ch1", 100, 100, 100, true},
		{"", 1000, 1100, -1, false},
		{"ch1", 10, 1110, 110, false},
		{"ch2", 7, 1117, 7, true},
		{"ch1", 1, 1118, 1, true},
	} {
		r := step(tc.ch, tc.b)
		if r.ChannelID != tc.ch || int64(r.BytesTotal) != tc.total || chTotal(r) != tc.chTot {
			t.Fatalf("step %d: %+v (channel total %d)", i, r, chTotal(r))
		}
		// A new run of the channel totals (a new channel here) has a new
		// series; the same run keeps it.
		switch {
		case tc.ch == "" && r.ChannelSeries != 0:
			t.Fatalf("step %d: unstamped record with series %d", i, r.ChannelSeries)
		case tc.ch != "" && (r.ChannelSeries == 0 || (i > 0 && tc.newRun == (r.ChannelSeries == lastSeries))):
			t.Fatalf("step %d: series %d after %d", i, r.ChannelSeries, lastSeries)
		}
		if tc.ch != "" {
			lastSeries = r.ChannelSeries
		}
	}
}
