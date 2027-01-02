package meter

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/summary"
)

// fakeTee serves the aggregator's tee contract: records past since, an
// optional consumer filter, the cursor of the last record scanned, and a
// generation.
type fakeTee struct {
	mu    sync.Mutex
	recs  []map[string]any
	gen   uint64
	token string
	asked []string
}

func (f *fakeTee) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, r.URL.RawQuery)
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
	consumer := r.URL.Query().Get("consumer")
	out := []map[string]any{}
	cur := since
	for i, rec := range f.recs {
		seq := uint64(i + 1)
		if seq <= since {
			continue
		}
		if consumer == "" || rec["consumer_id"] == consumer {
			out = append(out, rec)
		}
		cur = seq
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"usage": out, "cursor": cur, "generation": f.gen})
}

func (f *fakeTee) load(t *testing.T) {
	t.Helper()
	ch := usageContract().ChannelID
	fh, err := os.Open("testdata/usage-records.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		var m map[string]any
		d := json.NewDecoder(stringsReader(sc.Text()))
		d.UseNumber()
		// The aggregator journals the listener's records, which carry no
		// floats (the tee strips the aggregator's own rate_per_gb).
		if d.Decode(&m) == nil && !strings.Contains(sc.Text(), "1.5") {
			m["seq"] = json.Number(strconv.Itoa(len(f.recs) + 1))
			m["channel_id"] = ch
			chanTotalsFromLifetime(m)
			f.recs = append(f.recs, m)
		}
	}
}

type sr struct {
	s string
	i int
}

func stringsReader(s string) io.Reader { return &sr{s: s} }
func (r *sr) Read(p []byte) (int, error) {
	if r.i >= len(r.s) {
		return 0, io.EOF
	}
	n := copy(p, r.s[r.i:])
	r.i += n
	return n, nil
}

// TestUsageTeeEqualsRecordFile: the live tee maps the same records to the
// same readings as the recorded file (TPNIL EDGE-CHANNEL-MODE 4), apart
// from the epoch, which the generation mixes.
func TestUsageTeeEqualsRecordFile(t *testing.T) {
	c := usageContract()
	ft := &fakeTee{gen: 0, token: "tk"}
	ft.load(t)
	srv := httptest.NewServer(ft)
	defer srv.Close()
	tee, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c, EdgeID: "lab-edge-cfg"}, URL: srv.URL + "/v1/usage/tee", Token: "tk"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := tee.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	fh, _ := os.Open("testdata/usage-records.jsonl")
	defer func() { _ = fh.Close() }()
	want, _ := NewUsageRecordLines(fh, UsageRecordConfig{Contract: c, EdgeID: "lab-edge-cfg"}).Poll(context.Background())
	for i := range want {
		want[i].Epoch = mixSeries(want[i].Epoch, 1) // the tee's records carry channel series 1
	}
	if len(got) == 0 || !reflect.DeepEqual(got, want) {
		t.Fatalf("tee readings differ from the file's: %d vs %d", len(got), len(want))
	}
	// Nothing new: an empty read, the cursor held.
	if more, err := tee.Poll(context.Background()); err != nil || len(more) != 0 {
		t.Fatalf("second poll: %d %v", len(more), err)
	}
	if last := ft.asked[len(ft.asked)-1]; last != "limit=16384&since="+strconv.Itoa(len(ft.recs)) {
		t.Fatalf("second poll asked %q", last)
	}
}

func TestUsageTeeGenerationReset(t *testing.T) {
	c := usageContract()
	ft := &fakeTee{gen: 7, token: "tk"}
	ft.load(t)
	srv := httptest.NewServer(ft)
	defer srv.Close()
	tee, _ := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c, EdgeID: "e"}, URL: srv.URL + "/v1/usage/tee", Token: "tk"})
	first, err := tee.Poll(context.Background())
	if err != nil || len(first) == 0 {
		t.Fatal(err)
	}
	// The aggregator restarts with a memory journal: seq from 1, a new
	// generation. The adapter must re-read from 0, not skip to its cursor.
	ft.mu.Lock()
	ft.recs, ft.gen = ft.recs[:2], 8
	ft.mu.Unlock()
	again, err := tee.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if tee.Stats().GenerationResets != 1 || len(again) == 0 {
		t.Fatalf("reset %+v, %d readings", tee.Stats(), len(again))
	}
	if again[0].Epoch == first[0].Epoch {
		t.Fatal("a new generation did not change the epoch")
	}
	// The cursor follows the new journal: its next record is read.
	ft.mu.Lock()
	ft.recs = append(ft.recs, ft.recs[1])
	ft.mu.Unlock()
	if next, err := tee.Poll(context.Background()); err != nil || len(next) != 1 {
		t.Fatalf("after reset: %d readings, %v (cursor %d)", len(next), err, tee.cursor)
	}
}

func TestUsageTeeOneSubjectFilters(t *testing.T) {
	c := usageContract()
	c.Arrangement.Subjects = []string{"cu_lab000000001"}
	ft := &fakeTee{token: "tk"}
	ft.load(t)
	srv := httptest.NewServer(ft)
	defer srv.Close()
	tee, _ := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c, EdgeID: "e"}, URL: srv.URL + "/v1/usage/tee", Token: "tk"})
	if _, err := tee.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if q := ft.asked[0]; q != "consumer=cu_lab000000001&limit=16384&since=0" {
		t.Fatalf("asked %q", q)
	}
}

func TestUsageTeeRefusals(t *testing.T) {
	c := usageContract()
	for _, u := range []string{"http://192.0.2.1:9700/v1/usage/tee", "ftp://127.0.0.1/x", "http://u:p@127.0.0.1/v1/usage/tee", "http://127.0.0.1/v1/usage/tee?since=9", "https:///x"} {
		if _, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: u}); !errors.Is(err, ErrTee) {
			t.Errorf("%s: %v", u, err)
		}
	}
	if _, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: bgwContract()}, URL: "http://127.0.0.1/v1/usage/tee"}); !errors.Is(err, ErrTee) {
		t.Errorf("bgw contract: %v", err)
	}
	if _, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: "https://agg.example:9443/v1/usage/tee"}); err != nil {
		t.Errorf("https seam refused: %v", err)
	}
	ft := &fakeTee{token: "right"}
	srv := httptest.NewServer(ft)
	defer srv.Close()
	tee, _ := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: srv.URL + "/v1/usage/tee", Token: "wrong"})
	if _, err := tee.Poll(context.Background()); !errors.Is(err, ErrTee) {
		t.Fatalf("401 not an error: %v", err)
	}
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"usage":[],"cursor":0,"generation":1,"pad":"`)
		_, _ = w.Write(make([]byte, MaxPullBytes))
		_, _ = fmt.Fprint(w, `"}`)
	}))
	defer big.Close()
	tee, _ = NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: big.URL + "/v1/usage/tee"})
	if _, err := tee.Poll(context.Background()); !errors.Is(err, ErrTee) {
		t.Fatalf("oversize: %v", err)
	}
	back := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"usage":[{"consumer_id":"x"}],"cursor":0,"generation":1}`)
	}))
	defer back.Close()
	tee, _ = NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: back.URL + "/v1/usage/tee"})
	tee.cursor = 5
	tee.gen = 1
	if _, err := tee.Poll(context.Background()); !errors.Is(err, ErrTee) {
		t.Fatalf("cursor behind: %v", err)
	}
}

func TestParseUsageTeeSpec(t *testing.T) {
	for in, want := range map[string][2]string{
		"http://127.0.0.1:9700/v1/usage/tee":            {"http://127.0.0.1:9700/v1/usage/tee", ""},
		"http://127.0.0.1:9700/v1/usage/tee:lab-edge-1": {"http://127.0.0.1:9700/v1/usage/tee", "lab-edge-1"},
		"https://[2001:db8::1]:9443/v1/usage/tee:e1":    {"https://[2001:db8::1]:9443/v1/usage/tee", "e1"},
	} {
		u, e, err := ParseUsageTeeSpec(in)
		if err != nil || u != want[0] || e != want[1] {
			t.Errorf("%s: %q %q %v", in, u, e, err)
		}
	}
	for _, bad := range []string{"127.0.0.1:9700", "http://127.0.0.1:9700"} {
		if _, _, err := ParseUsageTeeSpec(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

// TestUsageTeeBadRecordDoesNotWedge: one record that does not decode is
// refused and skipped; the cursor still moves past it.
func TestUsageTeeBadRecordDoesNotWedge(t *testing.T) {
	c := usageContract()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"usage":[{"consumer_id":"cu_lab000000001","classes":{"a":{},"b":{},"c":{},"d":{},"e":{},"f":{},"g":{},"h":{},"i":{},"j":{},"k":{},"l":{},"m":{},"n":{},"o":{},"p":{},"q":{}}}],"cursor":9,"generation":1}`)
	}))
	defer srv.Close()
	tee, _ := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: srv.URL + "/v1/usage/tee"})
	if _, err := tee.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if tee.cursor != 9 || tee.Stats().Refused != 1 {
		t.Fatalf("cursor %d refused %d", tee.cursor, tee.Stats().Refused)
	}
}

// teeRec is one listener record for consumer cu_lab000000001 on edge
// lab-edge-1; ch "" leaves it unstamped.
func teeRec(n int, ch string, epoch, cum int, start, end string) map[string]any {
	m := map[string]any{"consumer_id": "cu_lab000000001", "edge_id": "lab-edge-1", "bytes": 10, "packets": 1,
		"bytes_total": cum, "packets_total": n, "epoch": epoch,
		"record_id": fmt.Sprintf("lab-edge-1/cu_lab000000001/%d", n), "period_start": start, "period_end": end}
	if ch != "" {
		m["channel_id"] = ch
		chanTotalsFromLifetime(m)
	}
	return m
}

// chanTotalsFromLifetime gives a stamped record channel-local totals equal
// to its lifetime ones: the record's consumer has used no other channel and
// no free period in this epoch.
func chanTotalsFromLifetime(m map[string]any) {
	for _, k := range []string{"bytes_total", "packets_total", "txs_total", "ingress_bytes_total", "ingress_packets_total", "ingress_txs_total"} {
		v, ok := m[k]
		if !ok {
			v = 0
		}
		m["channel_"+k] = v
	}
	m["channel_series"] = 1
}

// fresh marks a tee record as the listener's first after a start, epoch
// change or reset.
func fresh(m map[string]any) map[string]any {
	m["fresh"] = true
	return m
}

func newTestTee(t *testing.T, recs ...map[string]any) (*UsageTee, *fakeTee) {
	t.Helper()
	ft := &fakeTee{token: "tk", recs: recs}
	srv := httptest.NewServer(ft)
	t.Cleanup(srv.Close)
	tee, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: usageContract()}, URL: srv.URL + "/v1/usage/tee", Token: "tk"})
	if err != nil {
		t.Fatal(err)
	}
	return tee, ft
}

func recIDs(rs []Reading) []string {
	var ids []string
	for _, r := range rs {
		ids = append(ids, r.RecordID)
	}
	return ids
}

// TestUsageTeeChannelFilter: only records stamped with the contract's
// channel count; unstamped and other-channel records are skipped, counted,
// and not refused.
func TestUsageTeeChannelFilter(t *testing.T) {
	ch := usageContract().ChannelID
	other := strings.Repeat("ab", 32)
	tee, _ := newTestTee(t,
		teeRec(1, ch, 1, 10, "2026-09-28T00:00:00Z", "2026-09-28T00:01:00Z"),
		teeRec(2, "", 1, 20, "2026-09-28T00:01:00Z", "2026-09-28T00:02:00Z"),
		teeRec(3, other, 1, 30, "2026-09-28T00:02:00Z", "2026-09-28T00:03:00Z"),
		teeRec(4, ch, 1, 40, "2026-09-28T00:03:00Z", "2026-09-28T00:04:00Z"),
	)
	got, err := tee.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if ids := recIDs(got); !reflect.DeepEqual(ids, []string{"lab-edge-1/cu_lab000000001/1", "lab-edge-1/cu_lab000000001/2",
		"lab-edge-1/cu_lab000000001/3", "lab-edge-1/cu_lab000000001/4"}) {
		t.Fatalf("readings %v", ids)
	}
	for i, r := range got {
		if off := i == 1 || i == 2; r.Off != off || (off && len(r.Leaves) != 0) {
			t.Fatalf("reading %d: off %v, %d leaves", i, r.Off, len(r.Leaves))
		}
	}
	if s := tee.Stats(); s.Unstamped != 1 || s.OtherChannel != 1 || s.Refused != 0 || s.Records != 4 {
		t.Fatalf("stats %+v", s)
	}
}

// TestUsageTeeAlignment: aligned full periods and an aligned partial
// period after an epoch change count; a partial with no epoch change, a
// misaligned end and a length mismatch are refused, alarming once per
// change.
func TestUsageTeeAlignment(t *testing.T) {
	c := usageContract()
	if c.Period() != time.Minute {
		t.Fatalf("fixture interval %s", c.Period())
	}
	ch := c.ChannelID
	tee, ft := newTestTee(t,
		fresh(teeRec(1, ch, 1, 10, "2026-09-28T00:00:20Z", "2026-09-28T00:01:00Z")), // partial, first of epoch 1
		teeRec(2, ch, 1, 20, "2026-09-28T00:01:00Z", "2026-09-28T00:02:00Z"),        // aligned full
		fresh(teeRec(3, ch, 2, 10, "2026-09-28T00:02:30Z", "2026-09-28T00:03:00Z")), // partial after epoch change
		teeRec(4, ch, 2, 20, "2026-09-28T00:03:00Z", "2026-09-28T00:04:00Z"),        // aligned full
	)
	got, err := tee.Poll(context.Background())
	if err != nil || len(got) != 4 || tee.Stats().PeriodMismatch != 0 {
		t.Fatalf("aligned: %v %v %+v", recIDs(got), err, tee.Stats())
	}
	add := func(r map[string]any) {
		ft.mu.Lock()
		ft.recs = append(ft.recs, r)
		ft.mu.Unlock()
	}
	// A partial period with no epoch change or reset is refused.
	add(teeRec(5, ch, 2, 30, "2026-09-28T00:04:30Z", "2026-09-28T00:05:00Z"))
	got, err = tee.Poll(context.Background())
	if !errors.Is(err, ErrTeePeriod) || !errors.Is(err, ErrTee) || !strings.Contains(err.Error(), "no meter epoch change") || len(got) != 0 {
		t.Fatalf("partial without epoch: %d %v", len(got), err)
	}
	// The same misalignment again: refused, no second alarm.
	add(teeRec(6, ch, 2, 40, "2026-09-28T00:05:30Z", "2026-09-28T00:06:00Z"))
	if got, err = tee.Poll(context.Background()); err != nil || len(got) != 0 || tee.Stats().PeriodMismatch != 2 {
		t.Fatalf("repeat: %d %v %+v", len(got), err, tee.Stats())
	}
	// A partial marked fresh after a counter reset (same epoch) counts.
	add(fresh(teeRec(7, ch, 2, 10, "2026-09-28T00:06:40Z", "2026-09-28T00:07:00Z")))
	if got, err = tee.Poll(context.Background()); err != nil || len(got) != 1 {
		t.Fatalf("partial after reset: %d %v", len(got), err)
	}
	// A misaligned start and end is refused and alarms.
	add(teeRec(8, ch, 2, 20, "2026-09-28T00:07:10Z", "2026-09-28T00:07:40Z"))
	if got, err = tee.Poll(context.Background()); !errors.Is(err, ErrTeePeriod) || !strings.Contains(err.Error(), "not aligned") || len(got) != 0 {
		t.Fatalf("misaligned end: %d %v", len(got), err)
	}
	// An aligned start and an unaligned end past one interval is a length
	// mismatch.
	add(teeRec(9, ch, 2, 30, "2026-09-28T00:08:00Z", "2026-09-28T00:09:30Z"))
	if got, err = tee.Poll(context.Background()); !errors.Is(err, ErrTeePeriod) || !strings.Contains(err.Error(), "1m30s") || len(got) != 0 {
		t.Fatalf("length mismatch: %d %v", len(got), err)
	}
	if s := tee.Stats(); s.PeriodMismatch != 4 || s.Refused != 4 {
		t.Fatalf("stats %+v", s)
	}
}

// TestUsageTeePeriodMatch: records on the contract interval count with no
// alarm.
func TestUsageTeePeriodMatch(t *testing.T) {
	c := usageContract()
	ft := &fakeTee{token: "tk"}
	ft.load(t)
	srv := httptest.NewServer(ft)
	defer srv.Close()
	tee, _ := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c, EdgeID: "lab-edge-cfg"}, URL: srv.URL + "/v1/usage/tee", Token: "tk"})
	got, err := tee.Poll(context.Background())
	if err != nil || len(got) == 0 || tee.Stats().PeriodMismatch != 0 {
		t.Fatalf("%d %v %+v", len(got), err, tee.Stats())
	}
}

// TestUsageTeeQuietPeriods: stamped traffic, then zero-byte heartbeats and
// a gap with no records, then traffic again: the quiet periods meter 0 and
// the resumed period meters its own bytes, never the cumulative.
func TestUsageTeeQuietPeriods(t *testing.T) {
	ch := usageContract().ChannelID
	rec := func(n, bytes, cum int, start, end string) map[string]any {
		r := teeRec(n, ch, 1, cum, start, end)
		r["bytes"] = bytes
		return r
	}
	tee, _ := newTestTee(t,
		rec(1, 100, 100, "2026-09-28T00:00:00Z", "2026-09-28T00:01:00Z"),
		rec(2, 200, 300, "2026-09-28T00:01:00Z", "2026-09-28T00:02:00Z"),
		rec(3, 0, 300, "2026-09-28T00:02:00Z", "2026-09-28T00:03:00Z"),
		rec(4, 0, 300, "2026-09-28T00:03:00Z", "2026-09-28T00:04:00Z"),
		// 00:04-00:06: linger over, no record at all.
		rec(5, 50, 350, "2026-09-28T00:06:00Z", "2026-09-28T00:07:00Z"),
	)
	rs, err := tee.Poll(context.Background())
	if err != nil || len(rs) != 5 {
		t.Fatalf("%d %v", len(rs), err)
	}
	m, err := New(Config{Contract: usageContract(), MaxAhead: 16})
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	for i, want := range []uint64{100, 200, 0, 0, 50} {
		if rs[i].Units != want {
			t.Fatalf("period %d reading units %d, want %d", i+1, rs[i].Units, want)
		}
		if _, err := m.Ingest(rs[i]); err != nil {
			t.Fatal(err)
		}
		sum := m.Units()["egress.bytes"]
		if sum-last != want {
			t.Fatalf("period %d metered %d, want %d", i+1, sum-last, want)
		}
		last = sum
	}
}

// TestUsageTeeFreshFlag: an unaligned-start partial counts only when the
// listener marks it fresh; bflow does not infer freshness.
func TestUsageTeeFreshFlag(t *testing.T) {
	ch := usageContract().ChannelID
	tee, _ := newTestTee(t, fresh(teeRec(1, ch, 1, 10, "2026-09-28T00:00:20Z", "2026-09-28T00:01:00Z")))
	if got, err := tee.Poll(context.Background()); err != nil || len(got) != 1 {
		t.Fatalf("fresh: %d %v", len(got), err)
	}
	tee, _ = newTestTee(t, teeRec(1, ch, 1, 10, "2026-09-28T00:00:20Z", "2026-09-28T00:01:00Z"))
	if got, err := tee.Poll(context.Background()); !errors.Is(err, ErrTeePeriod) || len(got) != 0 {
		t.Fatalf("not fresh: %d %v", len(got), err)
	}
}

// TestUsageTeeFinalPartial: a last record that starts aligned and ends at
// shutdown, short of the interval, counts.
func TestUsageTeeFinalPartial(t *testing.T) {
	ch := usageContract().ChannelID
	tee, _ := newTestTee(t,
		teeRec(1, ch, 1, 10, "2026-09-28T00:00:00Z", "2026-09-28T00:01:00Z"),
		teeRec(2, ch, 1, 20, "2026-09-28T00:01:00Z", "2026-09-28T00:01:25Z"),
		fresh(teeRec(3, ch, 2, 10, "2026-09-28T00:01:40Z", "2026-09-28T00:02:00Z")),
	)
	got, err := tee.Poll(context.Background())
	if err != nil || len(got) != 3 || tee.Stats().PeriodMismatch != 0 {
		t.Fatalf("%v %v %+v", recIDs(got), err, tee.Stats())
	}
}

// TestUsageTeeLateTickSplit: a record covering three whole periods (a late
// tick) is split evenly across them and meters its full volume once.
func TestUsageTeeLateTickSplit(t *testing.T) {
	ch := usageContract().ChannelID
	late := teeRec(2, ch, 1, 110, "2026-09-28T00:01:00Z", "2026-09-28T00:04:00Z")
	late["bytes"] = 100
	late["packets"] = 3
	late["packets_total"] = 4
	late["channel_packets_total"] = 4
	tee, _ := newTestTee(t,
		teeRec(1, ch, 1, 10, "2026-09-28T00:00:00Z", "2026-09-28T00:01:00Z"),
		late,
		teeRec(3, ch, 1, 120, "2026-09-28T00:04:00Z", "2026-09-28T00:05:00Z"),
	)
	rs, err := tee.Poll(context.Background())
	if err != nil || len(rs) != 5 || tee.Stats().Split != 1 {
		t.Fatalf("%v %v %+v", recIDs(rs), err, tee.Stats())
	}
	wantUnits := []uint64{10, 33, 33, 34, 10}
	wantCum := []uint64{10, 43, 76, 110, 120}
	for i, r := range rs {
		if r.Units != wantUnits[i] || r.UnitsCum != wantCum[i] {
			t.Fatalf("part %d: units %d cum %d", i, r.Units, r.UnitsCum)
		}
		if i > 0 && !r.PeriodStart.Equal(rs[i-1].PeriodEnd) {
			t.Fatalf("part %d does not follow", i)
		}
	}
	if rs[1].RecordID != "lab-edge-1/cu_lab000000001/2/0" {
		t.Fatalf("record id %s", rs[1].RecordID)
	}
	m, err := New(Config{Contract: usageContract(), MaxAhead: 16})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rs {
		if _, err := m.Ingest(r); err != nil {
			t.Fatal(err)
		}
	}
	if got := m.Units()["egress.bytes"]; got != 120 {
		t.Fatalf("metered %d, want 120", got)
	}
}

// TestUsageTeeChannelLocal: the listener's bytes_total runs over every
// period of its epoch, on the channel or off it, so the tee bills from the
// record's channel-local cumulative: only the channel's periods are billed,
// whatever is lost, refused, reordered or trimmed around them.
func TestUsageTeeChannelLocal(t *testing.T) {
	ch := usageContract().ChannelID
	other := strings.Repeat("ab", 32)
	at := func(i int) string { return fmt.Sprintf("2026-09-28T00:%02d:00Z", i) }
	// rec is record n for minute n-1..n: bytes delta, lifetime cum and, on a
	// stamped record, the channel-local cum (chn < 0: absent).
	rec := func(n int, c string, epoch, delta, cum, chn int) map[string]any {
		m := teeRec(n, c, epoch, cum, at(n-1), at(n))
		m["bytes"] = delta
		for _, k := range []string{"bytes", "packets", "txs", "ingress_bytes", "ingress_packets", "ingress_txs"} {
			delete(m, "channel_"+k+"_total")
		}
		if c != "" && chn >= 0 {
			m["channel_bytes_total"], m["channel_packets_total"], m["channel_txs_total"] = chn, n, 0
			m["channel_series"] = 1
		}
		return m
	}
	series := func(m map[string]any, n int) map[string]any { m["channel_series"] = n; return m }
	misaligned := rec(3, ch, 1, 10, 1020, 20)
	misaligned["period_start"] = "2026-09-28T00:02:30Z"
	cases := []struct {
		name  string
		polls [][]map[string]any // each poll reads its journal from the start with a fresh tee
		want  uint64
		stats func(TeeStats) bool
	}{
		{"channel, free, free, channel", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(2, "", 1, 1000, 1010, -1), rec(3, "", 1, 1000, 2010, -1), rec(4, ch, 1, 10, 2020, 20),
		}}, 20, func(s TeeStats) bool { return s.Unstamped == 2 }},
		{"channel A, channel B, channel A", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(2, other, 1, 1000, 1010, 1000), rec(3, ch, 1, 10, 1020, 20),
		}}, 20, func(s TeeStats) bool { return s.OtherChannel == 1 }},
		{"refused re-entry", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(2, "", 1, 1000, 1010, -1), misaligned, rec(4, ch, 1, 10, 1030, 30),
		}}, 30, func(s TeeStats) bool { return s.Unstamped == 1 && s.PeriodMismatch == 1 }},
		{"lost free record", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(3, ch, 1, 10, 1020, 20),
		}}, 20, func(s TeeStats) bool { return s.Unstamped == 0 }},
		{"free record out of order", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(3, ch, 1, 10, 1020, 20), rec(2, "", 1, 1000, 1010, -1),
		}}, 20, func(s TeeStats) bool { return s.Unstamped == 1 }},
		{"lost channel record heals", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(3, ch, 1, 10, 30, 30),
		}}, 30, func(s TeeStats) bool { return true }},
		{"aggregator trim after a restart", [][]map[string]any{
			{rec(1, ch, 1, 10, 10, 10)},
			{rec(2, "", 1, 1000, 1010, -1), rec(3, ch, 1, 10, 1020, 20)},
		}, 20, func(s TeeStats) bool { return s.Unstamped == 1 }},
		{"replay after a restart", [][]map[string]any{
			{rec(1, ch, 1, 10, 10, 10), rec(2, "", 1, 1000, 1010, -1)},
			{rec(1, ch, 1, 10, 10, 10), rec(2, "", 1, 1000, 1010, -1), rec(3, ch, 1, 10, 1020, 20)},
		}, 20, func(s TeeStats) bool { return s.Unstamped == 1 }},
		{"restart: new epoch", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(2, "", 1, 1000, 1010, -1), rec(3, ch, 2, 10, 1020, 10), rec(4, ch, 2, 10, 1030, 20),
		}}, 30, func(s TeeStats) bool { return s.Unstamped == 1 }},
		{"channel series restarts: a new mark", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(2, ch, 1, 10, 20, 20), series(rec(3, ch, 1, 25, 45, 25), 2), series(rec(4, ch, 1, 10, 55, 35), 2),
		}}, 55, func(s TeeStats) bool { return s.Refused == 0 }},
		{"no channel totals: refused", [][]map[string]any{{
			rec(1, ch, 1, 10, 10, 10), rec(2, ch, 1, 10, 20, -1), rec(3, ch, 1, 10, 30, 30),
		}}, 30, func(s TeeStats) bool { return s.NoChannelTotals == 1 && s.Refused == 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, err := New(Config{Contract: usageContract(), MaxAhead: 16})
			if err != nil {
				t.Fatal(err)
			}
			var s TeeStats
			for _, recs := range tc.polls {
				tee, _ := newTestTee(t, recs...)
				rs, _ := tee.Poll(context.Background())
				for _, r := range rs {
					_, _ = m.Ingest(r)
				}
				s = tee.Stats()
			}
			if got := m.Units()["egress.bytes"]; got != tc.want {
				t.Fatalf("metered %d, want %d (stats %+v)", got, tc.want, s)
			}
			if !tc.stats(s) {
				t.Fatalf("stats %+v", s)
			}
		})
	}
}

// TestUsageTeeChannelIngress: a record carrying ingress needs its
// channel-local ingress cumulatives when the contract meters ingress.
func TestUsageTeeChannelIngress(t *testing.T) {
	ch := usageContract().ChannelID
	r := teeRec(1, ch, 1, 10, "2026-09-28T00:00:00Z", "2026-09-28T00:01:00Z")
	r["ingress_bytes"], r["ingress_bytes_total"] = 5, 505
	delete(r, "channel_ingress_bytes_total")
	tee, _ := newTestTee(t, r)
	if rs, _ := tee.Poll(context.Background()); len(rs) != 0 || tee.Stats().NoChannelTotals != 1 {
		t.Fatalf("%v %+v", recIDs(rs), tee.Stats())
	}
	r["channel_ingress_bytes_total"] = 5
	tee, _ = newTestTee(t, r)
	rs, _ := tee.Poll(context.Background())
	if len(rs) != 1 {
		t.Fatalf("%+v", tee.Stats())
	}
	for _, s := range rs[0].Leaves {
		if u := s.Leaf.Units(); s.Leaf.Direction() == "ingress" && u[0].Cum != 5 {
			t.Fatalf("ingress cum %d", u[0].Cum)
		}
	}
}

// TestMeterOffChannel: an Off reading marks its subject for the period
// whose end it covers, never the period before it,
// a late one marks its own closed period, OffMarks repeats the window, and
// Adjust takes volume back from the open period or, for a closed one, from
// the channel-local cumulative at the next close, never more than the period
// added.
func TestMeterOffChannel(t *testing.T) {
	ch := usageContract().ChannelID
	at := func(i int) string { return fmt.Sprintf("2026-09-28T00:%02d:00Z", i) }
	tee, _ := newTestTee(t,
		teeRec(1, ch, 1, 10, at(0), at(1)),
		teeRec(2, "", 1, 1010, at(1), at(2)),
		teeRec(3, ch, 1, 20, at(2), at(3)),
		teeRec(4, ch, 1, 30, at(3), at(4)),
	)
	rs, err := tee.Poll(context.Background())
	if err != nil || len(rs) != 4 || !rs[1].Off {
		t.Fatalf("%v %v", recIDs(rs), err)
	}
	m, _ := New(Config{Contract: usageContract(), MaxAhead: 16})
	n1, _ := summary.PeriodOf(m.c, rs[0].PeriodEnd)
	sub := "cu_lab000000001"
	for _, r := range rs[:2] {
		if _, err := m.Ingest(r); err != nil {
			t.Fatal(err)
		}
	}
	// The free record of period n1+1 marks n1+1 only, not n1 (its start is
	// n1's end).
	if got := m.OffMarks(n1 + 1); len(got) != 1 || got[0] != (summary.OffMark{Period: n1 + 1, Subject: sub}) || !m.Reached(n1+1) {
		t.Fatalf("marks %v", got)
	}
	if got := m.OffMarks(n1); len(got) != 0 {
		t.Fatalf("period %d marked: %v", n1, got)
	}
	for _, r := range rs[2:] {
		if _, err := m.Ingest(r); err != nil {
			t.Fatal(err)
		}
	}
	// Close through n1+2; a late Off record for n1+2 still marks n1+2.
	for q := uint64(1); q <= n1+2; q++ {
		if _, err := m.Close(q); err != nil {
			t.Fatal(err)
		}
	}
	late := rs[1]
	late.RecordID, late.PeriodStart, late.PeriodEnd = "late", rs[2].PeriodStart, rs[2].PeriodEnd
	if _, err := m.Ingest(late); err != nil {
		t.Fatal(err)
	}
	want := []summary.OffMark{{Period: n1 + 1, Subject: sub}, {Period: n1 + 2, Subject: sub}}
	if got := m.OffMarks(n1 + 3); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks %v, want %v", got, want)
	}
	if got := m.OffMarks(n1 + 1 + summary.OffWindow); !reflect.DeepEqual(got, want[1:]) {
		t.Fatalf("window: %v", got)
	}
	keys := m.SubjectKeys(sub)
	var all string
	for _, k := range keys {
		if strings.Contains(k, `"all"`) && strings.Contains(k, "egress") {
			all = k
		}
	}
	if all == "" {
		t.Fatalf("keys %q", keys)
	}
	// n1+2 added 10 bytes; taking back more is refused, 10 is not.
	added := m.PeriodAdds(n1+2, all)
	if added == nil || added[0] != 10 {
		t.Fatalf("n1+2 added %v", added)
	}
	over := append([]uint64(nil), added...)
	over[0]++
	if err := m.Adjust(n1+2, all, over); err == nil {
		t.Fatal("adjust above what the period added")
	}
	if err := m.Adjust(n1+2, all, added); err != nil {
		t.Fatal(err)
	}
	// The open period n1+3 holds 10 bytes: take back 4 of them.
	open := m.PeriodAdds(n1+3, all)
	take := make([]uint64, len(open))
	take[0] = 4
	if err := m.Adjust(n1+3, all, take); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Close(n1 + 3); err != nil {
		t.Fatal(err)
	}
	if got := m.ClosedUnits()["egress.bytes"]; got != 10+0+0+6 {
		t.Fatalf("after adjust %d", got)
	}
	m.MarkApplied(n1+2, sub)
	if !m.Applied(n1+2, sub) || m.Applied(n1+1, sub) {
		t.Fatal("applied marks")
	}
}

// TestUsageTeeNoChannelTotalsAlarms: records stamped with this channel but
// without channel-local totals (the members shard-listener-1bsv 0.51.0
// computed and its shipper left off the wire; this is that wire's member
// set) are refused, and the poll says so once when it begins and again
// after readable records came between, not once per record.
func TestUsageTeeNoChannelTotalsAlarms(t *testing.T) {
	ch := usageContract().ChannelID
	at := func(n int) string { return time.Date(2026, 9, 28, 0, n, 0, 0, time.UTC).Format(time.RFC3339) }
	old := func(n int) map[string]any {
		return map[string]any{"consumer_id": "cu_lab000000001", "edge_id": "lab-edge-1", "customer_id": "cu",
			"bytes": 10, "packets": 1, "txs": 1, "bytes_total": 10 * n, "packets_total": n, "txs_total": n,
			"classes": map[string]any{"beef": map[string]any{"bytes": 10, "packets": 1, "txs": 1}}, "epoch": 1,
			"record_id": fmt.Sprintf("lab-edge-1/cu_lab000000001/%d", n), "period_start": at(n - 1), "period_end": at(n),
			"channel_id": ch}
	}
	tee, ft := newTestTee(t, old(1))
	add := func(r map[string]any) {
		ft.mu.Lock()
		ft.recs = append(ft.recs, r)
		ft.mu.Unlock()
	}
	got, err := tee.Poll(context.Background())
	if !errors.Is(err, ErrTeeChannelTotals) || !errors.Is(err, ErrTee) || len(got) != 0 || !strings.Contains(err.Error(), "channel_series") {
		t.Fatalf("first: %d %v", len(got), err)
	}
	add(old(2))
	if got, err = tee.Poll(context.Background()); err != nil || len(got) != 0 || tee.Stats().NoChannelTotals != 2 {
		t.Fatalf("repeat: %d %v %+v", len(got), err, tee.Stats())
	}
	add(teeRec(3, ch, 1, 30, at(2), at(3)))
	if got, err = tee.Poll(context.Background()); err != nil || len(got) != 1 {
		t.Fatalf("readable: %d %v", len(got), err)
	}
	add(old(4))
	if got, err = tee.Poll(context.Background()); !errors.Is(err, ErrTeeChannelTotals) || len(got) != 0 {
		t.Fatalf("again: %d %v", len(got), err)
	}
	// With a period alarm in the same poll, both are reported.
	add(old(5))
	add(teeRec(6, ch, 1, 60, "2026-09-28T00:05:10Z", "2026-09-28T00:05:40Z"))
	tee2, _ := newTestTee(t, old(5), teeRec(6, ch, 1, 60, "2026-09-28T00:05:10Z", "2026-09-28T00:05:40Z"))
	if _, err = tee2.Poll(context.Background()); !errors.Is(err, ErrTeeChannelTotals) || !errors.Is(err, ErrTeePeriod) {
		t.Fatalf("both: %v", err)
	}
}

// TestUsageTeeAlarmEnds: the newest record of a source decides its alarm,
// which also ends once a period has passed with no new refused record, two
// after a second one; one refused record every period, or every other, or as long as the record's own period, keeps
// it. A good source does not hide a bad one.
func TestUsageTeeAlarmEnds(t *testing.T) {
	ch := usageContract().ChannelID
	base := time.Date(2026, 9, 28, 1, 0, 0, 0, time.UTC)
	n := 0
	rec := func(edge string, late, span time.Duration) map[string]any {
		n++
		at := base.Add(time.Duration(n) * time.Hour).Add(late)
		m := teeRec(n, ch, 1, 10*n, at.Format(time.RFC3339), at.Add(span).Format(time.RFC3339))
		m["edge_id"] = edge
		return m
	}
	good := func(edge string) map[string]any { return rec(edge, 0, time.Minute) }
	bad := func(edge string) map[string]any { return rec(edge, 15*time.Second, time.Minute) }
	bare := func(edge string) map[string]any {
		m := good(edge)
		delete(m, "channel_bytes_total")
		return m
	}
	// broken does not decode: of this channel, of another's or consumer's, or
	// of nobody it says.
	broken := func(edge string, set map[string]any) map[string]any {
		m := good(edge)
		m["bytes"] = "10"
		for k, v := range set {
			m[k] = v
		}
		return m
	}
	for name, tc := range map[string]struct {
		first []map[string]any // in one read
		every []map[string]any // one each, gap apart, after it
		gap   time.Duration
		held  bool
	}{
		"old period, then good":     {first: []map[string]any{bad("a"), good("a"), good("a")}},
		"old totals, then good":     {first: []map[string]any{bare("a"), good("a")}},
		"good, then bad":            {first: []map[string]any{good("a"), bad("a")}, held: true},
		"another edge good":         {first: []map[string]any{bad("a"), good("b")}, held: true},
		"stray, then idle":          {first: []map[string]any{bad("a")}, every: []map[string]any{nil}, gap: 91 * time.Second},
		"stray, a period idle":      {first: []map[string]any{bare("a")}, every: []map[string]any{nil}, gap: time.Minute, held: true},
		"bad every period":          {first: []map[string]any{bad("a")}, every: []map[string]any{bad("a"), bad("a"), nil}, gap: time.Minute, held: true},
		"bad with a longer period":  {first: []map[string]any{rec("a", 15*time.Second, 5*time.Minute)}, every: []map[string]any{nil}, gap: 5 * time.Minute, held: true},
		"bad longer, two periods":   {first: []map[string]any{rec("a", 15*time.Second, 5*time.Minute)}, every: []map[string]any{nil, nil}, gap: 5 * time.Minute},
		"bad every other period":    {first: []map[string]any{bad("a")}, every: []map[string]any{nil, bad("a"), nil, nil}, gap: time.Minute, held: true},
		"bad twice, then idle":      {first: []map[string]any{bad("a")}, every: []map[string]any{bad("a"), nil, nil, nil}, gap: time.Minute},
		"broken":                    {first: []map[string]any{good("a"), broken("a", nil)}, held: true},
		"broken, then good":         {first: []map[string]any{broken("a", nil), good("a")}},
		"broken, another edge good": {first: []map[string]any{broken("a", nil), good("b")}, held: true},
		"broken ids":                {first: []map[string]any{broken("a", map[string]any{"channel_id": 7, "edge_id": 7})}, held: true},
		"broken ids, then good":     {first: []map[string]any{broken("a", map[string]any{"channel_id": 7, "edge_id": 7}), good("b")}},
		"broken, another consumer":  {first: []map[string]any{broken("a", map[string]any{"consumer_id": "cu_lab000000099"})}},
		"broken, another channel":   {first: []map[string]any{broken("a", map[string]any{"channel_id": "00"})}},
		"bad edge id":               {first: []map[string]any{good(strings.Repeat("e", 300))}, held: true},
		"bad three times apart": {first: []map[string]any{bad("a")},
			every: []map[string]any{nil, nil, bad("a"), nil, nil, bad("a"), nil, nil, nil, nil}, gap: time.Minute, held: true},
		"the clock set back a year": {first: []map[string]any{bad("a")}, every: []map[string]any{nil, nil}, gap: -365 * 24 * time.Hour, held: true},
	} {
		t.Run(name, func(t *testing.T) {
			ft := &fakeTee{token: "tk", recs: tc.first}
			srv := httptest.NewServer(ft)
			defer srv.Close()
			now := base
			tee, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: usageContract()}, URL: srv.URL + "/v1/usage/tee", Token: "tk",
				Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			_, err = tee.Poll(t.Context())
			for _, r := range tc.every {
				now = now.Add(tc.gap)
				if r != nil {
					ft.mu.Lock()
					ft.recs = append(ft.recs, r)
					ft.mu.Unlock()
				}
				_, _ = tee.Poll(t.Context())
			}
			if held := tee.Held(); (held != nil) != tc.held {
				t.Fatalf("held %v (first poll: %v)", held, err)
			}
			if tc.every == nil && (err != nil) != tc.held {
				t.Fatalf("poll: %v", err)
			}
		})
	}
}
