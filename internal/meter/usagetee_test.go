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

// TestUsageTeePeriodMismatch: a record whose period is not the contract's
// interval_sec is refused and alarms once per change; matching records
// still count.
func TestUsageTeePeriodMismatch(t *testing.T) {
	c := usageContract()
	if c.Period() != time.Minute {
		t.Fatalf("fixture interval %s", c.Period())
	}
	rec := func(n int, start, end string) map[string]any {
		return map[string]any{"consumer_id": "cu_lab000000001", "edge_id": "lab-edge-1", "bytes": 10, "packets": 1,
			"bytes_total": 10 * n, "packets_total": n, "epoch": 1,
			"record_id": fmt.Sprintf("lab-edge-1/cu_lab000000001/%d", n), "period_start": start, "period_end": end}
	}
	ft := &fakeTee{token: "tk", recs: []map[string]any{
		rec(1, "2026-09-28T00:00:00Z", "2026-09-28T00:01:00Z"), // matches
		rec(2, "2026-09-28T00:01:00Z", "2026-09-28T00:01:30Z"), // 30s
		rec(3, "2026-09-28T00:01:30Z", "2026-09-28T00:02:00Z"), // 30s
	}}
	srv := httptest.NewServer(ft)
	defer srv.Close()
	tee, err := NewUsageTee(UsageTeeConfig{UsageRecordConfig: UsageRecordConfig{Contract: c}, URL: srv.URL + "/v1/usage/tee", Token: "tk"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := tee.Poll(context.Background())
	if !errors.Is(err, ErrTeePeriod) || !errors.Is(err, ErrTee) || !strings.Contains(err.Error(), "30s") {
		t.Fatalf("mismatch not alarmed: %v", err)
	}
	if len(got) != 1 || got[0].RecordID != "lab-edge-1/cu_lab000000001/1" {
		t.Fatalf("readings %+v", got)
	}
	if s := tee.Stats(); s.Refused != 2 || s.PeriodMismatch != 2 || s.Records != 3 {
		t.Fatalf("stats %+v", s)
	}
	// The same mismatch again: refused, but no second alarm.
	ft.mu.Lock()
	ft.recs = append(ft.recs, rec(4, "2026-09-28T00:02:00Z", "2026-09-28T00:02:30Z"))
	ft.mu.Unlock()
	if got, err := tee.Poll(context.Background()); err != nil || len(got) != 0 || tee.Stats().PeriodMismatch != 3 {
		t.Fatalf("repeat: %d %v %+v", len(got), err, tee.Stats())
	}
	// A different mismatch alarms anew.
	ft.mu.Lock()
	ft.recs = append(ft.recs, rec(5, "2026-09-28T00:02:30Z", "2026-09-28T00:04:30Z"))
	ft.mu.Unlock()
	if _, err := tee.Poll(context.Background()); !errors.Is(err, ErrTeePeriod) || !strings.Contains(err.Error(), "2m0s") {
		t.Fatalf("changed mismatch: %v", err)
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
