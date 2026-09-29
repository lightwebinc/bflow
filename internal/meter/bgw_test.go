package meter

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

var update = flag.Bool("update", false, "rewrite golden files")

var (
	pubA    = keys.PubKeyHex(keys.LabKey("publisher-a").PubKey())
	pubB    = keys.PubKeyHex(keys.LabKey("publisher-b").PubKey())
	policyA = strings.Repeat("a1", 32)
	policyB = strings.Repeat("b2", 32)
)

func bgwContract() *contract.Contract {
	subj := []string{pubA}
	return summary.ExampleContract("bgw", contract.SchemaBgwV1, subj, []string{contract.DirEgress})
}

func tapLeaf(pub, policy, dst string, minute int, bytesCum, pktCum, batchCum, d uint64) string {
	s, e := fmt.Sprintf("2026-09-28T00:%02d:00Z", minute-1), fmt.Sprintf("2026-09-28T00:%02d:00Z", minute)
	l := leaf.BgwV1{
		Batches: min(d, batchCum), BatchesCumulative: batchCum, Bytes: min(d*100, bytesCum), BytesCumulative: bytesCum,
		DstClass: dst, Packets: min(d, pktCum), PacketsCumulative: pktCum, PeriodEnd: e, PeriodStart: s,
		Policy: policy, Publisher: pub, SchemaID: leaf.SchemaBgwV1, Topic: "tm_bgw_lab",
	}
	return string(l.Encode())
}

func tapRecord(seq uint64, minute int, leaves ...string) string {
	return fmt.Sprintf(`{"leaves":[%s],"period_end":"2026-09-28T00:%02d:00Z","period_start":"2026-09-28T00:%02d:00Z","seq":%d}`,
		strings.Join(leaves, ","), minute, minute-1, seq)
}

// The router's periods: a mid-period policy change in period 2 (leaves
// under two policy hashes), an unparsed batch, a publisher without a
// channel, and a leaf with an unknown member.
func routerRecords() []string {
	return []string{
		tapRecord(1, 1,
			tapLeaf(pubA, policyA, "ff3e::/16", 1, 5000, 50, 10, 10),
			tapLeaf(pubB, policyA, "ff3e::/16", 1, 999, 9, 9, 9)),
		tapRecord(2, 2,
			tapLeaf(pubA, policyA, "ff3e::/16", 2, 7000, 70, 14, 4),
			tapLeaf(pubA, policyB, "ff3e::/16", 2, 800, 8, 2, 2),
			tapLeaf(pubA, policyB, "unparsed", 2, 64, 1, 1, 1),
			strings.Replace(tapLeaf(pubA, policyB, "ipv4_unicast", 2, 1, 1, 1, 1), `{"batches"`, `{"a":1,"batches"`, 1)),
		tapRecord(4, 3, tapLeaf(pubA, policyA, "ff3e::/16", 3, 9000, 90, 18, 4)),
	}
}

type fakeRouter struct {
	mu      sync.Mutex
	epoch   uint64
	records []string // index i holds seq i+1 (gaps allowed by content)
	seqs    []uint64
	hits    int
}

func (f *fakeRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hits++
	if r.URL.Path != TapPath || r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
	var out []string
	cursor := since
	for i, s := range f.seqs {
		if s > since {
			out = append(out, f.records[i])
			cursor = s
		}
	}
	fmt.Fprintf(w, `{"cursor":%d,"epoch":%d,"records":[%s],"v":1}`, cursor, f.epoch, strings.Join(out, ","))
}

func TestBgwTapHTTP(t *testing.T) {
	c := bgwContract()
	fr := &fakeRouter{epoch: 1790553000, records: routerRecords(), seqs: []uint64{1, 2, 4}}
	srv := httptest.NewServer(fr) // binds 127.0.0.1
	defer srv.Close()
	tap, err := NewBgwTapHTTP(BgwTapConfig{Contract: c, URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	m := newMeter(t, c)
	if _, err := Pump(context.Background(), tap, m); err != nil {
		t.Fatal(err)
	}
	st := tap.Stats()
	if st.Gaps != 1 || st.LeavesOutside != 1 || st.LeavesRefused != 1 || st.Records != 3 {
		t.Fatalf("tap stats %+v", st)
	}
	// A second read with nothing new changes nothing.
	if n, err := Pump(context.Background(), tap, m); err != nil || n != 0 {
		t.Fatalf("re-read: %d %v", n, err)
	}
	got := map[string]leaf.BgwV1{}
	for p := uint64(1); p <= 3; p++ {
		ls, err := m.Close(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range ls {
			b := l.(leaf.BgwV1)
			got[fmt.Sprintf("%d/%s/%s", p, b.Policy[:2], b.DstClass)] = b
		}
	}
	if b := got["1/a1/ff3e::/16"]; b.BytesCumulative != 1000 || b.BatchesCumulative != 10 {
		// First sight of a key: the period delta, never the router's lifetime.
		t.Fatalf("period 1: %+v", b)
	}
	if b := got["2/a1/ff3e::/16"]; b.BytesCumulative != 3000 || b.Bytes != 2000 {
		t.Fatalf("period 2 policy A: %+v", b)
	}
	if b := got["2/b2/ff3e::/16"]; b.BytesCumulative != 200 {
		t.Fatalf("period 2 policy B: %+v", b)
	}
	if b := got["2/b2/unparsed"]; b.BatchesCumulative != 1 {
		t.Fatalf("unparsed batch: %+v", b)
	}
	if b := got["3/a1/ff3e::/16"]; b.BytesCumulative != 5000 {
		t.Fatalf("period 3 after a seq gap: %+v", b)
	}
	// The router restarts: a new epoch, the cursor restarts, nothing skipped.
	fr.mu.Lock()
	fr.epoch++
	fr.records = []string{tapRecord(1, 4, tapLeaf(pubA, policyA, "ff3e::/16", 4, 400, 4, 1, 4))}
	fr.seqs = []uint64{1}
	fr.mu.Unlock()
	if n, err := Pump(context.Background(), tap, m); err != nil || n != 1 {
		t.Fatalf("after restart: %d %v", n, err)
	}
	if tap.Stats().EpochResets != 1 {
		t.Fatalf("epoch reset not seen: %+v", tap.Stats())
	}
	ls, _ := m.Close(4)
	if len(ls) != 1 || ls[0].(leaf.BgwV1).BytesCumulative != 5400 {
		t.Fatalf("period 4 after the restart: %v", ls)
	}
}

func TestBgwTapLoopbackOnly(t *testing.T) {
	c := bgwContract()
	for _, u := range []string{
		"http://192.0.2.1:9700", "http://localhost:9700", "https://127.0.0.1:9700",
		"http://user@127.0.0.1:9700", "http://[2001:db8::1]:9700", "ftp://127.0.0.1/",
	} {
		if _, err := NewBgwTapHTTP(BgwTapConfig{Contract: c, URL: u}); !errors.Is(err, ErrTap) {
			t.Errorf("%s accepted", u)
		}
	}
	for _, u := range []string{"http://127.0.0.1:9700", "http://[::1]:9700"} {
		if _, err := NewBgwTapHTTP(BgwTapConfig{Contract: c, URL: u}); err != nil {
			t.Errorf("%s refused: %v", u, err)
		}
	}
	if _, err := NewBgwTapHTTP(BgwTapConfig{Contract: usageContract(), URL: "http://127.0.0.1:1"}); err == nil {
		t.Error("a tap on a usage-v1 contract")
	}
}

func TestBgwTapRecordedFile(t *testing.T) {
	c := bgwContract()
	path := "testdata/bgw-tap.jsonl"
	doc := fmt.Sprintf(`{"cursor":2,"epoch":1790553000,"records":[%s,%s],"v":1}`+"\n", routerRecords()[0], routerRecords()[1])
	if *update {
		if err := os.WriteFile(path, []byte(doc), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, []byte(doc)) {
		t.Fatalf("tap golden differs (run with -update and review)")
	}
	tap, err := NewBgwTapLines(bytes.NewReader(raw), BgwTapConfig{Contract: c})
	if err != nil {
		t.Fatal(err)
	}
	m := newMeter(t, c)
	if _, err := Pump(context.Background(), tap, m); err != nil {
		t.Fatal(err)
	}
	if _, err := Pump(context.Background(), tap, m); !errors.Is(err, io.EOF) {
		t.Fatalf("want EOF, got %v", err)
	}
	ls, _ := m.Close(1)
	if len(ls) != 1 {
		t.Fatalf("period 1 leaves %d", len(ls))
	}
}

func TestTapDecodeGuards(t *testing.T) {
	recs := strings.TrimSuffix(strings.Repeat(`{"leaves":[]},`, MaxTapRecords+1), ",")
	if _, err := DecodeTapResponse([]byte(`{"records":[` + recs + `]}`)); !errors.Is(err, ErrTap) {
		t.Error("too many records accepted")
	}
	lv := strings.TrimSuffix(strings.Repeat(`{},`, MaxTapLeaves+1), ",")
	if _, err := DecodeTapResponse([]byte(`{"records":[{"leaves":[` + lv + `]}]}`)); !errors.Is(err, ErrTap) {
		t.Error("too many leaves accepted")
	}
	if _, err := DecodeTapResponse([]byte(`{"records":[],"v":2}`)); !errors.Is(err, ErrTap) {
		t.Error("format v 2 accepted")
	}
	if _, err := DecodeTapResponse(make([]byte, MaxTapBytes+1)); !errors.Is(err, canon.ErrTooLarge) {
		t.Error("oversized tap response accepted")
	}
	if _, err := DecodeTapResponse([]byte(`{"records":[],"cursor":1.5}`)); err == nil {
		t.Error("float accepted")
	}
}

// TestTapDecodeCaseFold: "Leaves" and "Records" fold onto the bounded
// members in encoding/json, so they are refused before decoding.
func TestTapDecodeCaseFold(t *testing.T) {
	lv := strings.TrimSuffix(strings.Repeat(`{},`, MaxTapLeaves+1), ",")
	if _, err := DecodeTapResponse([]byte(`{"records":[{"Leaves":[` + lv + `]}]}`)); !errors.Is(err, ErrTap) {
		t.Errorf("Leaves bypassed the leaf bound: %v", err)
	}
	if _, err := DecodeTapResponse([]byte(`{"records":[],"RECORDS":[{"leaves":[]}]}`)); !errors.Is(err, ErrTap) {
		t.Errorf("RECORDS accepted: %v", err)
	}
}
