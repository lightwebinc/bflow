package meter

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// testdata/flow5-tap.json is a byte copy of a document served by bgateway's
// site gateway link meter (bgateway internal/flowtap/flowtap.go, Tap.doc,
// at bgateway main 55f8812): a 60 s period, two directed links, two
// records, the second link quiet in the second period. Its epoch is unix
// nanoseconds, its periods unix aligned, and its leaves carry no period.
// The link ids were captured under the old link domain and prefix; only
// the prefix was edited to gw-. The meter treats a link id as opaque, so
// the hex is still a fair sample; a recapture needs that run's topic and keys.
const (
	flowLinkAB = "gw-ad29f426b3aefd1607214acbc982df50"
	flowLinkBA = "gw-2888ae515305e0e713b47bbcf6d623b8"
)

func flow5TapContract(link string) *contract.Contract {
	return summary.ExampleContract("flow5-tap", contract.SchemaFlow5V1, []string{link}, []string{contract.DirEgress})
}

func TestFlow5TapRecordedDoc(t *testing.T) {
	raw, err := os.ReadFile("testdata/flow5-tap.json")
	if err != nil {
		t.Fatal(err)
	}
	c := flow5TapContract(flowLinkAB)
	tap, err := NewBgwTapLines(bytes.NewReader(raw), BgwTapConfig{Contract: c})
	if err != nil {
		t.Fatal(err)
	}
	m := newMeter(t, c)
	if _, err := Pump(context.Background(), tap, m); err != nil {
		t.Fatal(err)
	}
	st := tap.Stats()
	if st.Records != 2 || st.LeavesRefused != 0 || st.LeavesOutside != 2 {
		t.Fatalf("tap stats %+v", st)
	}
	want := []struct{ delta, cum uint64 }{{150000, 150000}, {90000, 240000}}
	for p := uint64(1); p <= 2; p++ {
		ls, err := m.Close(p)
		if err != nil {
			t.Fatal(err)
		}
		if len(ls) != 1 {
			t.Fatalf("period %d: %d leaves", p, len(ls))
		}
		f := ls[0].(leaf.Flow5V1)
		if f.Link != flowLinkAB || f.BytesAB != want[p-1].delta || f.BytesABCumulative != want[p-1].cum {
			t.Fatalf("period %d: %+v", p, f)
		}
	}
}

// Over HTTP with the same bytes, a restart (a new epoch in unix ns) reads
// as a counter reset, and a contract of another schema is refused.
func TestFlow5TapHTTP(t *testing.T) {
	raw, err := os.ReadFile("testdata/flow5-tap.json")
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.TrimSpace(raw)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != TapPath {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("since") != "0" {
			_, _ = w.Write([]byte(`{"cursor":2,"epoch":1790553605000000000,"records":[],"v":1}`))
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	c := flow5TapContract(flowLinkBA)
	tap, err := NewBgwTapHTTP(BgwTapConfig{Contract: c, URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	m := newMeter(t, c)
	if n, err := Pump(context.Background(), tap, m); err != nil || n != 2 {
		t.Fatalf("pump: %d %v", n, err)
	}
	if n, err := Pump(context.Background(), tap, m); err != nil || n != 0 {
		t.Fatalf("re-read: %d %v", n, err)
	}
	ls, _ := m.Close(1)
	if len(ls) != 1 || ls[0].(leaf.Flow5V1).BytesAB != 2000 || ls[0].(leaf.Flow5V1).PacketsAB != 4 {
		t.Fatalf("period 1: %v", ls)
	}
	// The link was quiet in period 2: its heartbeat leaf has a zero delta.
	if ls, _ := m.Close(2); len(ls) != 1 || ls[0].(leaf.Flow5V1).BytesAB != 0 || ls[0].(leaf.Flow5V1).BytesABCumulative != 2000 {
		t.Fatalf("quiet period: %v", ls)
	}
	if _, err := NewBgwTapHTTP(BgwTapConfig{Contract: usageContract(), URL: srv.URL}); err == nil {
		t.Fatal("a tap on a usage-v1 contract")
	}
}

// A site gateway that restarts serves a new epoch with its counters from
// zero: the tap re-reads the new ring from its start, and the meter counts
// the new epoch's cumulative as fresh usage on top of the channel's.
func TestFlow5TapEpochChange(t *testing.T) {
	raw, err := os.ReadFile("testdata/flow5-tap.json")
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.TrimSpace(raw)
	const restarted = `{"cursor":1,"epoch":1790553725000000000,"records":[{"leaves":[{"bytes_ab":500,"bytes_ab_cumulative":500,` +
		`"bytes_ba":0,"bytes_ba_cumulative":0,"dport":0,"dst":"::","first_seen":1790553725,"last_seen":1790553725,` +
		`"link":"gw-2888ae515305e0e713b47bbcf6d623b8","packets_ab":1,"packets_ab_cumulative":1,"packets_ba":0,` +
		`"packets_ba_cumulative":0,"proto":0,"schema":"flow5-v1","sport":0,"src":"::"}],` +
		`"period_end":"2026-09-28T00:03:00Z","period_start":"2026-09-28T00:02:00Z","seq":1}],"v":1}`
	reads := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads++
		if reads == 1 {
			_, _ = w.Write(body)
			return
		}
		// Restarted: a new epoch, its cursor from one again.
		_, _ = w.Write([]byte(restarted))
	}))
	defer srv.Close()
	c := flow5TapContract(flowLinkBA)
	tap, err := NewBgwTapHTTP(BgwTapConfig{Contract: c, URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	m := newMeter(t, c)
	if n, err := Pump(context.Background(), tap, m); err != nil || n != 2 {
		t.Fatalf("first epoch: %d %v", n, err)
	}
	if n, err := Pump(context.Background(), tap, m); err != nil || n != 1 {
		t.Fatalf("new epoch: %d %v", n, err)
	}
	if st := tap.Stats(); st.EpochResets != 1 {
		t.Fatalf("tap stats %+v", st)
	}
	for p := uint64(1); p <= 2; p++ {
		if _, err := m.Close(p); err != nil {
			t.Fatal(err)
		}
	}
	ls, err := m.Close(3)
	if err != nil || len(ls) != 1 {
		t.Fatalf("period 3: %v %v", ls, err)
	}
	if f := ls[0].(leaf.Flow5V1); f.BytesAB != 500 || f.BytesABCumulative != 2500 {
		t.Fatalf("after the counter reset: %+v", f)
	}
}
