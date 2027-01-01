package enforce

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/summary"
)

var update = flag.Bool("update", false, "rewrite golden files")

var t0 = time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)

func terms(lapse, delinquency string) Terms {
	return Terms{LapseAction: lapse, DelinquencyAction: delinquency, Period: time.Minute, LookaheadPeriods: 1, MaxUnsettledPeriods: 3}
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time                { return c.t }
func (c *clock) add(d time.Duration) time.Time { c.t = c.t.Add(d); return c.t }

func newGate(c *clock, tm Terms, esc Escalator) *Gate {
	return newGateHold(c, tm, esc, false)
}

// newGateHold is newGate with GateConfig.HoldStop.
func newGateHold(c *clock, tm Terms, esc Escalator, hold bool) *Gate {
	return NewGate(GateConfig{
		Channel: strings.Repeat("ab", 32), Payer: keys.PubKeyHex(keys.LabKey("payer").PubKey()),
		Schema: contract.SchemaUsageV1, Subjects: []string{"cu_lab000000001"}, Terms: tm, Escalator: esc, Now: c.now, HoldStop: hold,
	})
}

func TestPredicate(t *testing.T) {
	cases := []struct {
		in   Inputs
		want bool
	}{
		{Inputs{BestSat: 100, OwedSat: 60, LookaheadSat: 40}, true},
		{Inputs{BestSat: 99, OwedSat: 60, LookaheadSat: 40}, false},
		{Inputs{BestSat: 0, OwedSat: 0, LookaheadSat: 0}, true},
		{Inputs{BestSat: ^uint64(0), OwedSat: ^uint64(0), LookaheadSat: 1}, false}, // overflow is never funded
	}
	for i, c := range cases {
		if got := Funded(c.in); got != c.want {
			t.Errorf("case %d: %v, want %v", i, got, c.want)
		}
	}
	tm := terms(contract.LapseThrottle, "suspend")
	if tm.CreditWindow() != time.Minute || tm.Lookahead(500) != 500 {
		t.Fatalf("credit window %v lookahead %d", tm.CreditWindow(), tm.Lookahead(500))
	}
	tm.LookaheadPeriods = 0
	if tm.CreditWindow() != time.Minute || tm.Lookahead(500) != 0 {
		t.Fatal("strict window: credit window is still one period, lookahead zero")
	}
}

func TestSpend(t *testing.T) {
	s := NewSpend(3)
	if s.Expected() != 0 {
		t.Fatal("empty")
	}
	s.Observe(100)
	if s.Expected() != 100 {
		t.Fatalf("first period: %d", s.Expected())
	}
	for _, c := range []uint64{250, 300, 320, 330} {
		s.Observe(c)
	}
	// Deltas over the last 3 periods: 50, 20, 10 (the 150 fell out).
	if s.Expected() != 50 {
		t.Fatalf("expected spend %d, want 50", s.Expected())
	}
}

func TestLapseThrottleAndResume(t *testing.T) {
	c := &clock{t0}
	g := newGate(c, terms(contract.LapseThrottle, "suspend"), nil)
	st := g.Evaluate(c.add(time.Second), Inputs{BestSat: 5000, OwedSat: 2000, LookaheadSat: 2000})
	if st.State != StateFunded || st.Action != ActionFunded {
		t.Fatalf("funded: %+v", st)
	}
	st = g.Evaluate(c.add(time.Second), Inputs{BestSat: 5000, OwedSat: 3500, LookaheadSat: 2000})
	if st.State != StateLapsed || st.Action != ActionThrottled || st.Reason != ReasonLapse {
		t.Fatalf("lapse: %+v", st)
	}
	// A verified commitment restores at once.
	st = g.Evaluate(c.add(time.Second), Inputs{BestSat: 9000, OwedSat: 3500, LookaheadSat: 2000})
	if st.State != StateFunded || st.Action != ActionFunded || st.LapseSince != "" {
		t.Fatalf("resume: %+v", st)
	}
}

func TestDropContractDrops(t *testing.T) {
	c := &clock{t0}
	g := newGate(c, terms(contract.LapseDrop, "suspend"), nil)
	st := g.Evaluate(c.add(time.Second), Inputs{BestSat: 1, OwedSat: 2})
	if st.State != StateLapsed || st.Action != ActionDropped {
		t.Fatalf("drop contract: %+v", st)
	}
}

func TestThrottleNeverEscalatesByItself(t *testing.T) {
	c := &clock{t0}
	g := newGate(c, terms(contract.LapseThrottle, "suspend"), nil)
	g.Evaluate(c.add(time.Second), Inputs{BestSat: 1, OwedSat: 2})
	for i := 0; i < 10; i++ {
		g.ControlSeen(c.add(30 * time.Second))
		st := g.Evaluate(c.t, Inputs{BestSat: 1, OwedSat: 2})
		if st.Action == ActionDropped {
			t.Fatalf("a throttle contract dropped without the durable path: %+v", st)
		}
	}
	// With no Escalator the durable path keeps the lapse action.
	if st := g.Status(); st.State != StateDelinquent || st.Action != ActionThrottled {
		t.Fatalf("no escalator: %+v", st)
	}
}

func TestDelinquencyThroughEscalator(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		delinquency string
		want        Action
	}{{"suspend", ActionDropped}, {"close", ActionDropped}, {"notify", ActionThrottled}} {
		c := &clock{t0}
		esc := &RecordEscalator{Path: filepath.Join(dir, tc.delinquency+".jsonl")}
		g := newGate(c, terms(contract.LapseThrottle, tc.delinquency), esc)
		in := Inputs{BestSat: 1, OwedSat: 2, Summaries: []string{strings.Repeat("0", 64)}}
		g.Evaluate(c.add(time.Second), in)
		// Two and a half periods in lapse: not yet.
		g.ControlSeen(c.add(150 * time.Second))
		if st := g.Tick(c.t); st.State != StateLapsed {
			t.Fatalf("%s: escalated early: %+v", tc.delinquency, st)
		}
		g.ControlSeen(c.add(31 * time.Second))
		st := g.Tick(c.t)
		if st.State != StateDelinquent || st.Action != tc.want || !st.Escalated {
			t.Fatalf("%s: %+v", tc.delinquency, st)
		}
		recs := esc.Records()
		if len(recs) != 1 || recs[0].Inputs.Summaries[0] != in.Summaries[0] {
			t.Fatalf("%s: records %+v", tc.delinquency, recs)
		}
		b, err := os.ReadFile(esc.Path)
		if err != nil || bytes.Count(b, []byte("\n")) != 1 {
			t.Fatalf("%s: record file %q %v", tc.delinquency, b, err)
		}
		// Escalation happens once; a commitment still restores.
		g.ControlSeen(c.add(time.Minute))
		g.Tick(c.t)
		if len(esc.Records()) != 1 {
			t.Fatal("escalated twice")
		}
		if st := g.Evaluate(c.t, Inputs{BestSat: 9, OwedSat: 2}); st.State != StateFunded {
			t.Fatalf("%s: resume from delinquent: %+v", tc.delinquency, st)
		}
	}
}

func TestFailFunctional(t *testing.T) {
	c := &clock{t0}
	g := newGate(c, terms(contract.LapseDrop, "suspend"), nil)
	g.Evaluate(c.add(time.Second), Inputs{BestSat: 5000, OwedSat: 1000, LookaheadSat: 1000})
	// The control input goes silent. Owed grows past the best commitment
	// (the payer may have paid; the agent cannot see it): the state holds.
	c.add(90 * time.Second)
	st := g.Evaluate(c.t, Inputs{BestSat: 5000, OwedSat: 9000, LookaheadSat: 1000})
	if !st.Stale || st.State != StateFunded || st.Action != ActionFunded {
		t.Fatalf("within the hold: %+v", st)
	}
	// Past stale-after plus one credit window: throttled, never dropped,
	// although this is a drop contract.
	st = g.Tick(c.add(time.Minute))
	if !st.Stale || st.Action != ActionThrottled || st.Reason != ReasonControlStale || st.State != StateFunded {
		t.Fatalf("after the hold: %+v", st)
	}
	for i := 0; i < 20; i++ {
		if st = g.Tick(c.add(time.Minute)); st.Action == ActionDropped || st.State == StateDelinquent {
			t.Fatalf("an outage alone dropped or escalated: %+v", st)
		}
	}
	// Control returns with a covering commitment: funded at once.
	g.ControlSeen(c.add(time.Second))
	st = g.Evaluate(c.t, Inputs{BestSat: 20000, OwedSat: 9000, LookaheadSat: 1000})
	if st.Stale || st.Action != ActionFunded {
		t.Fatalf("control back: %+v", st)
	}
	// A drop the payer caused before an outage is kept through it.
	g.Evaluate(c.add(time.Second), Inputs{BestSat: 1, OwedSat: 9000})
	st = g.Tick(c.add(10 * time.Minute))
	if st.Action != ActionDropped || !st.Stale {
		t.Fatalf("payer-caused drop during an outage: %+v", st)
	}
}

// TestStaleWindows: a contract's stale_windows N holds a stale control
// input for N credit windows, then throttles, and never drops or escalates
// for staleness alone.
func TestStaleWindows(t *testing.T) {
	for _, n := range []uint64{1, 2, 4} {
		c := &clock{t0}
		tm := terms(contract.LapseDrop, "suspend")
		tm.StaleWindows = n
		g := newGate(c, tm, nil)
		g.ControlSeen(c.add(time.Second))
		g.Evaluate(c.t, Inputs{BestSat: 5000, OwedSat: 1000})
		// Stale after one period of silence; held N credit windows (one
		// minute each) past that.
		hold := time.Minute + time.Duration(n)*time.Minute
		st := g.Tick(c.add(hold))
		if !st.Stale || st.Action != ActionFunded {
			t.Fatalf("N=%d: at the end of the hold: %+v", n, st)
		}
		st = g.Tick(c.add(time.Second))
		if st.Action != ActionThrottled || st.Reason != ReasonControlStale {
			t.Fatalf("N=%d: past the hold: %+v", n, st)
		}
		for i := 0; i < 20; i++ {
			if st = g.Tick(c.add(time.Minute)); st.Action == ActionDropped || st.State == StateDelinquent {
				t.Fatalf("N=%d: staleness dropped or escalated: %+v", n, st)
			}
		}
	}
}

func TestSnapshotRestoreAndClose(t *testing.T) {
	c := &clock{t0}
	g := newGate(c, terms(contract.LapseThrottle, "suspend"), nil)
	g.Evaluate(c.add(time.Second), Inputs{BestSat: 1, OwedSat: 2})
	snap := g.Snapshot()
	h := newGate(c, terms(contract.LapseThrottle, "suspend"), nil)
	if err := h.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if a, b := g.Status(), h.Status(); a.State != b.State || a.Action != b.Action || a.LapseSince != b.LapseSince {
		t.Fatalf("restore: %+v vs %+v", a, b)
	}
	if err := h.Restore(Snapshot{State: "maybe", Action: ActionFunded}); err == nil {
		t.Fatal("bad snapshot state accepted")
	}
	if st := h.Close(c.add(time.Second)); st.State != StateClosed || st.Action != ActionDropped {
		t.Fatalf("close: %+v", st)
	}
	if st := h.Evaluate(c.t, Inputs{BestSat: 100}); st.State != StateClosed {
		t.Fatal("a closed gate reopened")
	}
}

func boardFixture() (*Board, *clock) {
	c := &clock{t0}
	b := NewBoard(Throttle{BytesPerSecond: 125_000, PacketsPerSecond: 100}, c.now) // example rates
	g1 := newGate(c, terms(contract.LapseThrottle, "suspend"), nil)
	g1.Evaluate(c.t, Inputs{BestSat: 10, OwedSat: 5})
	b.Add(g1)
	pub := keys.PubKeyHex(keys.LabKey("publisher").PubKey())
	g2 := NewGate(GateConfig{
		Channel: strings.Repeat("cd", 32), Payer: keys.PubKeyHex(keys.LabKey("downstream network").PubKey()),
		Schema: contract.SchemaBgwV1, Subjects: []string{pub}, Terms: terms(contract.LapseThrottle, "suspend"), Now: c.now,
	})
	g2.Evaluate(c.t, Inputs{BestSat: 1, OwedSat: 5})
	b.Add(g2)
	return b, c
}

func TestFeedGolden(t *testing.T) {
	b, _ := boardFixture()
	doc, err := b.Feed().Encode()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("testdata", "feed-v1.json")
	if *update {
		if err := os.WriteFile(path, append(doc, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(append(doc, '\n'), want) {
		t.Fatalf("feed drifted from the golden:\n%s\n%s", doc, want)
	}
	f, err := DecodeFeed(bytes.TrimSpace(want))
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Publishers) != 1 || len(f.Subjects) != 1 || f.CreditWindowMS != 60_000 {
		t.Fatalf("feed %+v", f)
	}
	for _, e := range f.Publishers {
		if e.State != ActionThrottled {
			t.Fatalf("publisher %+v", e)
		}
	}
	// The feed is canonical JSON; a consumer's decoder refuses anything else.
	if _, err := DecodeFeed(append([]byte(" "), want...)); err == nil {
		t.Fatal("non-canonical feed accepted")
	}
}

func TestHandlerAndFile(t *testing.T) {
	b, _ := boardFixture()
	srv := httptest.NewServer(b.Handler())
	defer srv.Close()
	get := func(q string) (int, []byte) {
		resp, err := http.Get(srv.URL + "/v1/funded" + q)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, body
	}
	payer := keys.PubKeyHex(keys.LabKey("payer").PubKey())
	code, body := get("?payer=" + payer)
	var ps PayerStatus
	if code != 200 || json.Unmarshal(body, &ps) != nil || ps.Action != ActionFunded || len(ps.Channels) != 1 {
		t.Fatalf("payer: %d %s", code, body)
	}
	if code, _ := get("?payer=" + keys.PubKeyHex(keys.LabKey("stranger").PubKey())); code != 404 {
		t.Fatalf("unknown payer: %d", code)
	}
	// x >= p: the strict gate refuses before any lookup.
	if code, _ := get("?payer=02" + strings.Repeat("ff", 32)); code != 400 {
		t.Fatalf("non-canonical payer key: %d", code)
	}
	if code, body := get("?subject=cu_lab000000001"); code != 200 || !bytes.Contains(body, []byte(`"state":"funded"`)) {
		t.Fatalf("subject: %d %s", code, body)
	}
	if code, body := get(""); code != 200 || !bytes.Contains(body, []byte(`"v":1`)) {
		t.Fatalf("feed: %d %s", code, body)
	}
	resp, err := http.Post(srv.URL+"/v1/funded", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 405 {
		t.Fatalf("POST: %d", resp.StatusCode)
	}
	path := filepath.Join(t.TempDir(), "funded.json")
	if err := b.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	if _, err := DecodeFeed(raw); err != nil {
		t.Fatalf("exported file: %v", err)
	}
	if ents, _ := os.ReadDir(filepath.Dir(path)); len(ents) != 1 {
		t.Fatalf("temporary files left behind: %v", ents)
	}
}

// TestFeedSubjectOwnership: a second payer's channel naming a subject it
// does not own (funded, as every new gate starts) cannot lift the first
// payer's drop: across payers a subject takes the most restrictive state.
func TestFeedSubjectOwnership(t *testing.T) {
	c := &clock{t: t0}
	tm := terms(contract.LapseThrottle, "suspend")
	victim := newGate(c, tm, &RecordEscalator{})
	b := NewBoard(Throttle{}, c.now)
	b.Add(victim)
	victim.Evaluate(c.t, Inputs{OwedSat: 1000})
	for i := 0; i < 5; i++ {
		c.add(time.Minute)
		victim.ControlSeen(c.t)
		victim.Evaluate(c.t, Inputs{OwedSat: 1000})
	}
	if got := b.Feed().Subjects["cu_lab000000001"].State; got != ActionDropped {
		t.Fatalf("victim subject %s, want dropped", got)
	}
	other := NewGate(GateConfig{
		Channel: strings.Repeat("cd", 32), Payer: keys.PubKeyHex(keys.LabKey("mallory").PubKey()),
		Schema: contract.SchemaUsageV1, Subjects: []string{"cu_lab000000001"}, Terms: tm, Now: c.now,
	})
	b.Add(other)
	if got := b.Feed().Subjects["cu_lab000000001"].State; got != ActionDropped {
		t.Fatalf("another payer's unfunded channel lifted the drop to %s", got)
	}
}

// TestFeedRollover: a payer that closed its old channel and pays on a
// replacement reads funded, as payer and as subject; with every channel
// closed it reads closed.
func TestFeedRollover(t *testing.T) {
	c := &clock{t: t0}
	tm := terms(contract.LapseThrottle, "suspend")
	payer := keys.PubKeyHex(keys.LabKey("payer").PubKey())
	old := newGate(c, tm, nil)
	nw := NewGate(GateConfig{Channel: strings.Repeat("cd", 32), Payer: payer, Schema: contract.SchemaUsageV1,
		Subjects: []string{"cu_lab000000001"}, Terms: tm, Now: c.now})
	b := NewBoard(Throttle{}, c.now)
	b.Add(old)
	b.Add(nw)
	nw.Evaluate(c.t, Inputs{BestSat: 5000, OwedSat: 1000})
	old.Close(c.t)
	ps, err := b.Payer(payer)
	if err != nil {
		t.Fatal(err)
	}
	if ps.Action != ActionFunded || ps.Gate != StateFunded || len(ps.Channels) != 2 {
		t.Fatalf("after rollover: %+v", ps)
	}
	if got := b.Feed().Subjects["cu_lab000000001"].State; got != ActionFunded {
		t.Fatalf("subject after rollover %s", got)
	}
	nw.Close(c.t)
	if ps, _ = b.Payer(payer); ps.Action != ActionDropped || ps.Gate != StateClosed {
		t.Fatalf("all closed: %+v", ps)
	}
	if got := b.Feed().Subjects["cu_lab000000001"].State; got != ActionDropped {
		t.Fatalf("subject with every channel closed %s", got)
	}
}

// TestFeedChannelStates: each channel carries its own state, so a closed
// channel reads closed even while its payer pays on another; a closed
// channel is left out of the feed once the grace has passed.
func TestFeedChannelStates(t *testing.T) {
	c := &clock{t: t0}
	tm := terms(contract.LapseThrottle, "suspend")
	payer := keys.PubKeyHex(keys.LabKey("payer").PubKey())
	old := newGate(c, tm, nil)
	nw := NewGate(GateConfig{Channel: strings.Repeat("cd", 32), Payer: payer, Schema: contract.SchemaUsageV1,
		Subjects: []string{"cu_lab000000001"}, Terms: tm, Now: c.now})
	b := NewBoard(Throttle{}, c.now)
	b.SetClosedGrace(10 * time.Minute)
	b.Add(old)
	b.Add(nw)
	nw.Evaluate(c.t, Inputs{BestSat: 5000, OwedSat: 1000})
	old.Close(c.t)
	oldID := old.Config().Channel
	f := b.Feed()
	if f.Payers[payer].State != ActionFunded {
		t.Fatalf("payer %+v", f.Payers[payer])
	}
	if e := f.Channels[oldID]; e.State != ActionDropped || e.Gate != StateClosed || e.Payer != payer {
		t.Fatalf("closed channel %+v", e)
	}
	if e := f.Channels[nw.Config().Channel]; e.State != ActionFunded || e.Gate != StateFunded {
		t.Fatalf("open channel %+v", e)
	}
	if len(f.Payers[payer].Channels) != 2 {
		t.Fatalf("payer channels %v", f.Payers[payer].Channels)
	}
	doc, err := f.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeFeed(doc); err != nil {
		t.Fatal(err)
	}
	// Past the grace the closed channel is left out.
	c.add(10 * time.Minute)
	f = b.Feed()
	if _, ok := f.Channels[oldID]; ok {
		t.Fatal("a closed channel listed past the grace")
	}
	if ch := f.Payers[payer].Channels; len(ch) != 1 || ch[0] != nw.Config().Channel {
		t.Fatalf("payer channels past the grace %v", ch)
	}
	// Every channel closed and past the grace: the payer is listed with none.
	nw.Close(c.t)
	c.add(10 * time.Minute)
	f = b.Feed()
	if len(f.Channels) != 0 || f.Payers[payer].State != ActionDropped || len(f.Payers[payer].Channels) != 0 {
		t.Fatalf("all closed past the grace: %+v %+v", f.Channels, f.Payers[payer])
	}
	if doc, err = f.Encode(); err != nil || !bytes.Contains(doc, []byte(`"channels":[]`)) {
		t.Fatalf("encode %s %v", doc, err)
	}
}

// TestDecodeFeedChannelPayer: a channel's payer key passes the strict gate.
func TestDecodeFeedChannelPayer(t *testing.T) {
	doc := `{"channels":{"ab":{"gate":"funded","payer":"02zz","since":"2026-09-28T00:00:00Z","state":"funded"}},"credit_window_ms":0,"generated_at":"2026-09-28T00:00:00Z","payers":{},"publishers":{},"subjects":{},"throttle":{"bytes_per_second":0,"packets_per_second":0},"v":1}`
	if _, err := DecodeFeed([]byte(doc)); err == nil {
		t.Fatal("a bad channel payer key accepted")
	}
}

// TestFeedChannelSchema: a channel entry names its schema and subjects;
// DecodeFeed refuses a channel id, gate or state outside the vocabulary.
func TestFeedChannelSchema(t *testing.T) {
	b, _ := boardFixture()
	f := b.Feed()
	pub := keys.PubKeyHex(keys.LabKey("publisher").PubKey())
	e := f.Channels[strings.Repeat("cd", 32)]
	if e.Schema != contract.SchemaBgwV1 || len(e.Subjects) != 1 || e.Subjects[0] != pub {
		t.Fatalf("gateway-v1 channel %+v", e)
	}
	for id, e := range f.Channels {
		if id != strings.Repeat("cd", 32) && (e.Schema == "" || e.Schema == contract.SchemaBgwV1) {
			t.Fatalf("other channel %s %+v", id, e)
		}
	}
	doc, err := f.Encode()
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("cd", 32)
	for name, bad := range map[string]string{
		"channel id":    strings.Replace(string(doc), `"`+id+`":{"gate"`, `"`+id[:62]+`":{"gate"`, 1),
		"gate":          strings.Replace(string(doc), `"gate":"lapsed","interval_sec"`, `"gate":"open","interval_sec"`, 1),
		"interval_sec":  strings.Replace(string(doc), `"interval_sec":60,`, `"interval_sec":99999999999,`, 1),
		"state":         strings.Replace(string(doc), `"stale_windows":1,"state":"throttled","subjects"`, `"stale_windows":1,"state":"slow","subjects"`, 1),
		"stale_windows": strings.Replace(string(doc), `"stale_windows":1,"state":"throttled"`, `"stale_windows":5,"state":"throttled"`, 1),
	} {
		if bad == string(doc) {
			t.Fatalf("%s: nothing replaced", name)
		}
		if _, err := DecodeFeed([]byte(bad)); err == nil {
			t.Errorf("%s: a bad channel entry decoded", name)
		}
	}
}

// TestFeedIntervalSec: each channel entry carries its contract's
// settlement.interval_sec, and a feed without the member (an older writer)
// still decodes, read as 0.
func TestFeedIntervalSec(t *testing.T) {
	b, _ := boardFixture()
	c := summary.ExampleContractV4("interval", contract.SchemaUsageV1, []string{"cu_lab000000009"}, []string{contract.DirEgress})
	c.ChannelID = strings.Repeat("ef", 32)
	c.Settlement.IntervalSec = 300
	b.Add(NewGate(GateConfig{Channel: c.ChannelID, Payer: c.Parties.Payer.IdentityKey, Schema: c.Arrangement.LeafSchema,
		Subjects: c.Arrangement.Subjects, Terms: TermsOf(c)}))
	f := b.Feed()
	if f.Channels[c.ChannelID].IntervalSec != 300 || f.Channels[strings.Repeat("cd", 32)].IntervalSec != 60 {
		t.Fatalf("interval_sec: %+v", f.Channels)
	}
	doc, err := f.Encode()
	if err != nil {
		t.Fatal(err)
	}
	old := strings.ReplaceAll(string(doc), `"interval_sec":60,`, "")
	old = strings.ReplaceAll(old, `"interval_sec":300,`, "")
	back, err := DecodeFeed([]byte(old))
	if err != nil || back.Channels[c.ChannelID].IntervalSec != 0 {
		t.Fatalf("a feed without interval_sec: %v", err)
	}
}

// TestFeedStaleWindows: each channel entry carries its contract's
// stale_windows (1 for version 3), and a feed without the member (an older
// writer) still decodes, read as one window.
func TestFeedStaleWindows(t *testing.T) {
	b, _ := boardFixture()
	c := summary.ExampleContractV4("stale", contract.SchemaUsageV1, []string{"cu_lab000000009"}, []string{contract.DirEgress})
	c.ChannelID = strings.Repeat("ef", 32)
	c.Enforcement.StaleWindows, c.Enforcement.SettleBlocks = 3, 9
	c.Arrangement.Mode, c.Arrangement.Discipline = contract.ModeSovereign, contract.DisciplineNetSettle
	g := NewGate(GateConfig{Channel: c.ChannelID, Payer: c.Parties.Payer.IdentityKey, Schema: c.Arrangement.LeafSchema,
		Subjects: c.Arrangement.Subjects, Terms: TermsOf(c)})
	b.Add(g)
	f := b.Feed()
	if f.Channels[c.ChannelID].StaleWindows != 3 || f.Channels[strings.Repeat("cd", 32)].StaleWindows != 1 ||
		f.Channels[c.ChannelID].SettleBlocks != 9 || f.Channels[strings.Repeat("cd", 32)].SettleBlocks != 0 {
		t.Fatalf("stale windows: %+v", f.Channels)
	}
	doc, err := f.Encode()
	if err != nil {
		t.Fatal(err)
	}
	old := strings.ReplaceAll(string(doc), `"stale_windows":1,`, "")
	old = strings.ReplaceAll(old, `"stale_windows":3,`, "")
	old = strings.ReplaceAll(old, `"settle_blocks":9,`, "")
	back, err := DecodeFeed([]byte(old))
	if err != nil || back.Channels[c.ChannelID].StaleWindows != 0 {
		t.Fatalf("a feed without stale_windows: %v", err)
	}
}

// TestBoardHold: a held board serves 503 and writes no file until Ready.
func TestBoardHold(t *testing.T) {
	b, _ := boardFixture()
	b.Hold()
	srv := httptest.NewServer(b.Handler())
	defer srv.Close()
	get := func() int {
		resp, err := http.Get(srv.URL + "/v1/funded")
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if code := get(); code != http.StatusServiceUnavailable {
		t.Fatalf("held: %d", code)
	}
	path := filepath.Join(t.TempDir(), "feed.json")
	if err := b.WriteFile(path); !errors.Is(err, ErrNotReady) {
		t.Fatalf("held write: %v", err)
	}
	if _, err := os.Stat(path); err == nil {
		t.Fatal("a held board wrote its feed")
	}
	b.Ready()
	if code := get(); code != http.StatusOK {
		t.Fatalf("ready: %d", code)
	}
	if err := b.WriteFile(path); err != nil {
		t.Fatal(err)
	}
}

// TestClosedGraceDefault: a grace of zero takes the default (one hour), and
// ?payer= leaves out the closed channels the feed leaves out.
func TestClosedGraceDefault(t *testing.T) {
	c := &clock{t: t0}
	tm := terms(contract.LapseThrottle, "suspend")
	payer := keys.PubKeyHex(keys.LabKey("payer").PubKey())
	old := newGate(c, tm, nil)
	nw := NewGate(GateConfig{Channel: strings.Repeat("cd", 32), Payer: payer, Schema: contract.SchemaUsageV1,
		Subjects: []string{"cu_lab000000001"}, Terms: tm, Now: c.now})
	b := NewBoard(Throttle{}, c.now)
	b.SetClosedGrace(0)
	b.Add(old)
	b.Add(nw)
	old.Close(c.t)
	c.add(DefaultClosedGrace - time.Second)
	if _, ok := b.Feed().Channels[old.Config().Channel]; !ok {
		t.Fatal("closed channel left out within the default grace")
	}
	if ps, _ := b.Payer(payer); len(ps.Channels) != 2 {
		t.Fatalf("payer within the grace: %d channels", len(ps.Channels))
	}
	c.add(time.Second)
	if _, ok := b.Feed().Channels[old.Config().Channel]; ok {
		t.Fatal("closed channel listed past the default grace")
	}
	ps, err := b.Payer(payer)
	if err != nil || len(ps.Channels) != 1 || ps.Channels[0].Channel != nw.Config().Channel {
		t.Fatalf("payer past the grace: %+v %v", ps, err)
	}
}

// An escalated stop holds while the payer is quiet. Its spend
// estimate decays until owed plus lookahead falls under the best
// commitment it already had, and the gate stays stopped; only a commitment
// above the one held at the escalation lifts it. The floor survives a
// restore.
func TestStopHoldsUntilNewCommitment(t *testing.T) {
	for name, esc := range map[string]Escalator{"escalator": &RecordEscalator{}, "no escalator": nil} {
		t.Run(name, func(t *testing.T) {
			c := &clock{t0}
			g := newGateHold(c, terms(contract.LapseThrottle, "suspend"), esc, true)
			g.Evaluate(c.add(time.Second), Inputs{BestSat: 3750, OwedSat: 3505, LookaheadSat: 300})
			g.ControlSeen(c.add(181 * time.Second))
			// With an escalator the stop is the delinquency_action; with
			// none the gate still goes delinquent, keeping the lapse action.
			want := ActionDropped
			if esc == nil {
				want = ActionThrottled
			}
			if st := g.Tick(c.t); st.State != StateDelinquent || st.Action != want {
				t.Fatalf("not delinquent with %s: %+v", want, st)
			}
			// Quiet: the lookahead decays, the old commitment covers owed.
			for _, la := range []uint64{100, 27, 0} {
				if st := g.Evaluate(c.add(5*time.Second), Inputs{BestSat: 3750, OwedSat: 3608, LookaheadSat: la}); st.Action != want {
					t.Fatalf("lifted by decay (lookahead %d): %+v", la, st)
				}
			}
			snap := g.Snapshot()
			if snap.EscBest == nil || *snap.EscBest != 3750 {
				t.Fatalf("snapshot floor %v", snap.EscBest)
			}
			re := newGateHold(c, terms(contract.LapseThrottle, "suspend"), esc, true)
			if err := re.Restore(snap); err != nil {
				t.Fatal(err)
			}
			for _, gg := range []*Gate{g, re} {
				if st := gg.Evaluate(c.add(time.Second), Inputs{BestSat: 3750, OwedSat: 3608}); st.Action != want {
					t.Fatalf("lifted with no new commitment: %+v", st)
				}
				if st := gg.Evaluate(c.add(time.Second), Inputs{BestSat: 3751, OwedSat: 3608}); st.State != StateFunded {
					t.Fatalf("a new commitment did not lift: %+v", st)
				}
			}
		})
	}
}

// The snapshot saves the floor at the stop, not the best commitment seen
// later, so a restored gate lifts exactly where the live one does.
func TestStopFloorPersisted(t *testing.T) {
	c := &clock{t0}
	g := newGateHold(c, terms(contract.LapseThrottle, "suspend"), &RecordEscalator{}, true)
	g.Evaluate(c.add(time.Second), Inputs{BestSat: 3750, OwedSat: 3505, LookaheadSat: 300})
	g.ControlSeen(c.add(181 * time.Second))
	g.Tick(c.t)
	// A larger commitment that still does not cover owed: delinquent, and
	// the floor stays the one at the stop.
	if st := g.Evaluate(c.add(time.Second), Inputs{BestSat: 3800, OwedSat: 4000}); st.State != StateDelinquent {
		t.Fatalf("%+v", st)
	}
	snap := g.Snapshot()
	if snap.EscBest == nil || *snap.EscBest != 3750 {
		t.Fatalf("snapshot floor %v, want 3750", snap.EscBest)
	}
	re := newGateHold(c, terms(contract.LapseThrottle, "suspend"), &RecordEscalator{}, true)
	if err := re.Restore(snap); err != nil {
		t.Fatal(err)
	}
	// Owed falls back under 3800 (a refund of the meter): above the floor
	// at the stop, so both lift, as the live gate does.
	for _, gg := range []*Gate{g, re} {
		if st := gg.Evaluate(c.add(time.Second), Inputs{BestSat: 3800, OwedSat: 3600}); st.State != StateFunded {
			t.Fatalf("not lifted above the floor at the stop: %+v", st)
		}
	}
	// An older snapshot with no floor falls back to the best saved.
	snap.EscBest = nil
	old := newGateHold(c, terms(contract.LapseThrottle, "suspend"), &RecordEscalator{}, true)
	if err := old.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if st := old.Evaluate(c.add(time.Second), Inputs{BestSat: 3800, OwedSat: 3600}); st.State != StateDelinquent {
		t.Fatalf("an old snapshot lifted at its saved best: %+v", st)
	}
	// A gate never escalated saves no floor.
	if s := newGateHold(c, terms(contract.LapseThrottle, "suspend"), nil, true).Snapshot(); s.EscBest != nil {
		t.Fatalf("floor without an escalation: %v", *s.EscBest)
	}
}

// What is owed falls once late use is billed at a lower price, and the payer
// has nothing more to commit. A held stop lifts when its best covers that with
// the lookahead it had at the stop, and not for a smaller lookahead alone.
func TestStopLiftsWhenCovered(t *testing.T) {
	c := &clock{t0}
	newStop := func() *Gate {
		return newGateHold(c, terms(contract.LapseThrottle, "suspend"), &RecordEscalator{}, true)
	}
	g := newStop()
	g.Evaluate(c.add(time.Second), Inputs{BestSat: 3750, OwedSat: 4000, LookaheadSat: 300})
	g.ControlSeen(c.add(181 * time.Second))
	if st := g.Tick(c.t); st.State != StateDelinquent {
		t.Fatalf("not stopped: %+v", st)
	}
	snap := g.Snapshot()
	re, old := newStop(), newStop()
	if err := re.Restore(snap); err != nil {
		t.Fatal(err)
	}
	snap.EscLookahead = nil
	if err := old.Restore(snap); err != nil {
		t.Fatal(err)
	}
	for _, in := range []Inputs{{BestSat: 3750, OwedSat: 3451}, {BestSat: 3750, OwedSat: 3450, LookaheadSat: 301}} {
		for _, gg := range []*Gate{g, re, old} {
			if st := gg.Evaluate(c.add(time.Second), in); st.State != StateDelinquent {
				t.Fatalf("lifted at %+v: %+v", in, st)
			}
		}
	}
	in := Inputs{BestSat: 3750, OwedSat: 3450}
	for _, gg := range []*Gate{g, re} {
		if st := gg.Evaluate(c.add(time.Second), in); st.State != StateFunded {
			t.Fatalf("covered, not lifted: %+v", st)
		}
	}
	if st := old.Evaluate(c.add(time.Second), in); st.State != StateDelinquent {
		t.Fatalf("an old snapshot lifted with no new commitment: %+v", st)
	}
}

// A net-settle gate (no HoldStop) commits nothing ahead: it recovers when
// its overdue amount is settled, live and restored.
func TestNetSettleRecovers(t *testing.T) {
	c := &clock{t0}
	g := newGateHold(c, terms(contract.LapseThrottle, "suspend"), &RecordEscalator{}, false)
	g.Evaluate(c.add(time.Second), Inputs{OwedSat: 900})
	g.ControlSeen(c.add(181 * time.Second))
	if st := g.Tick(c.t); st.State != StateDelinquent || st.Action != ActionDropped {
		t.Fatalf("not stopped: %+v", st)
	}
	re := newGateHold(c, terms(contract.LapseThrottle, "suspend"), &RecordEscalator{}, false)
	if err := re.Restore(g.Snapshot()); err != nil {
		t.Fatal(err)
	}
	for _, gg := range []*Gate{g, re} {
		if st := gg.Evaluate(c.add(time.Second), Inputs{}); st.State != StateFunded {
			t.Fatalf("settled, not funded: %+v", st)
		}
	}
}
