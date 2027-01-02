package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// rig is a lab chain and a host config for one daemon: station x with a
// net-settle peer p (its payer half's lane at addr) and a prepay customer.
type rig struct {
	t      *testing.T
	dir    string
	chain  string
	cfg    Config
	cpath  string
	stPath string
	from   time.Time // the link contracts' effective_from
}

// window starts c at from, a minute boundary near now, for a day: a
// contract window long past would have each station close and sign every
// period since (43,200 of them for the 30-day example), minutes under -race.
func window(c *contract.Contract, from time.Time) {
	c.EffectiveFrom, c.ExpiresAt = from.Format(time.RFC3339), from.Add(24*time.Hour).Format(time.RFC3339)
}

func newRig(t *testing.T) *rig {
	t.Helper()
	chain, err := labchain.New(labchain.Options{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(station.LabChainHandler(chain))
	t.Cleanup(ts.Close)
	r := &rig{t: t, dir: t.TempDir(), chain: strings.TrimPrefix(ts.URL, "http://")}
	self, peer := keys.LabDeriver("bflow-station x"), keys.LabDeriver("bflow-station p")
	c := summary.ExampleContractV4("bflow-station test", contract.SchemaFlow5V1, []string{"link-x-p"}, []string{contract.DirEgress})
	r.from = time.Now().UTC().Truncate(time.Minute)
	window(c, r.from)
	c.Arrangement.Discipline = contract.DisciplineNetSettle
	c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(self.IdentityKey()), Role: "station"}
	c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(peer.IdentityKey()), Role: "station"}
	cb, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	r.cpath = filepath.Join(r.dir, "x-p.contract.json")
	if err := os.WriteFile(r.cpath, cb, 0o600); err != nil {
		t.Fatal(err)
	}
	r.stPath = filepath.Join(r.dir, "x-p.json")
	r.cfg = Config{
		LabKey: "bflow-station x", Chain: r.chain, Listen: "127.0.0.1:0",
		StateDir: filepath.Join(r.dir, "state"), Step: "5ms", LabMine: true,
		Neighbors: []Neighbor{
			{Name: "p", Key: keys.PubKeyHex(peer.IdentityKey()), Relation: station.RelationPeer,
				Pays: &Pays{Contract: r.cpath, State: r.stPath, Addr: "127.0.0.1:1"}},
			{Name: "c", Key: keys.PubKeyHex(keys.LabDeriver("bflow-station c").IdentityKey()), Relation: station.RelationCustomer},
		},
	}
	return r
}

// write writes cfg as a host config file.
func (r *rig) write(name string, cfg Config) string {
	r.t.Helper()
	b, _ := json.Marshal(cfg)
	path := filepath.Join(r.dir, name)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		r.t.Fatal(err)
	}
	return path
}

// daemon is a running bflow-station.
type daemon struct {
	t      *testing.T
	log    syncBuf
	done   chan int
	cancel context.CancelFunc
}

func start(t *testing.T, path string) *daemon {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	d := &daemon{t: t, done: make(chan int, 1), cancel: cancel}
	go func() { d.done <- run(ctx, path, "", &d.log) }()
	return d
}

// waitFor returns once the log holds want (no wall-clock bound: the run's
// own deadline is the limit); an exit first fails the test.
func (d *daemon) waitFor(want string) {
	d.t.Helper()
	for !strings.Contains(d.log.String(), want) {
		select {
		case code := <-d.done:
			d.t.Fatalf("exited %d waiting for %q: %s", code, want, d.log.String())
		default:
		}
		time.Sleep(time.Millisecond)
	}
}

// stop cancels the daemon and requires exit 0.
func (d *daemon) stop() {
	d.t.Helper()
	d.cancel()
	if code := <-d.done; code != 0 {
		d.t.Fatalf("exit %d: %s", code, d.log.String())
	}
	if !strings.Contains(d.log.String(), "stopped") {
		d.t.Fatalf("log: %s", d.log.String())
	}
}

// TestStationStartsAndStops starts bflow-station on a temp config with one
// net-settle neighbor (unreachable: its connect error is logged) and one
// prepay customer, and stops it with its context: exit 0. Run again, it
// resumes the same channel and proposes nothing new.
func TestStationStartsAndStops(t *testing.T) {
	r := newRig(t)
	path := r.write("host.json", r.cfg)
	d := start(t, path)
	d.waitFor("neighbor p: connect")
	d.waitFor("no open net channel to this station") // the last step error, logged as it changes
	d.stop()
	if !strings.Contains(d.log.String(), "listening on 127.0.0.1:") {
		t.Fatalf("log: %s", d.log.String())
	}
	i := strings.Index(d.log.String(), "proposing channel ")
	if i < 0 {
		t.Fatalf("no proposal: %s", d.log.String())
	}
	id := d.log.String()[i+len("proposing channel ") : i+len("proposing channel ")+64]
	if _, err := os.Stat(r.stPath); err != nil {
		t.Fatalf("the payer half's state file: %v", err)
	}
	again := start(t, path)
	again.waitFor("neighbor p: connect")
	again.stop()
	if !strings.Contains(again.log.String(), "resumed channel "+id) || strings.Contains(again.log.String(), "proposing") {
		t.Fatalf("restart: %s", again.log.String())
	}
}

// TestStationLocksPayerHalf: while a daemon runs, a second daemon (its own
// state directory, the same pays.state) is refused, and so is the lock
// bflow-payer and bflow-claim take on that file.
func TestStationLocksPayerHalf(t *testing.T) {
	r := newRig(t)
	d := start(t, r.write("host.json", r.cfg))
	d.waitFor("listening on")
	other := r.cfg
	other.StateDir = filepath.Join(r.dir, "state2")
	var log syncBuf
	if code := run(context.Background(), r.write("host2.json", other), "", &log); code != 2 || !strings.Contains(log.String(), "in use") {
		t.Fatalf("second daemon: exit %d: %s", code, log.String())
	}
	if _, err := station.LockState(r.stPath); !errors.Is(err, station.ErrLocked) {
		t.Fatalf("bflow-payer's lock: %v", err)
	}
	// bflow-payee -state-dir=<state_dir>/payee takes this lock first.
	if _, err := station.LockStateDir(filepath.Join(r.cfg.StateDir, "payee")); !errors.Is(err, station.ErrLocked) {
		t.Fatalf("bflow-payee's lock on the payee directory: %v", err)
	}
	d.stop()
	release, err := station.LockState(r.stPath)
	if err != nil {
		t.Fatalf("after the daemon stopped: %v", err)
	}
	release()
}

// TestStationPaysStateRefusals: a pays.state inside the payee channels'
// directory exits 2; one whose stat fails for any reason but not existing
// exits 1, proposing nothing.
func TestStationPaysStateRefusals(t *testing.T) {
	r := newRig(t)
	in := r.cfg
	in.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	pays := *in.Neighbors[0].Pays
	pays.State = filepath.Join(in.StateDir, "payee", "x-p.json")
	in.Neighbors[0].Pays = &pays
	var log syncBuf
	if code := run(context.Background(), r.write("in.json", in), "", &log); code != 2 || !strings.Contains(log.String(), "inside") {
		t.Fatalf("inside payee: exit %d: %s", code, log.String())
	}
	loop := filepath.Join(r.dir, "loop.json")
	if err := os.Symlink(loop, loop); err != nil {
		t.Fatal(err)
	}
	bad := r.cfg
	bad.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	p2 := *bad.Neighbors[0].Pays
	p2.State = loop
	bad.Neighbors[0].Pays = &p2
	log = syncBuf{}
	if code := run(context.Background(), r.write("loop-host.json", bad), "", &log); code != 1 || strings.Contains(log.String(), "proposing") {
		t.Fatalf("stat error: exit %d: %s", code, log.String())
	}
}

// editState rewrites a payer state file: closed sets the channel closed;
// open sets one period on its net ledger not final (an await period), as
// a closed channel can still hold one, and !open empties the ledger.
func editState(t *testing.T, path string, closed, open bool) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	snap := m["snap"].(map[string]any)
	if closed {
		snap["closed"] = true
	}
	if !open {
		delete(snap, "net")
	} else {
		snap["net"] = map[string]any{"1": map[string]any{"period": 1, "payer": "b", "state": "await", "doc": "", "root": ""}}
	}
	b, _ = json.Marshal(m)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestStationChangeGuards: changing a neighbor's channel. With the old
// state file beside a new pays.state still holding a period not final,
// the daemon refuses to start (exit 2, nothing proposed); once the old
// ledger is final, the new half is proposed. A pays.state that is a
// symbolic link to the old file is that file: a daemon resuming the old
// channel through it starts.
func TestStationChangeGuards(t *testing.T) {
	r := newRig(t)
	d := start(t, r.write("host.json", r.cfg))
	d.waitFor("neighbor p: connect")
	d.stop()
	change := r.cfg
	change.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	pays := *change.Neighbors[0].Pays
	pays.State = filepath.Join(r.dir, "x-p-2.json")
	change.Neighbors[0].Pays = &pays
	editState(t, r.stPath, true, true)
	var log syncBuf
	if code := run(context.Background(), r.write("change.json", change), "", &log); code != 2 || !strings.Contains(log.String(), "wait until that channel settles") || strings.Contains(log.String(), "proposing") {
		t.Fatalf("old channel not final: exit %d: %s", code, log.String())
	}
	if _, err := os.Stat(pays.State); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a new state file was written: %v", err)
	}
	link := filepath.Join(r.dir, "alias.json")
	if err := os.Symlink(r.stPath, link); err != nil {
		t.Fatal(err)
	}
	viaLink := r.cfg
	viaLink.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	lp := *viaLink.Neighbors[0].Pays
	lp.State = link
	viaLink.Neighbors[0].Pays = &lp
	resume := start(t, r.write("via-link.json", viaLink))
	resume.waitFor("resumed channel")
	resume.stop()
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	editState(t, r.stPath, true, false)
	ok := start(t, r.write("change.json", change))
	ok.waitFor("proposing channel")
	ok.stop()
}

// TestStationInsideSymlink: a pays.state that reaches the payee channels'
// directory through a symbolic link is refused.
func TestStationInsideSymlink(t *testing.T) {
	r := newRig(t)
	payee := filepath.Join(r.cfg.StateDir, "payee")
	if err := os.MkdirAll(payee, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(r.dir, "alias")
	if err := os.Symlink(payee, link); err != nil {
		t.Fatal(err)
	}
	cfg := r.cfg
	cfg.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	pays := *cfg.Neighbors[0].Pays
	pays.State = filepath.Join(link, "x-p.json")
	cfg.Neighbors[0].Pays = &pays
	var log syncBuf
	if code := run(context.Background(), r.write("alias.json", cfg), "", &log); code != 2 || !strings.Contains(log.String(), "inside") {
		t.Fatalf("exit %d: %s", code, log.String())
	}
}

// TestStationRedials: the neighbor's station accepts the lane, then stops;
// the daemon closes the finished link and dials again.
func TestStationRedials(t *testing.T) {
	r := newRig(t)
	client, err := labchain.NewClient(r.chain)
	if err != nil {
		t.Fatal(err)
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	peer, err := station.NewHost(context.Background(), station.HostConfig{
		Payee:     station.Config{Deriver: keys.LabDeriver("bflow-station p"), Schedules: map[string]*summary.Schedule{ref: ex}, Chain: client},
		Neighbors: []station.Neighbor{{Name: "x", Key: keys.LabDeriver("bflow-station x").IdentityKey(), Relation: station.RelationPeer}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.Server().Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	cfg := r.cfg
	cfg.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	pays := *cfg.Neighbors[0].Pays
	pays.Addr = peer.Server().Addr()
	cfg.Neighbors[0].Pays = &pays
	d := start(t, r.write("host.json", cfg))
	d.waitFor("neighbor p: connected to")
	peer.Close()
	d.waitFor("neighbor p: lane closed, redialing")
	d.waitFor("neighbor p: connect: ")
	d.stop()
}

// TestStationConfigRefused: a missing or incomplete config exits 2.
func TestStationConfigRefused(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.json")
	_ = os.WriteFile(bad, []byte(`{"chain":"127.0.0.1:1","listen":"127.0.0.1:0"}`), 0o600)
	unknown := filepath.Join(dir, "unknown.json")
	_ = os.WriteFile(unknown, []byte(`{"chian":"x"}`), 0o600)
	for _, p := range []string{"", filepath.Join(dir, "none.json"), bad, unknown} {
		var log syncBuf
		if code := run(context.Background(), p, "", &log); code != 2 {
			t.Fatalf("%q: exit %d", p, code)
		}
	}
}

// TestStationOldPayerOpen: an old payer file to the neighbor that is not
// closed is refused even with nothing pending on its ledger.
func TestStationOldPayerOpen(t *testing.T) {
	r := newRig(t)
	d := start(t, r.write("host.json", r.cfg))
	d.waitFor("neighbor p: connect")
	d.stop()
	change := r.cfg
	change.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	pays := *change.Neighbors[0].Pays
	pays.State = filepath.Join(r.dir, "x-p-2.json")
	change.Neighbors[0].Pays = &pays
	editState(t, r.stPath, false, false)
	var log syncBuf
	if code := run(context.Background(), r.write("change.json", change), "", &log); code != 2 || !strings.Contains(log.String(), "is not closed") {
		t.Fatalf("old channel open: exit %d: %s", code, log.String())
	}
}

// TestStationClosesBoundPaid: a crash left the old link's paid half open
// after its payer half closed with every period final; the daemon started
// on a new pays.state closes that paid half.
func TestStationClosesBoundPaid(t *testing.T) {
	r := newRig(t)
	x := start(t, r.write("host.json", r.cfg))
	x.waitFor("listening on ")
	l := x.log.String()
	i := strings.Index(l, "listening on ") + len("listening on ")
	addr := l[i : i+strings.Index(l[i:], ",")]
	// P pays X on the mirror contract, from its own daemon.
	self, peer := keys.LabDeriver("bflow-station p"), keys.LabDeriver("bflow-station x")
	c := summary.ExampleContractV4("bflow-station test", contract.SchemaFlow5V1, []string{"link-p-x"}, []string{contract.DirEgress})
	window(c, r.from)
	c.Arrangement.Discipline = contract.DisciplineNetSettle
	c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(self.IdentityKey()), Role: "station"}
	c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(peer.IdentityKey()), Role: "station"}
	cb, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	pdir := filepath.Join(r.dir, "p")
	if err := os.MkdirAll(pdir, 0o700); err != nil {
		t.Fatal(err)
	}
	cpath := filepath.Join(pdir, "p-x.contract.json")
	if err := os.WriteFile(cpath, cb, 0o600); err != nil {
		t.Fatal(err)
	}
	pc := Config{
		LabKey: "bflow-station p", Chain: r.chain, Listen: "127.0.0.1:0",
		StateDir: filepath.Join(pdir, "state"), Step: "5ms", LabMine: true,
		Neighbors: []Neighbor{{Name: "x", Key: keys.PubKeyHex(peer.IdentityKey()), Relation: station.RelationPeer,
			Pays: &Pays{Contract: cpath, State: filepath.Join(pdir, "p-x.json"), Addr: addr}}},
	}
	p := start(t, r.write("p.json", pc))
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		ns, err := station.StateNet(r.stPath)
		if err == nil && ns.NetPaid != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the link never paired: %v\n%s", err, x.log.String())
		}
	}
	p.stop()
	x.stop()
	ns, err := station.StateNet(r.stPath)
	if err != nil {
		t.Fatal(err)
	}
	editState(t, r.stPath, true, false) // the payer half's close saved, the paid half's not
	change := r.cfg
	change.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	pays := *change.Neighbors[0].Pays
	pays.State = filepath.Join(r.dir, "x-p-2.json")
	change.Neighbors[0].Pays = &pays
	again := start(t, r.write("change.json", change))
	again.waitFor("closed the paid half paired with")
	again.waitFor("proposing channel")
	again.stop()
	paid, err := os.ReadFile(filepath.Join(r.cfg.StateDir, "payee", ns.NetPaid+".json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(paid), `"closed":true`) {
		t.Fatalf("the paid half is still open: %.300s", paid)
	}
}

// TestStationFeedAndMeter: a prepay customer's channel is fed from the
// customer's meter (a flow5-v1 tap) and listed in the funded-state feed the
// daemon serves, with the customer as its payer; the peer's meter, an
// unknown kind, is refused at load.
func TestStationFeedAndMeter(t *testing.T) {
	r := newRig(t)
	cd := keys.LabDeriver("bflow-station c")
	var polls, sinces sync.Map
	// The tap answers with cursor 7: an adapter kept across steps asks
	// since 7 next; one made afresh each step would ask since 0 again and
	// read every record twice.
	tap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		polls.Store(req.URL.Path, true)
		sinces.Store(req.URL.Query().Get("since"), true)
		_, _ = w.Write([]byte(`{"cursor":7,"epoch":1,"records":[],"v":1}`))
	}))
	t.Cleanup(tap.Close)
	cfg := r.cfg
	cfg.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	cfg.Neighbors[1].Meter = "flow5-tap:" + tap.URL
	cfg.HTTP = "127.0.0.1:0"
	cfg.Throttle = enforce.Throttle{BytesPerSecond: 1000, PacketsPerSecond: 10}
	cfg.Escalations = filepath.Join(r.dir, "escalations.jsonl")

	bad := cfg
	bad.Neighbors = append([]Neighbor(nil), cfg.Neighbors...)
	bad.Neighbors[0].Meter = "carrier-pigeon:x"
	var log syncBuf
	if code := run(context.Background(), r.write("bad.json", bad), "", &log); code != 2 || !strings.Contains(log.String(), "unknown meter") {
		t.Fatalf("unknown meter: exit %d: %s", code, log.String())
	}

	d := start(t, r.write("host.json", cfg))
	d.waitFor("funded-state feed at http://")
	d.waitFor("listening on ")
	feedURL := between(d.log.String(), "funded-state feed at ", "\n")
	lane := between(d.log.String(), "listening on ", ",")

	client, err := labchain.NewClient(r.chain)
	if err != nil {
		t.Fatal(err)
	}
	faucet, err := station.NewFaucetClient(r.chain)
	if err != nil {
		t.Fatal(err)
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	cc := summary.ExampleContractV4("bflow-station customer", contract.SchemaFlow5V1, []string{"gw-c-x", "gw-x-c"}, []string{contract.DirEgress})
	cc.Parties.Payer.IdentityKey = keys.PubKeyHex(cd.IdentityKey())
	cc.Parties.Payee.IdentityKey = keys.PubKeyHex(keys.LabDeriver("bflow-station x").IdentityKey())
	from := time.Now().UTC().Truncate(time.Minute)
	cc.EffectiveFrom, cc.ExpiresAt = from.Format(time.RFC3339), from.Add(24*time.Hour).Format(time.RFC3339)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	py, err := station.NewPayer(station.Config{Role: contract.RolePayer, Deriver: cd, Schedules: map[string]*summary.Schedule{ref: ex}, Chain: client,
		Contract: cc, StatePath: filepath.Join(r.dir, "c.json"), Wallet: &station.LabWallet{D: cd, F: faucet}, Policy: station.Policy{MineOnBroadcast: true},
		Log: func(_ contract.Role, _ string, e station.Event) { t.Logf("customer %s %s", e.Kind, e.Detail) }})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := py.Connect(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	want := `"payer":"` + keys.PubKeyHex(cd.IdentityKey()) + `"`
	deadline := time.Now().Add(20 * time.Second)
	last := ""
	for {
		if time.Now().After(deadline) {
			t.Fatalf("feed %s\nlog %s", last, d.log.String())
		}
		py.Step(ctx)
		_, polled := polls.Load("/v1/bflow/usage")
		resp, err := http.Get(feedURL)
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			last = string(b)
			if polled && strings.Contains(string(b), cc.ChannelID) && strings.Contains(string(b), want) && strings.Contains(string(b), `"schema":"flow5-v1"`) &&
				strings.Contains(string(b), `"throttle":{"bytes_per_second":1000,"packets_per_second":10}`) {
				break
			}
		}
		select {
		case code := <-d.done:
			t.Fatalf("exited %d: %s", code, d.log.String())
		case <-time.After(200 * time.Millisecond):
		}
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if _, ok := sinces.Load("7"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the meter adapter was not kept across steps: no read since the cursor")
		}
	}
	n := 0
	sinces.Range(func(k, _ any) bool { n++; return true })
	if _, zero := sinces.Load("0"); n != 2 || !zero {
		t.Fatalf("reads since %d distinct cursors, want 0 then 7 only", n)
	}
	if strings.Contains(d.log.String(), "neighbor c: meter") {
		t.Fatalf("meter error: %s", d.log.String())
	}
	d.stop()
}

// between is the text of s after the first from, up to the next to.
func between(s, from, to string) string {
	i := strings.Index(s, from)
	if i < 0 {
		return ""
	}
	s = s[i+len(from):]
	if j := strings.Index(s, to); j >= 0 {
		s = s[:j]
	}
	return s
}

// TestStationEscalates: with escalations set, a prepay customer that stops
// paying while its meter grows lapses and, a period later, is escalated:
// the record is written and its channel is dropped in the feed.
func TestStationEscalates(t *testing.T) {
	r := newRig(t)
	cd := keys.LabDeriver("bflow-station c")
	var mu sync.Mutex
	var seq, cum uint64
	tap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		seq++
		cum += 200_000
		end := time.Now().UTC().Truncate(time.Second)
		start := end.Add(-time.Second)
		leaf := fmt.Sprintf(`{"bytes_ab":200000,"bytes_ab_cumulative":%d,"bytes_ba":0,"bytes_ba_cumulative":0,"dport":0,"dst":"::","first_seen":%d,"last_seen":%d,"link":"gw-c-x","packets_ab":1,"packets_ab_cumulative":%d,"packets_ba":0,"packets_ba_cumulative":0,"proto":0,"schema":"flow5-v1","sport":0,"src":"::"}`,
			cum, start.Unix(), start.Unix(), seq)
		_, _ = fmt.Fprintf(w, `{"cursor":%d,"epoch":1,"records":[{"leaves":[%s],"period_end":%q,"period_start":%q,"seq":%d}],"v":1}`,
			seq, leaf, end.Format(time.RFC3339), start.Format(time.RFC3339), seq)
	}))
	t.Cleanup(tap.Close)
	cfg := r.cfg
	cfg.Neighbors = append([]Neighbor(nil), r.cfg.Neighbors...)
	cfg.Neighbors[1].Meter = "flow5-tap:" + tap.URL
	cfg.HTTP = "127.0.0.1:0"
	cfg.Escalations = filepath.Join(r.dir, "escalations.jsonl")
	d := start(t, r.write("host.json", cfg))
	d.waitFor("listening on ")
	feedURL := between(d.log.String(), "funded-state feed at ", "\n")
	lane := between(d.log.String(), "listening on ", ",")
	client, _ := labchain.NewClient(r.chain)
	faucet, _ := station.NewFaucetClient(r.chain)
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	cc := summary.ExampleContractV4("bflow-station escalates", contract.SchemaFlow5V1, []string{"gw-c-x"}, []string{contract.DirEgress})
	cc.Parties.Payer.IdentityKey = keys.PubKeyHex(cd.IdentityKey())
	cc.Parties.Payee.IdentityKey = keys.PubKeyHex(keys.LabDeriver("bflow-station x").IdentityKey())
	cc.Settlement.IntervalSec, cc.Settlement.IntervalJitterPct, cc.Settlement.MaxUnsettledPeriods = 1, 0, 1
	// The window opens at this second, not at the top of the minute: with
	// one-second periods every second before now is a period both sides
	// must close, exchange and reconcile before the leg is funded.
	from := time.Now().UTC().Truncate(time.Second)
	cc.EffectiveFrom, cc.ExpiresAt = from.Format(time.RFC3339), from.Add(24*time.Hour).Format(time.RFC3339)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	py, err := station.NewPayer(station.Config{Role: contract.RolePayer, Deriver: cd, Schedules: map[string]*summary.Schedule{ref: ex}, Chain: client,
		Contract: cc, StatePath: filepath.Join(r.dir, "c.json"), Wallet: &station.LabWallet{D: cd, F: faucet}, Policy: station.Policy{MineOnBroadcast: true}})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := py.Connect(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	state := func() string {
		resp, err := http.Get(feedURL)
		if err != nil {
			return ""
		}
		defer func() { _ = resp.Body.Close() }()
		var doc struct {
			Channels map[string]struct {
				State string `json:"state"`
			} `json:"channels"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&doc)
		return doc.Channels[cc.ChannelID].State
	}
	deadline := time.Now().Add(60 * time.Second)
	for state() != "funded" {
		if time.Now().After(deadline) {
			t.Fatalf("never funded: %s", d.log.String())
		}
		py.Step(ctx)
		time.Sleep(50 * time.Millisecond)
	}
	// The customer stops paying; its meter keeps growing. The lapse and the
	// escalation have their own time, and plenty of it: on a busy host under
	// the race detector the station's first key window alone holds its step
	// for many seconds after funding, and the credit of the customer's last
	// commitment has to be used up before the gate lapses for good.
	deadline = time.Now().Add(5 * time.Minute)
	for state() != "dropped" {
		if time.Now().After(deadline) {
			t.Fatalf("not escalated, state %q: %s", state(), d.log.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if b, err := os.ReadFile(cfg.Escalations); err != nil || !strings.Contains(string(b), cc.ChannelID) {
		t.Fatalf("escalation record: %q %v", b, err)
	}
	d.stop()
}

// TestStationCloseCommand: bflow-station close reaches a running daemon's
// POST /v1/close with the control token the daemon made next to its config
// (mode 0600). An unknown neighbor is 404, a prepay customer and a link not
// paired yet are 409 (nothing closes). A request with no token or a wrong
// one, a body other than application/json, an Origin header or a Host
// that is not loopback is refused before the close; GET is 405. The close
// of a paired link is station.TestHostCloseNeighbor.
func TestStationCloseCommand(t *testing.T) {
	r := newRig(t)
	cfg := r.cfg
	cfg.HTTP = "127.0.0.1:0"
	path := r.write("host.json", cfg)
	d := start(t, path)
	d.waitFor("funded-state feed at http://")
	l := d.log.String()
	i := strings.Index(l, "funded-state feed at http://") + len("funded-state feed at http://")
	addr := l[i : i+strings.Index(l[i:], "/v1/funded")]
	fi, err := os.Stat(path + ".token")
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("token file: %v %v", fi, err)
	}
	ctx := context.Background()
	for _, c := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"-http", addr, "-neighbor", "p"}, 2, "-http, -config and -neighbor are required"},
		{[]string{"-http", addr, "-config", path, "-neighbor", "nobody"}, 1, "404"},
		{[]string{"-http", addr, "-config", path, "-neighbor", "c"}, 1, "prepays"},
		{[]string{"-http", addr, "-config", path, "-neighbor", "p", "-reason", "change"}, 1, "409"},
	} {
		var out, errb bytes.Buffer
		if code := closeCmd(ctx, c.args, &out, &errb); code != c.code || !strings.Contains(errb.String(), c.want) {
			t.Fatalf("%v: exit %d, %q", c.args, code, errb.String())
		}
	}
	tb, _ := os.ReadFile(path + ".token")
	token := strings.TrimSpace(string(tb))
	body := `{"neighbor":"p"}`
	for _, c := range []struct {
		name string
		set  func(*http.Request)
		code int
	}{
		{"no token", func(q *http.Request) { q.Header.Del("Authorization") }, http.StatusUnauthorized},
		{"wrong token", func(q *http.Request) { q.Header.Set("Authorization", "Bearer "+strings.Repeat("0", len(token))) }, http.StatusUnauthorized},
		{"text/plain", func(q *http.Request) { q.Header.Set("Content-Type", "text/plain") }, http.StatusForbidden},
		{"origin", func(q *http.Request) { q.Header.Set("Origin", "http://evil.example") }, http.StatusForbidden},
		{"host", func(q *http.Request) { q.Host = "evil.example" }, http.StatusForbidden},
	} {
		q, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/close", strings.NewReader(body))
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("Authorization", "Bearer "+token)
		c.set(q)
		resp, err := http.DefaultClient.Do(q)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != c.code {
			t.Fatalf("%s: %s", c.name, resp.Status)
		}
	}
	resp, err := http.Get("http://" + addr + "/v1/close")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %s", resp.Status)
	}
	d.stop()
	// A token file readable by others refuses the start and the command.
	if err := os.Chmod(path+".token", 0o644); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	if code := closeCmd(ctx, []string{"-http", addr, "-config", path, "-neighbor", "p"}, &out, &errb); code != 2 || !strings.Contains(errb.String(), "0600") {
		t.Fatalf("loose token: exit %d %q", code, errb.String())
	}
	var log syncBuf
	if code := run(ctx, path, "", &log); code != 2 || !strings.Contains(log.String(), "0600") {
		t.Fatalf("loose token at start: exit %d %s", code, log.String())
	}
}

// TestCloseTokenFile: the token is read from the file opened, never through
// a symbolic link, and only from a regular file of this user's, 0600.
func TestCloseTokenFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := filepath.Join(dir, "host.json")
	tok, err := closeToken(cfg, true)
	if err != nil || len(tok) != 64 {
		t.Fatalf("made: %q %v", tok, err)
	}
	if again, err := closeToken(cfg, true); err != nil || again != tok {
		t.Fatalf("kept: %q %v", again, err)
	}
	// A link to a good token file is refused, made or read.
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(cfg+".token", link+".token"); err != nil {
		t.Fatal(err)
	}
	for _, create := range []bool{false, true} {
		if _, err := closeToken(link, create); err == nil {
			t.Fatalf("create %v: a symbolic link was followed", create)
		}
	}
	// A directory is not a token file.
	dcfg := filepath.Join(dir, "d.json")
	if err := os.Mkdir(dcfg+".token", 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := closeToken(dcfg, false); err == nil || !strings.Contains(err.Error(), "regular") {
		t.Fatalf("directory: %v", err)
	}
}

// realRig is newRig's config on a real chain: a header source that serves
// one tip, a wallet that says it is on a test network and answers nothing
// else, and a broadcaster and a chain view that nothing answers for.
func realRig(t *testing.T) *rig {
	t.Helper()
	r := newRig(t)
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if q.URL.Path != "/v1/tip" {
			http.NotFound(w, q)
			return
		}
		_, _ = fmt.Fprintf(w, `{"hash":"%064x","height":900,"known":true}`, 7)
	}))
	t.Cleanup(hs.Close)
	r.cfg.Chain, r.cfg.LabMine = "", false
	r.cfg.HeaderSource, r.cfg.Regtest = hs.URL, true // lab_key needs regtest
	r.cfg.Settle, r.cfg.ChainView = "arcade:http://127.0.0.1:1", "asset:http://127.0.0.1:1"
	r.cfg.Wallet, r.cfg.WalletBudget = "json+"+walletOn(t, "testnet"), 100_000
	return r
}

// walletOn is a wallet that only names its network.
func walletOn(t *testing.T, network string) string {
	t.Helper()
	ws := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if q.URL.Path != "/getNetwork" {
			http.NotFound(w, q)
			return
		}
		_, _ = fmt.Fprintf(w, `{"network":%q}`, network)
	}))
	t.Cleanup(ws.Close)
	return ws.URL
}

// TestStationRealChain: on a real chain the daemon proposes and steps a
// net-settle channel with its broadcaster and chain view down and a wallet
// that pays nothing,
// spends nothing, stops, and resumes the channel.
func TestStationRealChain(t *testing.T) {
	r := realRig(t)
	path := r.write("host.json", r.cfg)
	for _, want := range []string{"proposing channel ", "resumed channel "} {
		d := start(t, path)
		d.waitFor("listening on 127.0.0.1:")
		d.waitFor("no open net channel to this station")
		d.stop()
		if !strings.Contains(d.log.String(), want) {
			t.Fatalf("no %q: %s", want, d.log.String())
		}
	}
	b, err := os.ReadFile(r.stPath)
	if err != nil || strings.Contains(string(b), `"asked_sat"`) {
		t.Fatalf("the wallet was asked: %v", err)
	}
}

// TestStationRealChainRefusals: a config that mixes the chains, lacks a
// part of a real one, or names a wallet hold nobody has exits 2 before
// anything is proposed.
func TestStationRealChainRefusals(t *testing.T) {
	r := realRig(t)
	for i, tc := range []struct {
		edit func(*Config)
		hold string
		want string
	}{
		{func(c *Config) { c.Chain = r.chain }, "", "chain is a local test chain"},
		{func(c *Config) { c.LabMine = true }, "", "lab_mine is for a local test chain"},
		{func(c *Config) { c.Regtest = false }, "", "lab_key is a key anyone can derive"},
		{func(c *Config) { c.Settle = "" }, "", "header_source needs settle and chain_view"},
		{func(c *Config) { c.ChainView = "" }, "", "header_source needs settle and chain_view"},
		{func(c *Config) { c.Wallet = "" }, "", "wallet_budget needs wallet"},
		{func(c *Config) { c.Wallet, c.Neighbors = "", nil }, "", "wallet_budget needs wallet"},
		{func(c *Config) { c.Wallet, c.WalletBudget = "", 0 }, "", "header_source needs wallet and wallet_budget"},
		{func(c *Config) { c.WalletBudget = 0 }, "", "header_source needs wallet and wallet_budget"},
		{func(c *Config) { c.HeaderSource = "" }, "", "header_source (a real chain) is required"},
		{func(c *Config) { c.HeaderSource, c.Regtest, c.Chain = "", false, r.chain }, "", "settle needs header_source"},
		{func(c *Config) { c.Wallet = "json+http://192.0.2.1:3321" }, "", "loopback"},
		{func(c *Config) { c.Wallet = "json+" + walletOn(t, "mainnet") }, "", "it says mainnet"},
		{func(c *Config) { c.Step = "31s" }, "", "at most 30s on a real chain"},
		{func(*Config) {}, "net 1", "hold"},
		{func(c *Config) {
			c.Chain, c.HeaderSource, c.Regtest, c.Settle, c.ChainView = r.chain, "", false, "", ""
			c.Wallet, c.WalletBudget = "", 0
		}, "net 1", "for a wallet on a real chain"},
	} {
		cfg := r.cfg
		tc.edit(&cfg)
		var log syncBuf
		code := run(context.Background(), r.write(fmt.Sprintf("bad%d.json", i), cfg), tc.hold, &log)
		if code != 2 || !strings.Contains(log.String(), tc.want) || strings.Contains(log.String(), "proposing") {
			t.Errorf("case %d (%s): exit %d: %s", i, tc.want, code, log.String())
		}
	}
}

// TestHungMeterDoesNotHoldTheLoop: a neighbor's meter tap that takes calls
// and never answers costs the daemon's loop one short wait, not the tap's
// timeout at every pass.
func TestHungMeterDoesNotHoldTheLoop(t *testing.T) {
	r := newRig(t)
	stop := make(chan struct{})
	tap := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, q *http.Request) {
		select {
		case <-stop:
		case <-q.Context().Done():
		}
	}))
	defer tap.Close()
	defer close(stop)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := station.LoadContract(r.cpath)
	if err != nil {
		t.Fatal(err)
	}
	chain, err := labchain.NewClient(r.chain)
	if err != nil {
		t.Fatal(err)
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	st, err := station.NewPayer(station.Config{Role: contract.RolePayer, NetSettle: true, Deriver: keys.LabDeriver("bflow-station x"), Chain: chain,
		Contract: c, Schedules: map[string]*summary.Schedule{ref: ex}, Wallet: &station.LabWallet{}})
	if err != nil {
		t.Fatal(err)
	}
	m := newMeters([]Neighbor{{Name: "p", Key: c.Parties.Payee.IdentityKey, Meter: "flow5-tap:" + tap.URL}},
		func(format string, a ...any) { t.Logf(format, a...) })
	from := time.Now()
	for i := 0; i < 5; i++ {
		m.feed(ctx, nil, []*half{{name: "p", st: st}})
	}
	if took := time.Since(from); took > 3*time.Second {
		t.Fatalf("5 passes took %s", took)
	}
	if m.by[st.Channel().String()] == nil {
		t.Fatal("no meter: the test proves nothing")
	}
}

// TestNeighborMeterTakenOut: the silence of a meter that the neighbor no
// longer has in the config ends, on both halves.
func TestNeighborMeterTakenOut(t *testing.T) {
	r := newRig(t)
	c, err := station.LoadContract(r.cpath)
	if err != nil {
		t.Fatal(err)
	}
	chain, err := labchain.NewClient(r.chain)
	if err != nil {
		t.Fatal(err)
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	now := time.Now()
	st, err := station.NewPayer(station.Config{Role: contract.RolePayer, NetSettle: true, Deriver: keys.LabDeriver("bflow-station x"), Chain: chain,
		Contract: c, Schedules: map[string]*summary.Schedule{ref: ex}, Wallet: &station.LabWallet{}, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{c.Parties.Payer.IdentityKey, c.Parties.Payee.IdentityKey} {
		for i := 0; i < 20; i++ {
			now = now.Add(time.Hour)
			st.MeterAnswered(errors.New("refused"))
		}
		if st.Info().MeterSilent == "" {
			t.Fatal("not silent: the test proves nothing")
		}
		m := newMeters([]Neighbor{{Name: "p", Key: key}}, t.Logf)
		if key == c.Parties.Payer.IdentityKey {
			m.feed(context.Background(), []*station.Station{st}, nil)
		} else {
			m.feed(context.Background(), nil, []*half{{name: "p", st: st}})
		}
		if in := st.Info(); in.MeterSilent != "" || in.MeterSilentCause != "" {
			t.Fatalf("still silent: %+v", in)
		}
	}
}

// TestMeterCannotServeAContract: a contract the neighbor's meter does not
// read is not proposed (exit 2) and, from the neighbor, not accepted; a
// channel on file that has one is stepped with no meter.
func TestMeterCannotServeAContract(t *testing.T) {
	r := newRig(t)
	cfg := r.cfg
	cfg.Neighbors = append([]Neighbor{}, cfg.Neighbors...)
	cfg.Neighbors[0].Meter = "bgw-tap:http://127.0.0.1:1/tap" // the contract is flow5-v1
	var log syncBuf
	if code := run(context.Background(), r.write("bad.json", cfg), "", &log); code != 2 || !strings.Contains(log.String(), "needs a gateway-v1 contract") {
		t.Fatalf("exit %d: %s", code, log.String())
	}
	c, err := station.LoadContract(r.cpath)
	if err != nil {
		t.Fatal(err)
	}
	c.Parties.Payer, c.Parties.Payee = c.Parties.Payee, c.Parties.Payer
	m := newMeters(cfg.Neighbors, func(string, ...any) {})
	if why, _ := m.accept(c); why != station.RefuseNoMeter {
		t.Fatalf("accepted: %q", why)
	}
	m.spec[c.Parties.Payer.IdentityKey] = "flow5-tap:http://127.0.0.1:1/tap"
	if why, _ := m.accept(c); why != "" {
		t.Fatalf("refused: %q", why)
	}
	// A half on file, proposed before the meter was changed.
	d := start(t, r.write("good.json", r.cfg))
	d.waitFor("proposing channel ")
	d.waitFor("connect:")
	d.stop()
	cfg.HTTP = "127.0.0.1:0"
	d = start(t, r.write("changed.json", cfg))
	d.waitFor("the configured meter cannot serve this channel")
	d.waitFor("funded-state feed at http://")
	resp, err := http.Get(strings.Replace(between(d.log.String(), "funded-state feed at ", "\n"), "/v1/funded", "/metrics", 1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if b, _ := io.ReadAll(resp.Body); !strings.Contains(string(b), "bflow_station_no_meter{neighbor=\"") || !strings.Contains(string(b), "bflow_station_meter_silent{neighbor=\"") || !strings.Contains(string(b), "bflow_station_open_held{neighbor=\"") || strings.Count(string(b), "} 1\n") != 1 {
		t.Fatalf("metrics: %s", b)
	}
	d.waitFor("connect:")
	d.stop()
}
