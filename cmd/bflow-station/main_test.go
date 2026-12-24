package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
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
	go func() { d.done <- run(ctx, path, &d.log) }()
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
	if code := run(context.Background(), r.write("host2.json", other), &log); code != 2 || !strings.Contains(log.String(), "in use") {
		t.Fatalf("second daemon: exit %d: %s", code, log.String())
	}
	if _, err := station.LockState(r.stPath); !errors.Is(err, station.ErrLocked) {
		t.Fatalf("bflow-payer's lock: %v", err)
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
	if code := run(context.Background(), r.write("in.json", in), &log); code != 2 || !strings.Contains(log.String(), "inside") {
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
	if code := run(context.Background(), r.write("loop-host.json", bad), &log); code != 1 || strings.Contains(log.String(), "proposing") {
		t.Fatalf("stat error: exit %d: %s", code, log.String())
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
		if code := run(context.Background(), p, &log); code != 2 {
			t.Fatalf("%q: exit %d", p, code)
		}
	}
}
