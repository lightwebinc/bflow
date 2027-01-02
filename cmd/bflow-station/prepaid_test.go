package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// freeAddr is a loopback address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

// pairOf is the configs of two stations, x and p, that pay each other under
// the discipline each is set to.
func pairOf(t *testing.T, r *rig, dx, dp string) (x, p Config) {
	t.Helper()
	ax, ap := freeAddr(t), freeAddr(t)
	return stationOf(t, r, "x", "p", ax, ap, dx, contract.SchemaFlow5V1), stationOf(t, r, "p", "x", ap, ax, dp, contract.SchemaFlow5V1)
}

// stationOf is the config of station name with the one neighbor peer, which
// it pays on a contract of schema.
func stationOf(t *testing.T, r *rig, name, peer, own, theirs, discipline, schema string) Config {
	t.Helper()
	self, other := keys.LabDeriver("bflow-station "+name), keys.LabDeriver("bflow-station "+peer)
	subject := "link-" + name + "-" + peer
	if schema == contract.SchemaBgwV1 {
		subject = keys.PubKeyHex(self.IdentityKey())
	}
	c := summary.ExampleContractV4("bflow-station "+name+" "+peer+" "+t.Name(), schema, []string{subject}, []string{contract.DirEgress})
	window(c, r.from)
	c.Arrangement.Discipline = cmp.Or(discipline, contract.DisciplineNetSettle)
	c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(self.IdentityKey()), Role: "station"}
	c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(other.IdentityKey()), Role: "station"}
	cb, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(r.dir, name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	cpath := filepath.Join(dir, "pays-"+peer+".contract.json")
	if err := os.WriteFile(cpath, cb, 0o600); err != nil {
		t.Fatal(err)
	}
	return Config{
		LabKey: "bflow-station " + name, Chain: r.chain, Listen: own, HTTP: "127.0.0.1:0",
		StateDir: filepath.Join(dir, "state"), Step: "5ms", LabMine: true,
		Neighbors: []Neighbor{{Name: peer, Key: keys.PubKeyHex(other.IdentityKey()), Relation: station.RelationPeer, Discipline: discipline,
			Pays: &Pays{Contract: cpath, State: filepath.Join(dir, "pays-"+peer+".json"), Addr: theirs}}},
	}
}

func (d *daemon) httpAddr() string {
	d.t.Helper()
	d.waitFor("funded-state feed at http://")
	return between(d.log.String(), "funded-state feed at http://", "/v1/funded")
}

// Two daemons set to prepay fund a leg each way and go on after a restart;
// one operator's close ends both halves, and a station then refuses to start
// a new channel only while the old one has a deposit out.
func TestStationPrepaidPair(t *testing.T) {
	r := newRig(t)
	xc, pc := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplinePrepay)
	xc.Neighbors[0].Pays.Deposit, xc.Neighbors[0].Pays.RefundBlocks = 50_000, 400
	xpath, ppath := r.write("x.json", xc), r.write("p.json", pc)
	x, p := start(t, xpath), start(t, ppath)
	for _, d := range []*daemon{x, p} {
		d.waitFor("each leg takes ")
		d.waitFor("funded to depth, SPV verified; CHANNEL_FUNDED sent") // it pays
		d.waitFor("leg 1 funded to depth 1, SPV verified")              // it is paid
	}
	if !strings.Contains(x.log.String(), "each leg takes 51100 sat") || !strings.Contains(x.log.String(), "deposit 50000") {
		t.Fatalf("pays.deposit is not used: %s", x.log.String())
	}
	x.stop()
	// A new pays.state while the old one has its deposit out is refused.
	again := xc
	again.Neighbors = append([]Neighbor(nil), xc.Neighbors...)
	pays := *xc.Neighbors[0].Pays
	pays.State = filepath.Join(filepath.Dir(pays.State), "pays-2.json")
	again.Neighbors[0].Pays = &pays
	var log syncBuf
	if code := run(context.Background(), r.write("x2.json", again), "", &log); code != 2 || !strings.Contains(log.String(), "may still have a deposit out on 1 legs") {
		t.Fatalf("exit %d: %s", code, log.String())
	}
	// So is a changed discipline.
	again.Neighbors[0].Discipline, pays.Deposit, pays.RefundBlocks = "", 0, 0
	log = syncBuf{}
	if code := run(context.Background(), r.write("x3.json", again), "", &log); code != 2 || !strings.Contains(log.String(), "its open channel") {
		t.Fatalf("exit %d: %s", code, log.String())
	}
	x = start(t, xpath)
	x.waitFor("resumed channel ")
	x.waitFor("connected to ")
	addr := x.httpAddr()
	closeX := func() (int, closeReply, string) {
		var out, errb bytes.Buffer
		code := closeCmd(context.Background(), []string{"-http", addr, "-config", xpath, "-neighbor", "p"}, &out, &errb)
		var rep closeReply
		_ = json.Unmarshal(out.Bytes(), &rep)
		return code, rep, out.String() + errb.String()
	}
	if code, rep, all := closeX(); code != 0 || rep.Closed || rep.Channel == "" {
		t.Fatalf("close: exit %d %s", code, all)
	}
	// The close waits for the current period's end on the real clock: the
	// daemon has it on file, and the neighbor was told.
	p.waitFor("the payee asked: operator")
	x.stop()
	p.stop()
	for _, c := range []Config{xc, pc} {
		b, err := os.ReadFile(c.Neighbors[0].Pays.State)
		if err != nil || !strings.Contains(string(b), `"close_ask":`) {
			t.Fatalf("the close is not on file: %v", err)
		}
	}
}

// The neighbor is gone and its meter takes calls and never answers: a
// restarted station still takes its deposit back at the lock time.
func TestStationPrepaidRefundsAlone(t *testing.T) {
	r := newRig(t)
	tap := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, q *http.Request) { <-q.Context().Done() }))
	defer tap.Close()
	defer tap.CloseClientConnections()
	xc, pc := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplinePrepay)
	xc.Neighbors[0].Pays.RefundBlocks = 20
	xc.Neighbors[0].Meter = "flow5-tap:" + tap.URL
	xpath := r.write("x.json", xc)
	x, p := start(t, xpath), start(t, r.write("p.json", pc))
	x.waitFor("funded to depth, SPV verified; CHANNEL_FUNDED sent")
	p.stop()
	x.stop()
	chain, err := labchain.NewClient(r.chain)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := chain.Mine(context.Background(), 30); err != nil {
		t.Fatal(err)
	}
	x = start(t, xpath)
	x.waitFor("leg 1 refunded: ")
	x.stop()
}

// A neighbor proposes a leaf schema this station's meter for it cannot
// serve: it is refused, on both logs, and the link with the other neighbor
// funds as ever, after a restart too.
func TestStationPrepaidMeterMismatch(t *testing.T) {
	r := newRig(t)
	ax, ap, aq := freeAddr(t), freeAddr(t), freeAddr(t)
	pre := contract.DisciplinePrepay
	xc := stationOf(t, r, "x", "p", ax, ap, pre, contract.SchemaFlow5V1)
	xq := stationOf(t, r, "x", "q", ax, aq, pre, contract.SchemaFlow5V1)
	xc.Neighbors = append(xq.Neighbors, xc.Neighbors...) // the bad one first
	xc.Neighbors[0].Pays = nil
	xc.Neighbors[0].Meter = "flow5-tap:http://127.0.0.1:1"
	xpath := r.write("x.json", xc)
	x := start(t, xpath)
	q := start(t, r.write("q.json", stationOf(t, r, "q", "x", aq, ax, pre, contract.SchemaBgwV1)))
	q.waitFor("the neighbor refuses this station's contract: " + station.RefuseNoMeter)
	x.waitFor("neighbor q: refused the proposal")
	x.stop()
	x = start(t, xpath)
	p := start(t, r.write("p.json", stationOf(t, r, "p", "x", ap, ax, pre, contract.SchemaFlow5V1)))
	for _, d := range []*daemon{x, p} {
		d.waitFor("funded to depth, SPV verified; CHANNEL_FUNDED sent")
		d.waitFor("leg 1 funded to depth 1, SPV verified")
	}
	for _, d := range []*daemon{x, p, q} {
		d.stop()
	}
}

// Stations set to different disciplines refuse each other, and each
// operator reads why.
func TestStationDisciplineMismatch(t *testing.T) {
	r := newRig(t)
	xc, pc := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplineNetSettle)
	x, p := start(t, r.write("x.json", xc)), start(t, r.write("p.json", pc))
	x.waitFor("neighbor p: station: not in a state that allows this: the neighbor refuses this station's prepay contract")
	x.waitFor("the neighbor proposes a net-settle contract and this station is set to prepay")
	p.waitFor("the neighbor refuses this station's net-settle contract")
	p.waitFor("the neighbor proposes a prepay contract and this station is set to net-settle")
	x.stop()
	p.stop()
}

// A contract of the other discipline than the link's is not proposed.
func TestStationPaysContractMismatch(t *testing.T) {
	r := newRig(t)
	xc, pc := pairOf(t, r, contract.DisciplinePrepay, "")
	xc.Neighbors[0].Discipline, pc.Neighbors[0].Discipline = "", contract.DisciplinePrepay
	for i, c := range []Config{xc, pc} {
		var log syncBuf
		if code := run(context.Background(), r.write("m.json", c), "", &log); code != 2 || !strings.Contains(log.String(), "pays.contract") || strings.Contains(log.String(), "proposing") {
			t.Errorf("case %d: exit %d: %s", i, code, log.String())
		}
	}
}

// What the discipline settings refuse at load; a file without them loads as
// it always has.
func TestStationDisciplineSettings(t *testing.T) {
	r := newRig(t)
	for _, tc := range []struct {
		edit func(n *Neighbor, c *Config)
		want string
	}{
		{func(n *Neighbor, _ *Config) { n.Discipline = "prepaid" }, `discipline "prepaid": want prepay or net-settle`},
		{func(n *Neighbor, _ *Config) {
			n.Relation, n.Standing, n.Discipline = station.RelationCustomer, true, "prepay"
		}, "a customer with standing net-settles"},
		{func(n *Neighbor, _ *Config) { n.Relation, n.Discipline = station.RelationCustomer, "net-settle" }, "only with standing"},
		{func(n *Neighbor, _ *Config) { n.Pays.Deposit = 1 }, "need discipline prepay"},
		{func(n *Neighbor, _ *Config) { n.Pays.RefundBlocks = 1 }, "need discipline prepay"},
		{func(n *Neighbor, _ *Config) { n.Discipline, n.Pays.WalletBudget = "prepay", 1 }, "wallet_budget needs header_source"},
		{func(n *Neighbor, _ *Config) { n.Discipline, n.MaxBytesPerSecond = "prepay", 1 }, "max_bytes_per_second"},
		{func(*Neighbor, *Config) {}, ""},
		{func(n *Neighbor, _ *Config) { n.Discipline = "net-settle" }, ""},
		{func(n *Neighbor, _ *Config) { n.Standing = false }, ""},
		{func(n *Neighbor, _ *Config) { n.Discipline, n.Pays.Deposit = "prepay", 1 }, ""},
	} {
		cfg := r.cfg
		n := cfg.Neighbors[0]
		pays := *n.Pays
		n.Pays = &pays
		tc.edit(&n, &cfg)
		cfg.Neighbors = []Neighbor{n}
		_, err := load(r.write("d.json", cfg))
		if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("want %q: %v", tc.want, err)
		}
	}
}

// On a real chain a neighbor's own wallet budget replaces wallet_budget for
// its channel, and one below a leg is refused at start.
func TestStationPrepaidBudget(t *testing.T) {
	r := realRig(t) // wallet_budget 100,000
	xc, _ := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplinePrepay)
	cfg := r.cfg
	cfg.Neighbors = xc.Neighbors
	pays := cfg.Neighbors[0].Pays
	for _, tc := range []struct {
		deposit, budget uint64
		want            string
		code            int
	}{
		{0, 0, "wallet budget 100000 sat is below one leg's need of 101100 sat", 2},
		{50_000, 51_099, "wallet budget 51099 sat is below one leg's need of 51100 sat", 2},
		{50_000, 160_000, "the wallet budget of 160000 sat covers 3 legs", 0},
	} {
		pays.Deposit, pays.WalletBudget = tc.deposit, tc.budget
		path := r.write("b.json", cfg)
		if tc.code == 0 {
			d := start(t, path)
			d.waitFor(tc.want)
			d.stop()
			continue
		}
		var log syncBuf
		if code := run(context.Background(), path, "", &log); code != tc.code || !strings.Contains(log.String(), tc.want) {
			t.Errorf("exit %d, want %q: %s", code, tc.want, log.String())
		}
	}
}

// The start line counts what the wallet was asked for already.
func TestStationPrepaidBudgetTaken(t *testing.T) {
	r := realRig(t)
	xc, _ := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplinePrepay)
	cfg := r.cfg
	cfg.Neighbors = xc.Neighbors
	pays := cfg.Neighbors[0].Pays
	pays.Deposit, pays.WalletBudget = 50_000, 160_000
	path := r.write("b.json", cfg)
	d := start(t, path)
	d.waitFor("covers 3 legs over")
	d.waitFor("listening on ")
	for { // the first step writes the state file
		if _, err := os.Stat(pays.State); err == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	d.stop()
	edit := func(asked uint64) {
		b, err := os.ReadFile(pays.State)
		if err != nil {
			t.Fatal(err)
		}
		var sf map[string]json.RawMessage
		var snap map[string]json.RawMessage
		if err := errors.Join(json.Unmarshal(b, &sf), json.Unmarshal(sf["snap"], &snap)); err != nil {
			t.Fatal(err)
		}
		snap["wallet"] = json.RawMessage(fmt.Sprintf(`{"asked_sat":%d}`, asked))
		sf["snap"], _ = json.Marshal(snap)
		b, _ = json.Marshal(sf)
		if err := os.WriteFile(pays.State, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for asked, want := range map[uint64]string{
		51_100:  "51100 sat is taken already, and the rest covers 2 more legs",
		153_300: "153300 sat is taken already, and the rest covers 0 more legs",
	} {
		edit(asked)
		d := start(t, path)
		d.waitFor(want)
		d.waitFor("listening on ")
		d.stop()
	}
}

// Values that can never open a leg, or would replace one at every block, stop
// the start before anything is proposed to the neighbor.
func TestStationPrepaidBadValues(t *testing.T) {
	r := newRig(t)
	for _, c := range []struct {
		deposit uint64
		blocks  uint32
	}{{1, 0}, {250, 0}, {20_000, 0}, {30_299, 0}, {3_000_000_000_000_000, 0}, {0, 14}, {0, 600_000_000}, {0, 4_294_967_295}} {
		xc, _ := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplinePrepay)
		xc.Neighbors[0].Pays.Deposit, xc.Neighbors[0].Pays.RefundBlocks = c.deposit, c.blocks
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		var log syncBuf
		if code := run(ctx, r.write("x.json", xc), "", &log); code != 2 || strings.Contains(log.String(), "listening on") {
			t.Errorf("deposit %d, refund_blocks %d: exit %d: %s", c.deposit, c.blocks, code, log.String())
		}
		cancel()
	}
}

// A deposit below the limit stops the start of a new channel only: with the
// state file of an open one the daemon warns and runs on.
func TestStationPrepaidSmallDepositOnFile(t *testing.T) {
	r := newRig(t)
	xc, pc := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplinePrepay)
	xpath := r.write("x.json", xc)
	x, p := start(t, xpath), start(t, r.write("p.json", pc))
	x.waitFor("funded to depth, SPV verified; CHANNEL_FUNDED sent")
	x.stop()
	xc.Neighbors[0].Pays.Deposit = 20_000
	x = start(t, r.write("x.json", xc))
	x.waitFor("The smallest accepted is 30300 sat")
	x.waitFor("listening on ")
	x.stop()
	p.stop()
}

// pays is taken out of the config while its state file has a deposit out:
// the start says so, and goes on.
func TestStationPrepaidPaysRemoved(t *testing.T) {
	r := newRig(t)
	xc, pc := pairOf(t, r, contract.DisciplinePrepay, contract.DisciplinePrepay)
	x, p := start(t, r.write("x.json", xc)), start(t, r.write("p.json", pc))
	x.waitFor("funded to depth, SPV verified; CHANNEL_FUNDED sent")
	x.stop()
	p.stop()
	// Where the daemon looks: state_dir, and the config's own directory.
	for i, dir := range []string{xc.StateDir, r.dir} {
		left := filepath.Join(dir, "old.json")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(xc.Neighbors[0].Pays.State, left); err != nil {
			t.Fatal(err)
		}
		cfg := xc
		cfg.Neighbors = append([]Neighbor(nil), xc.Neighbors...)
		cfg.Neighbors[0].Pays = nil
		d := start(t, r.write(fmt.Sprintf("bare%d.json", i), cfg))
		d.waitFor("old.json may still have a deposit out on 1 legs")
		d.waitFor("listening on ")
		d.stop()
		if err := os.Rename(left, xc.Neighbors[0].Pays.State); err != nil {
			t.Fatal(err)
		}
	}
}

// A net-settle neighbor's worst debt is logged once its half is in, and
// both debts are on /metrics.
func TestStationDebtMetrics(t *testing.T) {
	r := newRig(t)
	xc, pc := pairOf(t, r, "", "")
	xc.Neighbors[0].MaxBytesPerSecond = 1_000_000
	x, p := start(t, r.write("x.json", xc)), start(t, r.write("p.json", pc))
	x.waitFor("neighbor p (net-settle): worst unpaid debt: known once the neighbor has proposed its half")
	x.waitFor("neighbor p (net-settle): channel ")
	p.waitFor("the neighbor's max_bytes_per_second is not set")
	get := func(d *daemon) string {
		resp, err := http.Get("http://" + d.httpAddr() + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(10 * time.Millisecond) {
		mx, mp := get(x), get(p)
		if strings.Contains(mx, `bflow_station_net_debt_sat{neighbor="p"} 0`) && strings.Contains(mp, `bflow_station_net_debt_sat{neighbor="x"} 0`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("metrics: %s\n%s", mx, mp)
		}
	}
	if m := get(x); !strings.Contains(m, `bflow_station_net_worst_debt_sat{neighbor="p"} `) {
		t.Fatalf("no worst debt: %s\n%s", m, x.log.String())
	}
	if m := get(p); strings.Contains(m, `net_worst_debt_sat{`) {
		t.Fatalf("a worst debt with no rate to compute it from: %s", m)
	}
	x.stop()
	p.stop()
}
