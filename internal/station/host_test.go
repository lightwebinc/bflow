package station

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// starHalf is one net-settle half-channel of the star: payer's station pays
// the payee host.
type starHalf struct {
	link  string // the flow5 link id, the contract's subject
	c     *contract.Contract
	pcfg  Config
	payer *Station
	conn  *Link
	to    *starNode // the host paid on this half
	cum   uint64
}

func (h *starHalf) paid(t *testing.T) *Station {
	t.Helper()
	st := h.to.h.Server().Station(h.payer.Channel().String())
	if st == nil {
		t.Fatalf("%s: the payee has no station", h.link)
	}
	return st
}

// starNode is one host of the star.
type starNode struct {
	name  string
	d     *keys.LocalDeriver
	cfg   HostConfig
	h     *Host
	board *enforce.Board
}

// star is station X with three neighbors on one lab chain: P1 and P2 are
// peers that net-settle (each a Host itself, with X as its one neighbor),
// and C a customer with no standing that prepays (a bflow payer).
type star struct {
	t        *testing.T
	ctx      context.Context
	clock    *clock
	chain    *labchain.Chain
	x        *starNode
	p        map[string]*starNode // "p1", "p2"
	out, in  map[string]*starHalf // out: X pays peer; in: peer pays X
	cust     *Station
	custCfg  Config
	custConn *Link
	custCum  map[string]uint64
	period   uint64
	// retired: earlier payer halves to P1, X's and P1's, rotated out
	// (TestHostRotation); started, restarted and retired with the star.
	retired []*starHalf
}

var starPeers = []string{"p1", "p2"}

func newStar(t *testing.T, mutate func(peer string, c *contract.Contract)) *star {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	chain, err := labchain.New(labchain.Options{Seed: 9})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(LabChainHandler(chain))
	t.Cleanup(ts.Close)
	addr := strings.TrimPrefix(ts.URL, "http://")
	client, err := labchain.NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	faucet, err := NewFaucetClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	s := &star{t: t, ctx: ctx, clock: &clock{t: start}, chain: chain, p: map[string]*starNode{},
		out: map[string]*starHalf{}, in: map[string]*starHalf{}, custCum: map[string]uint64{}}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	pol := Policy{DepositSat: 100_000, SettleFeeSat: 300, RefundFeeSat: 200, FundingFeeSat: 100, InitialSpendSat: 2_000, MineOnBroadcast: true}
	dir := t.TempDir()
	node := func(name string, ns []Neighbor) *starNode {
		d := keys.LabDeriver("star " + name)
		n := &starNode{name: name, d: d, board: enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, s.clock.Now)}
		n.cfg = HostConfig{
			Payee:    Config{Deriver: d, Schedules: sch, Chain: client, Now: s.clock.Now, Policy: pol, Board: n.board, Lane: testLane},
			StateDir: filepath.Join(dir, name+"-payee"), Neighbors: ns,
		}
		return n
	}
	cd := keys.LabDeriver("star customer")
	xd := keys.LabDeriver("star x")
	var xn []Neighbor
	for _, p := range starPeers {
		xn = append(xn, Neighbor{Name: p, Key: keys.LabDeriver("star " + p).IdentityKey(), Relation: RelationPeer, ScheduleRef: ref})
	}
	xn = append(xn, Neighbor{Name: "c", Key: cd.IdentityKey(), Relation: RelationCustomer, ScheduleRef: ref})
	s.x = node("x", xn)
	for _, p := range starPeers {
		s.p[p] = node(p, []Neighbor{{Name: "x", Key: xd.IdentityKey(), Relation: RelationPeer}})
	}
	half := func(peer string, from, to *starNode) *starHalf {
		link := "link-" + from.name + "-" + to.name
		c := summary.ExampleContractV4("star "+link+" "+t.Name(), contract.SchemaFlow5V1, []string{link}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.d.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.d.IdentityKey()), Role: "station"}
		if mutate != nil {
			mutate(peer, c)
		}
		pcfg := Config{Role: contract.RolePayer, Deriver: from.d, Schedules: sch, Chain: client, Now: s.clock.Now, Policy: pol,
			Contract: c, StatePath: filepath.Join(dir, link+"-payer.json"), Wallet: &LabWallet{D: from.d, F: faucet}, NetSettle: true, Lane: testLane}
		py, err := NewPayer(pcfg)
		if err != nil {
			t.Fatal(err)
		}
		return &starHalf{link: link, c: c, pcfg: pcfg, payer: py, to: to}
	}
	for _, p := range starPeers {
		s.out[p] = half(p, s.x, s.p[p])
		s.in[p] = half(p, s.p[p], s.x)
	}
	cc := summary.ExampleContract("star customer "+t.Name(), contract.SchemaUsageV1, []string{subject}, []string{contract.DirEgress, contract.DirIngress})
	cc.Parties.Payer.IdentityKey = keys.PubKeyHex(cd.IdentityKey())
	cc.Parties.Payee.IdentityKey = keys.PubKeyHex(xd.IdentityKey())
	s.custCfg = Config{Role: contract.RolePayer, Deriver: cd, Schedules: sch, Chain: client, Now: s.clock.Now, Policy: pol,
		Contract: cc, StatePath: filepath.Join(dir, "customer-payer.json"), Wallet: &LabWallet{D: cd, F: faucet}, Lane: testLane}
	if s.cust, err = NewPayer(s.custCfg); err != nil {
		t.Fatal(err)
	}
	s.start()
	return s
}

// start starts every host from its state directory, connects every payer
// and attaches the payer halves.
func (s *star) start() {
	s.t.Helper()
	for _, n := range s.nodes() {
		var err error
		if n.h, err = NewHost(s.ctx, n.cfg); err != nil {
			s.t.Fatal(err)
		}
		s.t.Cleanup(n.h.Close)
		if err := n.h.Server().Listen("127.0.0.1:0"); err != nil {
			s.t.Fatal(err)
		}
	}
	for _, p := range starPeers {
		for _, hf := range []*starHalf{s.out[p], s.in[p]} {
			var err error
			if hf.conn, err = hf.payer.Connect(s.ctx, hf.to.h.Server().Addr()); err != nil {
				s.t.Fatal(err)
			}
			s.t.Cleanup(hf.conn.Close)
		}
		if err := s.x.h.Attach(p, s.out[p].payer); err != nil {
			s.t.Fatal(err)
		}
		if err := s.p[p].h.Attach("x", s.in[p].payer); err != nil {
			s.t.Fatal(err)
		}
	}
	for _, hf := range s.retired {
		var err error
		if hf.conn, err = hf.payer.Connect(s.ctx, hf.to.h.Server().Addr()); err != nil {
			s.t.Fatal(err)
		}
		s.t.Cleanup(hf.conn.Close)
		if err := s.hostOf(hf).Retire(s.neighborOf(hf), hf.payer); err != nil {
			s.t.Fatal(err)
		}
	}
	var err error
	if s.custConn, err = s.cust.Connect(s.ctx, s.x.h.Server().Addr()); err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(s.custConn.Close)
	s.step()
}

// hostOf is the host a payer half belongs to; neighborOf the neighbor name
// it pays there.
func (s *star) hostOf(hf *starHalf) *Host {
	if hf.to == s.x {
		return s.p["p1"].h
	}
	return s.x.h
}

func (s *star) neighborOf(hf *starHalf) string {
	if hf.to == s.x {
		return "x"
	}
	return hf.to.name
}

// restart stops every process and starts it again from its state files.
func (s *star) restart() {
	s.t.Helper()
	for _, hf := range append(s.halves(), s.retired...) {
		hf.conn.Close()
	}
	s.custConn.Close()
	for _, n := range s.nodes() {
		n.h.Close()
	}
	var err error
	for _, hf := range append(s.halves(), s.retired...) {
		if hf.payer, err = Restore(s.ctx, hf.pcfg); err != nil {
			s.t.Fatal(err)
		}
	}
	if s.cust, err = Restore(s.ctx, s.custCfg); err != nil {
		s.t.Fatal(err)
	}
	s.start()
}

func (s *star) nodes() []*starNode {
	out := []*starNode{s.x}
	for _, p := range starPeers {
		out = append(out, s.p[p])
	}
	return out
}

func (s *star) halves() []*starHalf {
	var out []*starHalf
	for _, p := range starPeers {
		out = append(out, s.out[p], s.in[p])
	}
	return out
}

// quiesce is quiesceLanes for the star, where one server holds several
// lanes: each server's counters (summed over its connections) are matched
// against the sum of the links that dial it, two equal balanced readings
// in a row.
func (s *star) quiesce() {
	s.t.Helper()
	type group struct {
		sv    *Server
		links []*Link
	}
	var gs []*group
	by := map[*Server]*group{}
	add := func(l *Link, sv *Server) {
		g := by[sv]
		if g == nil {
			g = &group{sv: sv}
			by[sv] = g
			gs = append(gs, g)
		}
		g.links = append(g.links, l)
	}
	for _, hf := range append(s.halves(), s.retired...) {
		add(hf.conn, hf.to.h.Server())
	}
	add(s.custConn, s.x.h.Server())
	read := func() []lane.Stats {
		out := make([]lane.Stats, 0, 2*len(gs))
		for _, g := range gs {
			var p lane.Stats
			for _, l := range g.links {
				st := l.Stats()
				p.Queued += st.Queued
				p.Written += st.Written
				p.Handled += st.Handled
			}
			out = append(out, p, g.sv.ConnStats())
		}
		return out
	}
	deadline, limited := s.t.Deadline()
	deadline = deadline.Add(-quiesceMargin)
	var prev []lane.Stats
	for {
		cur := read()
		ok := slices.Equal(prev, cur)
		for i := 0; ok && i < len(cur); i += 2 {
			p, q := cur[i], cur[i+1]
			ok = p.Queued == p.Written && q.Queued == q.Written && p.Written == q.Handled && q.Written == p.Handled
		}
		if ok {
			return
		}
		if limited && time.Now().After(deadline) {
			s.t.Fatalf("star not quiescent %s before the run's deadline (links, server per server): %+v", quiesceMargin, cur)
		}
		prev = cur
		time.Sleep(time.Millisecond)
	}
}

// step runs every channel's step, then each host's net steps, neighbor by
// neighbor, each followed to quiet lanes (so the outcome does not depend on
// the scheduler, as netLink.step), three times.
func (s *star) step() {
	s.t.Helper()
	for i := 0; i < 3; i++ {
		for _, n := range s.nodes() {
			n.h.StepChannels(s.ctx)
		}
		s.cust.Step(s.ctx)
		s.quiesce()
		for _, n := range s.nodes() {
			for _, v := range n.h.Neighbors() {
				if err := n.h.StepNeighbor(s.ctx, v.Name); err != nil && !errors.Is(err, ErrNotYet) {
					s.t.Fatalf("%s: neighbor %s: %v", n.name, v.Name, err)
				}
				s.quiesce()
			}
		}
	}
}

// linkReading is a flow5-v1 reading of one flow on link at a cumulative.
func linkReading(link string, c *contract.Contract, n, cum, delta uint64) meter.Reading {
	start, end, _ := summary.PeriodBounds(c, n)
	lf := leaf.Flow5V1{BytesAB: delta, BytesABCumulative: cum, Dst: "2001:db8::b:1", Src: "2001:db8::a:1", Link: link,
		Proto: 6, Sport: 40000, Dport: 9000, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()), SchemaID: leaf.SchemaFlow5V1}
	return meter.Reading{Subject: link, Direction: leaf.DirEgress, PeriodStart: start, PeriodEnd: end, Units: delta, UnitsCum: cum,
		Epoch: 1, RecordID: fmt.Sprintf("%s/%d", link, n), Leaves: []meter.Sample{{Leaf: lf, Cumulative: true}}}
}

// next meters one period: bytes[half link] on each net half (both ends),
// cust bytes on the customer's channel (both ends), then closes it.
func (s *star) next(bytes map[string]uint64, cust uint64) {
	s.t.Helper()
	s.period++
	n := s.period
	for _, hf := range s.halves() {
		b := bytes[hf.link]
		hf.cum += b
		for _, st := range []*Station{hf.payer, hf.paid(s.t)} {
			if _, err := st.Ingest(linkReading(hf.link, hf.c, n, hf.cum, b)); err != nil {
				s.t.Fatal(err)
			}
		}
	}
	c := s.cust.Contract()
	ps, pe, _ := summary.PeriodBounds(c, n)
	for _, side := range []struct {
		name string
		st   *Station
	}{{"payee", s.custPaid()}, {"payer", s.cust}} {
		s.custCum[side.name] += cust
		w := &meter.UsageWire{
			ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: cust, BytesTotal: s.custCum[side.name], Epoch: 1,
			RecordID: fmt.Sprintf("%s-%d", side.name, n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
			Classes: map[string]meter.ClassVolume{"tx": {Bytes: cust}},
		}
		rd, ok, err := meter.UsageRecordConfig{Contract: c, EdgeID: "lab-edge-1"}.Map(w, 0)
		if err != nil || !ok {
			s.t.Fatalf("map: %v", err)
		}
		if _, err := side.st.Ingest(rd); err != nil {
			s.t.Fatal(err)
		}
	}
	s.clock.Set(pe.Add(3 * time.Second))
	s.step()
}

func (s *star) custPaid() *Station {
	s.t.Helper()
	st := s.x.h.Server().Station(s.cust.Channel().String())
	if st == nil {
		s.t.Fatal("X has no customer channel")
	}
	return st
}

// mine mines n empty blocks and steps.
func (s *star) mine(n int) {
	s.t.Helper()
	if err := s.chain.MineEmpty(n); err != nil {
		s.t.Fatal(err)
	}
	s.step()
}

// xAction is the action X's feed gives a neighbor's payer key.
func (s *star) xAction(key *keys.LocalDeriver) enforce.Action {
	s.t.Helper()
	ps, err := s.x.board.Payer(keys.PubKeyHex(key.IdentityKey()))
	if err != nil {
		s.t.Fatal(err)
	}
	return ps.Action
}

// settledThrough checks a link's ledgers agree on both stations through
// period n and every period with a payer is settled.
func (s *star) settledThrough(p string, n uint64) {
	s.t.Helper()
	x, ok1 := s.x.h.Link(p)
	q, ok2 := s.p[p].h.Link("x")
	if !ok1 || !ok2 {
		s.t.Fatalf("%s: not paired", p)
	}
	at := func(sv Sovereign) map[uint64]NetView {
		m := map[uint64]NetView{}
		for _, v := range sv.Ledger() {
			m[v.Period] = v
		}
		return m
	}
	lx, lq := at(x), at(q)
	for k := uint64(1); k <= n; k++ {
		vx, vq := lx[k], lq[k]
		if vx.Period != k || vq.Period != k || vx.Doc != vq.Doc || vx.Pos != vq.Pos || vx.Sat != vq.Sat {
			s.t.Fatalf("%s period %d: the stations disagree:\n%+v\n%+v", p, k, vx, vq)
		}
		if vx.Payer != "none" && (vx.State != netSettled || vq.State != netSettled || vx.Txid != vq.Txid) {
			s.t.Fatalf("%s period %d not settled on both:\n%+v\n%+v", p, k, vx, vq)
		}
	}
}

// TestHostThreeNeighbors: station X with two net-settle peers and one
// prepay customer. Each settles its own: the peers' periods by net
// transactions both stations agree on (the direction reversing on one),
// the customer by its prepay leg. A restart of every process keeps each
// channel's state and the channels carry on.
func TestHostThreeNeighbors(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	for _, v := range s.x.h.Neighbors() {
		want := contract.DisciplineNetSettle
		if v.Name == "c" {
			want = contract.DisciplinePrepay
			if v.Pays != "" || len(v.Paid) != 1 {
				t.Fatalf("customer: %+v", v)
			}
		} else if v.Pays == "" || len(v.Paid) != 1 {
			t.Fatalf("peer %s: %+v", v.Name, v)
		}
		if v.Discipline != want {
			t.Fatalf("%s: discipline %s", v.Name, v.Discipline)
		}
	}
	if in := s.out["p1"].payer.Info(); len(in.Legs) != 0 {
		t.Fatalf("a net-settle half opened a leg: %+v", in)
	}
	traffic := []map[string]uint64{
		{"link-x-p1": 900_000, "link-p1-x": 100_000, "link-x-p2": 100_000, "link-p2-x": 800_000},
		{"link-x-p1": 100_000, "link-p1-x": 900_000, "link-x-p2": 200_000, "link-p2-x": 700_000},
	}
	for _, tr := range traffic {
		s.next(tr, 2_000_000)
	}
	for _, p := range starPeers {
		s.settledThrough(p, 2)
	}
	ci, cq := s.cust.Info(), s.custPaid().Info()
	if ci.Reconciled != 2 || cq.Reconciled != 2 || ci.ActiveLeg != 1 || ci.BestCum != cq.BestCum || cq.Gate.Action != enforce.ActionFunded {
		t.Fatalf("customer: payer %+v payee %+v", ci, cq)
	}
	for _, d := range []*keys.LocalDeriver{s.p["p1"].d, s.p["p2"].d, keys.LabDeriver("star customer")} {
		if a := s.xAction(d); a != enforce.ActionFunded {
			t.Fatalf("X's feed: %s", a)
		}
	}
	before := map[string]int{}
	for _, p := range starPeers {
		x, _ := s.x.h.Link(p)
		before[p] = len(x.Ledger())
	}
	s.restart()
	for _, p := range starPeers {
		x, ok := s.x.h.Link(p)
		if !ok || len(x.Ledger()) != before[p] {
			t.Fatalf("%s after restart: paired %v, ledger %d want %d", p, ok, len(x.Ledger()), before[p])
		}
	}
	if got := s.cust.Info(); got.BestCum != ci.BestCum || got.Reconciled != 2 {
		t.Fatalf("customer after restart: %+v", got)
	}
	s.next(traffic[0], 2_000_000)
	for _, p := range starPeers {
		s.settledThrough(p, 3)
	}
	if got := s.custPaid().Info(); got.Reconciled != 3 || got.Gate.Action != enforce.ActionFunded {
		t.Fatalf("customer after the restart: %+v", got)
	}
}

// TestHostLapseIsolated: peer P1 owes X and withholds its payment. X's
// gate on P1 throttles and then lapses; P2 and the customer stay funded on
// X's feed and P2's link keeps settling; once P1 pays, it is funded again.
func TestHostLapseIsolated(t *testing.T) {
	t.Parallel()
	const sb = 2
	s := newStar(t, func(peer string, c *contract.Contract) {
		c.Enforcement.StaleWindows = 1
		c.Enforcement.SettleBlocks = sb
		c.Enforcement.LapseAction = contract.LapseDrop
	})
	p1, p2, cu := s.p["p1"].d, s.p["p2"].d, keys.LabDeriver("star customer")
	s.in["p1"].payer.SetWithhold(s.ctx, true)
	tr := map[string]uint64{"link-x-p1": 100_000, "link-p1-x": 900_000, "link-x-p2": 900_000, "link-p2-x": 100_000}
	s.next(tr, 2_000_000)
	gate := s.in["p1"].paid(t).Gate()
	seen := map[enforce.Action]bool{}
	for i := 0; i < 4*sb && gate.Status().State != enforce.StateLapsed; i++ {
		s.mine(1)
		seen[gate.Status().Action] = true
		if a, b := s.xAction(p2), s.xAction(cu); a != enforce.ActionFunded || b != enforce.ActionFunded {
			t.Fatalf("another neighbor is touched: p2 %s, customer %s", a, b)
		}
	}
	// X's own net payment to P2 mines at least six blocks (MineOnBroadcast),
	// so P1's deadline may pass in the period's own step: the throttle
	// stretch is TestNetSettleUnpaid's; here the lapse and its isolation.
	if st := gate.Status(); st.State != enforce.StateLapsed || st.Action != enforce.ActionDropped {
		t.Fatalf("P1 unpaid: %+v (seen %v)", st, seen)
	}
	if a, b := s.xAction(p2), s.xAction(cu); a != enforce.ActionFunded || b != enforce.ActionFunded {
		t.Fatalf("another neighbor is touched: p2 %s, customer %s", a, b)
	}
	if a := s.xAction(p1); a == enforce.ActionFunded {
		t.Fatalf("X's feed has P1 funded while lapsed")
	}
	s.settledThrough("p2", 1)
	if g := s.p["p1"].board.Gate(s.out["p1"].payer.Channel().String()); g == nil || g.Status().Action != enforce.ActionFunded {
		t.Fatal("P1's own gate on X is touched")
	}
	s.in["p1"].payer.SetWithhold(s.ctx, false)
	s.step()
	if st := gate.Status(); st.Action != enforce.ActionFunded {
		t.Fatalf("after P1 pays: %+v", st)
	}
	s.settledThrough("p1", 1)
}

// TestHostAdmission: X refuses a proposal from a key that is not its
// neighbor, a discipline not the neighbor's relation's (a peer's prepay, a
// customer's net-settle), a schedule not the relation's, and a second net
// channel from a neighbor whose first is open.
func TestHostAdmission(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	other := *ex
	other.Prices = map[string]summary.Price{}
	for k, v := range ex.Prices {
		v.Sat++
		other.Prices[k] = v
	}
	oref, err := other.Ref()
	if err != nil {
		t.Fatal(err)
	}
	sch := map[string]*summary.Schedule{ref: ex, oref: &other}
	s.x.h.Server().cfg.Schedules[oref] = &other
	cases := []struct {
		name, from, discipline, ref, want string
	}{
		{"stranger", "star stranger", contract.DisciplineNetSettle, ref, RefuseNotNeighbor},
		{"peer prepay", "star p1", contract.DisciplinePrepay, ref, RefuseDiscipline},
		{"customer net-settle", "star customer", contract.DisciplineNetSettle, ref, RefuseDiscipline},
		{"wrong rate", "star customer", contract.DisciplinePrepay, oref, RefuseRate},
		{"second net channel", "star p2", contract.DisciplineNetSettle, ref, RefuseNeighborHasOpen},
	}
	for i, tc := range cases {
		d := keys.LabDeriver(tc.from)
		var c *contract.Contract
		if tc.discipline == contract.DisciplineNetSettle {
			c = summary.ExampleContractV4("admit "+tc.name, contract.SchemaFlow5V1, []string{fmt.Sprintf("link-admit-%d", i)}, []string{contract.DirEgress})
		} else {
			c = summary.ExampleContract("admit "+tc.name, contract.SchemaUsageV1, []string{fmt.Sprintf("cu_admit%08d", i)}, []string{contract.DirEgress})
		}
		c.Arrangement.Discipline = tc.discipline
		c.Pricing.RateScheduleRef = tc.ref
		c.Parties.Payer.IdentityKey = keys.PubKeyHex(d.IdentityKey())
		c.Parties.Payee.IdentityKey = keys.PubKeyHex(s.x.d.IdentityKey())
		_, got, why := s.propose(s.x.h, d, c, sch)
		if got != StatusRejected || why != tc.want {
			t.Fatalf("%s: %s %q, want rejected %q", tc.name, got, why, tc.want)
		}
	}
	if n := len(s.x.h.Server().Stations()); n != 3 {
		t.Fatalf("X holds %d channels", n)
	}
}

// propose has d propose c to host h and returns the payer and its answer.
func (s *star) propose(h *Host, d *keys.LocalDeriver, c *contract.Contract, sch map[string]*summary.Schedule) (*Station, string, string) {
	s.t.Helper()
	cfg := s.custCfg
	cfg.Deriver, cfg.Contract, cfg.StatePath = d, c, ""
	if sch != nil {
		cfg.Schedules = sch
	}
	cfg.NetSettle = c.NetSettle()
	cfg.Wallet = &LabWallet{D: d, F: s.custCfg.Wallet.(*LabWallet).F}
	py, err := NewPayer(cfg)
	if err != nil {
		s.t.Fatal(err)
	}
	ln, err := py.Connect(s.ctx, h.Server().Addr())
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(ln.Close)
	if err := py.WaitFor(s.ctx, func(in Info) bool { return in.Status != StatusProposed }); err != nil {
		s.t.Fatal(err)
	}
	py.mu.Lock()
	defer py.mu.Unlock()
	return py, py.snap.Status, py.snap.RejectReason
}

// renewed is a copy of c on a fresh channel id.
func renewed(t *testing.T, c *contract.Contract) *contract.Contract {
	t.Helper()
	c2 := *c
	id, err := keys.NewChannelID()
	if err != nil {
		t.Fatal(err)
	}
	c2.ChannelID = id.String()
	return &c2
}

// TestHostRepairAfterPaidCloses: the paid half of P1's link closes alone.
// The pairing holds it (the close completes on it) while P1 has no other
// net channel; X refuses a new one whose period terms differ from its own
// payer half's, accepts a mirror, and pairs its payer half with that
// without a restart. Neighbors lists only the open channel.
func TestHostRepairAfterPaidCloses(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	old := s.in["p1"].paid(t)
	old.mu.Lock()
	old.snap.Closed = true
	old.mu.Unlock()
	if sv, ok := s.x.h.Link("p1"); !ok || sv.Paid != old {
		t.Fatal("the closed paid half is no longer paired while no other is open")
	}
	d := s.p["p1"].d
	bad := renewed(t, s.in["p1"].c)
	bad.Settlement.IntervalSec *= 2
	if _, got, why := s.propose(s.x.h, d, bad, nil); got != StatusRejected || why != RefuseTermsNotMirror {
		t.Fatalf("terms not mirrored: %s %q", got, why)
	}
	py, got, why := s.propose(s.x.h, d, renewed(t, s.in["p1"].c), nil)
	if got != StatusAccepted {
		t.Fatalf("mirror: %s %q", got, why)
	}
	if err := s.x.h.StepNeighbor(s.ctx, "p1"); err != nil {
		t.Fatal(err)
	}
	sv, ok := s.x.h.Link("p1")
	if !ok || sv.Paid.Channel() != py.Channel() {
		t.Fatalf("not paired with the new channel: %v", ok)
	}
	for _, v := range s.x.h.Neighbors() {
		if v.Name == "p1" && (len(v.Paid) != 1 || v.Paid[0] != py.Channel().String()) {
			t.Fatalf("p1's open channels: %v", v.Paid)
		}
	}
}

// TestHostClosedHalfRetires: once both halves of P1's link have closed,
// the closed payer half is no longer the mirror a new net channel must
// match; a new payer half attached in its place retires the old link,
// which the host keeps stepping while its ledger has a period not final.
func TestHostClosedHalfRetires(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	oldPays, oldPaid := s.out["p1"].payer, s.in["p1"].paid(t)
	for _, st := range []*Station{oldPays, oldPaid} {
		st.mu.Lock()
		st.snap.Closed = true
		st.mu.Unlock()
	}
	other := renewed(t, s.in["p1"].c)
	other.Settlement.IntervalSec *= 2
	py, got, why := s.propose(s.x.h, s.p["p1"].d, other, nil)
	if got != StatusAccepted {
		t.Fatalf("terms after the payer half closed: %s %q", got, why)
	}
	// An open period on the old ledger keeps the old link stepping.
	oldPays.mu.Lock()
	if oldPays.snap.Net == nil {
		oldPays.snap.Net = map[uint64]*netRec{}
	}
	oldPays.snap.Net[99] = &netRec{Period: 99, State: netAwait}
	oldPays.mu.Unlock()
	nc := renewed(t, s.out["p1"].c)
	nc.Settlement.IntervalSec = other.Settlement.IntervalSec
	pc := s.out["p1"].pcfg
	pc.Contract, pc.StatePath = nc, ""
	np, err := NewPayer(pc)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.x.h.Attach("p1", np); err != nil {
		t.Fatal(err)
	}
	retired := func() int {
		for _, v := range s.x.h.Neighbors() {
			if v.Name == "p1" {
				return len(v.Retired)
			}
		}
		return -1
	}
	if n := retired(); n != 1 {
		t.Fatalf("retired %d", n)
	}
	oldPays.mu.Lock()
	delete(oldPays.snap.Net, 99)
	oldPays.mu.Unlock()
	_ = s.x.h.StepNeighbor(s.ctx, "p1")
	if n := retired(); n != 0 {
		t.Fatalf("retired %d once final", n)
	}
	if sv, ok := s.x.h.Link("p1"); !ok || sv.Paid.Channel() != py.Channel() || sv.Pays != np {
		t.Fatal("the new halves are not paired")
	}
}

// rotate replaces a payer half with a new one on a fresh channel and state
// file, its contract effective from start (so the old and new links do not
// mirror each other), attached where the old one was; the old half is kept
// as retired.
func (s *star) rotate(hf *starHalf, start time.Time) *starHalf {
	s.t.Helper()
	c := renewed(s.t, hf.c)
	c.EffectiveFrom = canon.FormatTime(start)
	pcfg := hf.pcfg
	pcfg.Contract = c
	pcfg.StatePath = strings.TrimSuffix(hf.pcfg.StatePath, ".json") + "-2.json"
	py, err := NewPayer(pcfg)
	if err != nil {
		s.t.Fatal(err)
	}
	nh := &starHalf{link: hf.link, c: c, pcfg: pcfg, payer: py, to: hf.to}
	if err := s.hostOf(hf).Attach(s.neighborOf(hf), py); err != nil {
		s.t.Fatal(err)
	}
	s.retired = append(s.retired, hf)
	return nh
}

// TestHostRotation: P1 pays its period-1 debt to X, and the payment is not
// mined yet (P1: sent, X: awaiting the proof) when both close the link.
// Each station rotates its payer half to a new channel; the old links are
// retired. Eight concurrent net steps of one neighbor are safe; a retired
// link added while a step holds the list is kept. After a restart of every
// process, with the old halves retired from their state files, the
// payment is mined and the old period settles on both stations through
// the retired links' own steps.
func TestHostRotation(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	p1in := s.in["p1"].payer
	p1in.mu.Lock()
	p1in.cfg.Policy.MineOnBroadcast = false
	p1in.mu.Unlock()
	s.next(map[string]uint64{"link-p1-x": 900_000}, 1_000_000)
	x, _ := s.x.h.Link("p1")
	q, _ := s.p["p1"].h.Link("x")
	for _, sv := range []Sovereign{x, q} {
		if err := sv.Close(s.ctx, "rotate"); err != nil {
			t.Fatal(err)
		}
	}
	s.next(map[string]uint64{}, 1_000_000)
	open := func(sv Sovereign) map[uint64]string {
		sv.Pays.mu.Lock()
		defer sv.Pays.mu.Unlock()
		out := map[uint64]string{}
		for p, r := range sv.Pays.snap.Net {
			out[p] = r.State
		}
		return out
	}
	if !x.Pays.Info().Closed || !q.Pays.Info().Closed || open(x)[1] != netAwait || open(q)[1] != netSent {
		t.Fatalf("before the rotation: closed %v %v, X %v, P1 %v", x.Pays.Info().Closed, q.Pays.Info().Closed, open(x), open(q))
	}
	start, _, _ := summary.PeriodBounds(s.out["p1"].c, s.period+1)
	s.out["p1"] = s.rotate(s.out["p1"], start)
	s.in["p1"] = s.rotate(s.in["p1"], start)
	for _, hf := range []*starHalf{s.out["p1"], s.in["p1"]} {
		var err error
		if hf.conn, err = hf.payer.Connect(s.ctx, hf.to.h.Server().Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(hf.conn.Close)
	}
	s.quiesce()
	view := func() []RetiredView {
		for _, v := range s.x.h.Neighbors() {
			if v.Name == "p1" {
				return v.Retired
			}
		}
		return nil
	}
	if rv := view(); len(rv) != 1 || rv[0].Open[1] != netAwait || rv[0].Pays != x.Pays.Channel().String() {
		t.Fatalf("X's retired links: %+v", rv)
	}
	// Eight net steps of one neighbor at once: none overlaps another. The
	// hook holds each step inside for a while, watching for a second one
	// to arrive; with the per-neighbor lock none can. The bound only ends
	// the watch: a slow run can miss an overlap, never invent one.
	var inside, overlaps atomic.Int32
	s.x.h.midStep = func(string) {
		if inside.Add(1) > 1 {
			overlaps.Add(1)
		}
		for end := time.Now().Add(100 * time.Millisecond); time.Now().Before(end) && overlaps.Load() == 0; {
			time.Sleep(time.Millisecond)
		}
		inside.Add(-1)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.x.h.StepNeighbor(s.ctx, "p1"); err != nil && !errors.Is(err, ErrNotYet) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	s.x.h.midStep = nil
	if n := overlaps.Load(); n != 0 {
		t.Fatalf("%d net steps of one neighbor overlapped", n)
	}
	s.quiesce()
	// A retired link added while a step holds the list is kept.
	h := s.x.h
	h.midStep = func(string) {
		h.mu.Lock()
		n := h.byName["p1"]
		n.retired = append(n.retired, n.retired[0])
		h.mu.Unlock()
	}
	_ = h.StepNeighbor(s.ctx, "p1")
	h.midStep = nil
	if rv := view(); len(rv) != 2 {
		t.Fatalf("an addition during the step was lost: %d", len(rv))
	}
	h.mu.Lock()
	h.byName["p1"].retired = h.byName["p1"].retired[:1]
	h.mu.Unlock()
	s.quiesce()

	s.restart()
	if rv := view(); len(rv) != 1 || rv[0].Open[1] != netAwait {
		t.Fatalf("after the restart: %+v", rv)
	}
	if _, err := s.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20 && (len(view()) > 0 || !LedgerFinal(s.retired[1].payer)); i++ {
		s.mine(1)
	}
	if rv := view(); len(rv) != 0 {
		t.Fatalf("the old period did not settle on X: %+v", rv)
	}
	if !LedgerFinal(s.retired[1].payer) {
		t.Fatal("the old period did not settle on P1")
	}
	for _, hf := range s.retired {
		hf.payer.mu.Lock()
		var st string
		for _, r := range hf.payer.snap.NetDone {
			if r.Period == 1 {
				st = r.State
			}
		}
		hf.payer.mu.Unlock()
		if st != netSettled {
			t.Fatalf("%s: period 1 %q", hf.link, st)
		}
	}
}

// TestHostRetireGuards: Retire refuses a half that is the attached one,
// open, another station's, a payee half, or one that pays another key; a
// closed half whose ledger is final is not kept. The paid half it pairs
// with excludes the one paired with the attached half and those other
// retired links hold, and two mirrors left over are refused.
func TestHostRetireGuards(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	h := s.x.h
	p1 := s.p["p1"].d
	setClosed := func(st *Station) {
		st.mu.Lock()
		st.snap.Closed = true
		st.mu.Unlock()
	}
	// half is a closed payer half of X to P1 mirroring P1's half, with a
	// period not final unless final.
	half := func(d *keys.LocalDeriver, final bool) *Station {
		c := renewed(t, s.out["p1"].c)
		c.Parties.Payer.IdentityKey = keys.PubKeyHex(d.IdentityKey())
		pc := s.out["p1"].pcfg
		pc.Deriver, pc.Contract, pc.StatePath = d, c, ""
		pc.Wallet = &LabWallet{D: d, F: s.custCfg.Wallet.(*LabWallet).F}
		st, err := NewPayer(pc)
		if err != nil {
			t.Fatal(err)
		}
		setClosed(st)
		if !final {
			st.mu.Lock()
			if st.snap.Net == nil {
				st.snap.Net = map[uint64]*netRec{}
			}
			st.snap.Net[1] = &netRec{Period: 1, State: netAwait}
			st.mu.Unlock()
		}
		return st
	}
	retired := func() int {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.byName["p1"].retired)
	}
	refuse := func(name string, st *Station) {
		t.Helper()
		if err := h.Retire("p1", st); !errors.Is(err, ErrConfig) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	// Final ledgers: each check alone stands between these and a quiet nil.
	refuse("another station's half", half(keys.LabDeriver("star customer"), true))
	refuse("a payee half", func() *Station { st := s.in["p1"].paid(t); setClosed(st); return st }())
	setClosed(s.out["p2"].payer)
	refuse("a half to another neighbor", s.out["p2"].payer)
	if err := h.Retire("p1", half(s.x.d, true)); err != nil || retired() != 0 {
		t.Fatalf("a final half: %v, %d retired", err, retired())
	}
	// P1's old paid half (paired with the attached half) is closed: P1
	// may open another, which mirrors too.
	propose := func() *Station {
		t.Helper()
		py, got, why := s.propose(h, p1, renewed(t, s.in["p1"].c), nil)
		if got != StatusAccepted {
			t.Fatalf("propose: %s %q", got, why)
		}
		return h.Server().Station(py.Channel().String())
	}
	second := propose()
	// With a free mirror, only the guard refuses these.
	open := half(s.x.d, false)
	open.mu.Lock()
	open.snap.Closed = false
	open.mu.Unlock()
	refuse("an open half", open)
	attached := s.out["p1"].payer
	setClosed(attached)
	attached.mu.Lock()
	attached.snap.Net = map[uint64]*netRec{1: {Period: 1, State: netAwait}}
	attached.mu.Unlock()
	refuse("the attached half", attached)
	r1 := half(s.x.d, false)
	if err := h.Retire("p1", r1); err != nil || retired() != 1 || h.byName["p1"].retired[0].Paid != second {
		t.Fatalf("r1 pairs with the one free mirror: %v", err)
	}
	setClosed(second)
	third := propose()
	r2 := half(s.x.d, false)
	if err := h.Retire("p1", r2); err != nil || retired() != 2 || h.byName["p1"].retired[1].Paid != third {
		t.Fatalf("r2 pairs with the mirror r1 does not hold: %v", err)
	}
	setClosed(third)
	propose()
	h.mu.Lock()
	h.byName["p1"].retired = nil // free second and third again
	h.mu.Unlock()
	if err := h.Retire("p1", half(s.x.d, false)); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "3 paid halves") {
		t.Fatalf("several mirrors: %v", err)
	}
}

// TestHostAttachFresh: on a host with nothing attached, Attach refuses
// another neighbor's half, another station's half and a prepay half.
func TestHostAttachFresh(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	cfg := s.x.cfg
	cfg.StateDir = ""
	fresh, err := NewHost(s.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	payer := func(d *keys.LocalDeriver, c *contract.Contract) *Station {
		pc := s.out["p1"].pcfg
		pc.Deriver, pc.Contract, pc.StatePath, pc.NetSettle = d, c, "", c.NetSettle()
		pc.Wallet = &LabWallet{D: d, F: s.custCfg.Wallet.(*LabWallet).F}
		st, err := NewPayer(pc)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	cd := keys.LabDeriver("star customer")
	stranger := renewed(t, s.out["p1"].c)
	stranger.Parties.Payer.IdentityKey = keys.PubKeyHex(cd.IdentityKey())
	prepay := summary.ExampleContract("fresh prepay", contract.SchemaUsageV1, []string{"cu_fresh0000001"}, []string{contract.DirEgress})
	prepay.Parties.Payer.IdentityKey = keys.PubKeyHex(s.x.d.IdentityKey())
	prepay.Parties.Payee.IdentityKey = keys.PubKeyHex(s.p["p1"].d.IdentityKey())
	for _, tc := range []struct {
		name string
		st   *Station
	}{
		{"another neighbor's half", s.out["p2"].payer},
		{"another station's half", payer(cd, stranger)},
		{"a prepay half", payer(s.x.d, prepay)},
	} {
		if err := fresh.Attach("p1", tc.st); !errors.Is(err, ErrConfig) {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
	if err := fresh.Attach("p1", s.out["p1"].payer); err != nil {
		t.Fatal(err)
	}
}

// TestHostStepErrors: a neighbor's step error comes out of Host.Step and
// reaches Run's onErr, named by the neighbor.
func TestHostStepErrors(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	h := s.x.h
	h.mu.Lock()
	n := h.byName["p1"]
	keep := n.pays
	n.pays = s.out["p2"].payer // not the mirror of P1's half
	h.mu.Unlock()
	if err := h.Step(s.ctx); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "neighbor p1") {
		t.Fatalf("Step: %v", err)
	}
	ctx, cancel := context.WithCancel(s.ctx)
	got := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		done <- h.Run(ctx, time.Millisecond, func(err error) {
			select {
			case got <- err:
			default:
			}
		})
	}()
	err := <-got
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run: %v", err)
	}
	if !strings.Contains(err.Error(), "neighbor p1") {
		t.Fatalf("onErr: %v", err)
	}
	h.mu.Lock()
	n.pays = keep
	h.mu.Unlock()
}

// TestHostCallerPolicy: the caller's Policy.AcceptContract still decides
// after the host's own checks pass.
func TestHostCallerPolicy(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	cfg := s.x.cfg
	cfg.StateDir = t.TempDir()
	cfg.Payee.Board = enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, s.clock.Now)
	cfg.Payee.Policy.AcceptContract = func(*contract.Contract) (string, *contract.Contract) { return "not_today", nil }
	yd := keys.LabDeriver("star y")
	cfg.Payee.Deriver = yd
	y, err := NewHost(s.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer y.Close()
	if err := y.Server().Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	c := renewed(t, s.cust.Contract())
	c.Parties.Payee.IdentityKey = keys.PubKeyHex(yd.IdentityKey())
	if _, got, why := s.propose(y, keys.LabDeriver("star customer"), c, nil); got != StatusRejected || why != "not_today" {
		t.Fatalf("caller policy: %s %q", got, why)
	}
}

// TestHostConfigRefusals: NewHost and Attach refuse every malformed
// neighbor and every payer half that is not this station's net-settle
// half to that neighbor.
func TestHostConfigRefusals(t *testing.T) {
	t.Parallel()
	self := keys.LabDeriver("refuse self")
	k1, k2 := keys.LabDeriver("refuse one").IdentityKey(), keys.LabDeriver("refuse two").IdentityKey()
	base := Config{Deriver: self, Schedules: map[string]*summary.Schedule{}, Chain: nil}
	for _, tc := range []struct {
		name string
		ns   []Neighbor
	}{
		{"no name", []Neighbor{{Key: k1, Relation: RelationPeer}}},
		{"no key", []Neighbor{{Name: "a", Relation: RelationPeer}}},
		{"bad relation", []Neighbor{{Name: "a", Key: k1, Relation: "friend"}}},
		{"standing peer", []Neighbor{{Name: "a", Key: k1, Relation: RelationPeer, Standing: true}}},
		{"self", []Neighbor{{Name: "a", Key: self.IdentityKey(), Relation: RelationPeer}}},
		{"name twice", []Neighbor{{Name: "a", Key: k1, Relation: RelationPeer}, {Name: "a", Key: k2, Relation: RelationPeer}}},
		{"key twice", []Neighbor{{Name: "a", Key: k1, Relation: RelationPeer}, {Name: "b", Key: k1, Relation: RelationPeer}}},
	} {
		if _, err := NewHost(context.Background(), HostConfig{Payee: base, Neighbors: tc.ns}); !errors.Is(err, ErrConfig) {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
	if _, err := NewHost(context.Background(), HostConfig{}); !errors.Is(err, ErrConfig) {
		t.Fatalf("no deriver: %v", err)
	}
	for _, n := range []Neighbor{
		{Relation: RelationCustomer},
		{Relation: RelationCustomer, Standing: true},
		{Relation: RelationProvider},
		{Relation: RelationPeer},
	} {
		want := contract.DisciplineNetSettle
		if n.Relation == RelationCustomer && !n.Standing {
			want = contract.DisciplinePrepay
		}
		if n.Discipline() != want {
			t.Fatalf("%+v: %s", n, n.Discipline())
		}
	}

	s := newStar(t, nil)
	x := s.x.h
	p1in, p1out, p2out := s.in["p1"].payer, s.out["p1"].payer, s.out["p2"].payer
	paid := s.in["p1"].paid(t)
	for _, tc := range []struct {
		name, neighbor string
		st             *Station
	}{
		{"unknown neighbor", "nobody", p1out},
		{"nil station", "p1", nil},
		{"payee station", "p1", paid},
		{"prepay customer", "c", p1out},
		{"prepay half", "p1", s.cust},
		{"another station's half", "p1", p1in},
		{"another neighbor's half", "p1", p2out},
	} {
		if err := x.Attach(tc.neighbor, tc.st); !errors.Is(err, ErrConfig) {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
	// Replacing an open half is refused; the same half again is not.
	other, err := NewPayer(func() Config { c := s.out["p1"].pcfg; c.StatePath = ""; return c }())
	if err != nil {
		t.Fatal(err)
	}
	if err := x.Attach("p1", other); !errors.Is(err, ErrConfig) {
		t.Fatalf("replace an open half: %v", err)
	}
	if err := x.Attach("p1", p1out); err != nil {
		t.Fatal(err)
	}
	if err := x.StepNeighbor(s.ctx, "nobody"); !errors.Is(err, ErrConfig) {
		t.Fatalf("step an unknown neighbor: %v", err)
	}
	if err := x.StepNeighbor(s.ctx, "c"); err != nil {
		t.Fatalf("a prepay neighbor has no net step: %v", err)
	}
	if err := x.Run(s.ctx, 0, nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("run every 0: %v", err)
	}
}

// TestHostRunLoop: the daemon loop steps the station until its context
// ends, and a neighbor whose link is not yet paired is no error.
func TestHostRunLoop(t *testing.T) {
	t.Parallel()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	h, err := NewHost(context.Background(), HostConfig{
		Payee:     Config{Deriver: keys.LabDeriver("run self"), Schedules: map[string]*summary.Schedule{ref: ex}, Chain: &labchain.Client{}},
		Neighbors: []Neighbor{{Name: "a", Key: keys.LabDeriver("run a").IdentityKey(), Relation: RelationPeer}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- h.Run(ctx, time.Millisecond, func(err error) { t.Error(err) })
	}()
	// The loop has stepped once the unpaired link says why (no wall-clock
	// bound: the run's own deadline is the limit).
	for {
		if v := h.Neighbors(); len(v) == 1 && v[0].LastErr != "" {
			if !strings.Contains(v[0].LastErr, "no payer half") {
				t.Fatalf("an unpaired link: %+v", v)
			}
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// TestHostSoak is a seeded fault model of the star: random traffic both
// ways on every link and on the customer's channel, random stretches in
// which one peer withholds its payments, blocks mined at random, and
// restarts of every process from its state files. At every step: X's feed
// funds every neighbor that is not withholding (isolation), the customer
// stays funded, and the withholding peer is not funded once a period it
// owes is past its deadline (each seed reaches one). At the end, with every peer paying again, every
// link's ledgers agree on both stations and every period is settled.
// BFLOW_HOST_SEEDS=n runs n seeds (default 3; 1 with -short).
func TestHostSoak(t *testing.T) {
	t.Parallel()
	seeds := 3
	if testing.Short() || raceOn {
		seeds = 1
	}
	if v := os.Getenv("BFLOW_HOST_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatal(err)
		}
		seeds = n
	}
	for seed := 1; seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(seed), 0xb5))
			s := newStar(t, func(peer string, c *contract.Contract) {
				c.Enforcement.StaleWindows = 1
				c.Enforcement.SettleBlocks = 3
			})
			withholding, held := "", 0
			// checkHeld: a period the withholding peer owes, unpaid past
			// settle_blocks on X's base for it, has X's feed not funding it.
			checkHeld := func() {
				if withholding == "" {
					return
				}
				sv, ok := s.x.h.Link(withholding)
				if !ok {
					return
				}
				xIsA := sv.SideA()
				for _, v := range sv.Ledger() {
					if v.Payer == "none" || (v.Payer == "a") == xIsA || v.State == netSettled || v.Sat == 0 {
						continue
					}
					sv.Pays.mu.Lock()
					hp := sv.Pays.snap.NetTips[v.Period]
					sv.Pays.mu.Unlock()
					if hp == 0 || s.chain.Height() < hp+3 {
						continue
					}
					if a := s.xAction(s.p[withholding].d); a == enforce.ActionFunded {
						t.Fatalf("period %d: %s owes period %d past its deadline and X's feed funds it", s.period, withholding, v.Period)
					}
					held++
				}
			}
			release := func() {
				s.mine(4)
				checkHeld()
				s.in[withholding].payer.SetWithhold(s.ctx, false)
				withholding = ""
			}
			periods := 8 + rng.IntN(5)
			for k := 0; k < periods; k++ {
				switch r := rng.IntN(10); {
				case r == 0:
					s.restart()
				case (r <= 2 || k == 1) && withholding == "":
					withholding = starPeers[rng.IntN(len(starPeers))]
					s.in[withholding].payer.SetWithhold(s.ctx, true)
				case r <= 4 && withholding != "":
					release()
				}
				tr := map[string]uint64{}
				for _, hf := range s.halves() {
					tr[hf.link] = uint64(rng.IntN(10)) * 100_000
				}
				if withholding != "" {
					// The withholding peer owes X every period.
					tr[s.in[withholding].link], tr[s.out[withholding].link] = 900_000, 0
				}
				s.next(tr, uint64(1+rng.IntN(3))*1_000_000)
				if b := rng.IntN(3); b > 0 {
					s.mine(b)
				}
				for _, p := range starPeers {
					if p != withholding {
						if a := s.xAction(s.p[p].d); a != enforce.ActionFunded {
							t.Fatalf("period %d: %s is not withholding (%q is) and X's feed says %s", s.period, p, withholding, a)
						}
					}
				}
				if a := s.xAction(keys.LabDeriver("star customer")); a != enforce.ActionFunded {
					t.Fatalf("period %d: the customer: %s", s.period, a)
				}
				checkHeld()
			}
			if withholding != "" {
				release()
			}
			if held == 0 {
				t.Fatal("no withholding stretch reached a deadline")
			}
			s.mine(1)
			s.step()
			for _, p := range starPeers {
				s.settledThrough(p, s.period)
				if a := s.xAction(s.p[p].d); a != enforce.ActionFunded {
					t.Fatalf("%s after the drain: %s", p, a)
				}
			}
		})
	}
}
