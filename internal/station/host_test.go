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
	closing  bool // what runs is closed when the test ends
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
		}
		if err := s.x.h.Attach(p, s.out[p].payer); err != nil {
			s.t.Fatal(err)
		}
		if err := s.p[p].h.Attach("x", s.in[p].payer); err != nil {
			s.t.Fatal(err)
		}
	}
	var err error
	if s.custConn, err = s.cust.Connect(s.ctx, s.x.h.Server().Addr()); err != nil {
		s.t.Fatal(err)
	}
	if !s.closing { // once, or the list keeps every start's stations
		s.closing = true
		s.t.Cleanup(func() {
			s.custConn.Close()
			for _, hf := range s.halves() {
				hf.conn.Close()
			}
			for _, n := range s.nodes() {
				n.h.Close()
			}
		})
	}
	s.step()
}

// restart stops every process and starts it again from its state files.
func (s *star) restart() {
	s.t.Helper()
	for _, hf := range s.halves() {
		hf.conn.Close()
	}
	s.custConn.Close()
	for _, n := range s.nodes() {
		n.h.Close()
	}
	var err error
	for _, hf := range s.halves() {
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
	for _, hf := range s.halves() {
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

// TestHostOneChannelAtATime: while X's payer half to P1 has a period not
// final, open or closed, X refuses any new net channel from P1
// (previous_channel_not_settled); the pairing is recorded in the payer
// half's state and does not move to another channel. Once the ledger is
// final, a new channel is admitted (and refused when its terms do not
// mirror an open payer half). Two open net channels from one neighbor are
// never paired.
func TestHostOneChannelAtATime(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	pays, old := s.out["p1"].payer, s.in["p1"].paid(t)
	pays.mu.Lock()
	rec := pays.snap.NetPaid
	pays.mu.Unlock()
	if rec != old.Channel().String() {
		t.Fatalf("pairing on file %q, want %s", rec, old.Channel())
	}
	d := s.p["p1"].d
	setNet := func(st *Station, open bool) {
		st.mu.Lock()
		st.snap.Net = nil
		if open {
			st.snap.Net = map[uint64]*netRec{1: {Period: 1, State: netAwait}}
		}
		st.mu.Unlock()
	}
	setClosed := func(st *Station, closed bool) {
		st.mu.Lock()
		st.snap.Closed = closed
		st.mu.Unlock()
	}
	for _, closed := range []bool{false, true} {
		setClosed(pays, closed)
		setClosed(old, closed)
		setNet(pays, true)
		if _, got, why := s.propose(s.x.h, d, renewed(t, s.in["p1"].c), nil); got != StatusRejected || why != RefuseNotSettled {
			t.Fatalf("closed %v, ledger not final: %s %q", closed, got, why)
		}
	}
	setNet(pays, false)
	bad := renewed(t, s.in["p1"].c)
	bad.Settlement.IntervalSec *= 2
	setClosed(pays, false)
	if _, got, why := s.propose(s.x.h, d, bad, nil); got != StatusRejected || why != RefuseTermsNotMirror {
		t.Fatalf("terms not mirrored: %s %q", got, why)
	}
	py, got, why := s.propose(s.x.h, d, renewed(t, s.in["p1"].c), nil)
	if got != StatusAccepted {
		t.Fatalf("mirror, ledger final: %s %q", got, why)
	}
	if sv, ok := s.x.h.Link("p1"); !ok || sv.Paid != old {
		t.Fatal("the pairing moved off the channel on file")
	}
	// A payer half with no pairing on file and two open net channels from
	// the neighbor pairs with neither.
	setClosed(old, false)
	pc := s.out["p1"].pcfg
	pc.Contract, pc.StatePath = renewed(t, s.out["p1"].c), ""
	np, err := NewPayer(pc)
	if err != nil {
		t.Fatal(err)
	}
	h := s.x.h
	setBound := func(v string) {
		old.mu.Lock()
		old.snap.NetPays = v
		old.mu.Unlock()
	}
	setBound("")
	h.mu.Lock()
	h.byName["p1"].pays = np
	_, perr := h.pair(h.byName["p1"])
	h.mu.Unlock()
	if !errors.Is(perr, ErrConfig) || !strings.Contains(perr.Error(), "2 open net channels") {
		t.Fatalf("two open channels: %v", perr)
	}
	// Bound to the old payer half, the old paid half is never taken by a
	// fresh one: it pairs with the new paid half only.
	setBound(pays.Channel().String())
	h.mu.Lock()
	sv, perr := h.pair(h.byName["p1"])
	h.mu.Unlock()
	if perr != nil || sv.Paid == old || sv.Paid.Channel() != py.Channel() {
		t.Fatalf("fresh half paired with %v: %v", sv.Paid, perr)
	}
}

// TestHostRestartKeepsPairing: P1's period-1 payment is not mined when both
// stations close the link (P1: sent, X: awaiting the proof). P1's new
// channel is refused while X's ledger is not final. After a restart of
// every process through NewHost and Restore, the old halves pair again
// (from the pairing on file), the payment is mined and period 1 settles
// on both; then P1's new channel is admitted.
func TestHostRestartKeepsPairing(t *testing.T) {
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
		if err := sv.Close(s.ctx, "change"); err != nil {
			t.Fatal(err)
		}
	}
	s.next(map[string]uint64{}, 1_000_000)
	state := func(sv Sovereign) string {
		sv.Pays.mu.Lock()
		defer sv.Pays.mu.Unlock()
		if r := sv.Pays.snap.Net[1]; r != nil {
			return r.State
		}
		return ""
	}
	if !x.Pays.Info().Closed || !q.Pays.Info().Closed || state(x) != netAwait || state(q) != netSent {
		t.Fatalf("closed %v %v, X %q, P1 %q", x.Pays.Info().Closed, q.Pays.Info().Closed, state(x), state(q))
	}
	oldPaid := x.Paid.Channel()
	if _, got, why := s.propose(s.x.h, s.p["p1"].d, renewed(t, s.in["p1"].c), nil); got != StatusRejected || why != RefuseNotSettled {
		t.Fatalf("new channel before settling: %s %q", got, why)
	}
	// A closed link with a period still awaiting proof keeps stepping on
	// the closed paid half named by net_paid, before and after a restart.
	if !x.Paid.Info().Closed {
		t.Fatal("the paid half should close with its payer half")
	}
	if err := s.x.h.StepNeighbor(s.ctx, "p1"); err != nil {
		t.Fatalf("step after close: %v", err)
	}
	if sv, ok := s.x.h.Link("p1"); !ok || sv.Paid != x.Paid {
		t.Fatal("the closed link lost its paid half")
	}
	s.restart()
	x, ok := s.x.h.Link("p1")
	if !ok || x.Paid.Channel() != oldPaid || !x.Paid.Info().Closed || state(x) != netAwait {
		t.Fatalf("after the restart: paired %v, %q", ok, state(x))
	}
	if err := s.x.h.StepNeighbor(s.ctx, "p1"); err != nil {
		t.Fatalf("step after the restart: %v", err)
	}
	if _, err := s.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	q, _ = s.p["p1"].h.Link("x")
	for i := 0; i < 20 && (!LedgerFinal(x.Pays) || !LedgerFinal(q.Pays)); i++ {
		s.mine(1)
	}
	for _, sv := range []Sovereign{x, q} {
		sv.Pays.mu.Lock()
		var st string
		for _, r := range sv.Pays.snap.NetDone {
			if r.Period == 1 {
				st = r.State
			}
		}
		sv.Pays.mu.Unlock()
		if st != netSettled {
			t.Fatalf("period 1: %q", st)
		}
	}
	if _, got, why := s.propose(s.x.h, s.p["p1"].d, renewed(t, s.in["p1"].c), nil); got != StatusAccepted {
		t.Fatalf("new channel once settled: %s %q", got, why)
	}
}

// TestHostClosedHalfMirror: once both halves of P1's link have closed,
// the closed payer half is no longer the mirror a new net channel must
// match. X does not replace its closed payer half while that half's
// ledger has a period not final (the host would never step it again),
// and does once it is final.
func TestHostClosedHalfMirror(t *testing.T) {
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
	if _, got, why := s.propose(s.x.h, s.p["p1"].d, other, nil); got != StatusAccepted {
		t.Fatalf("terms after the payer half closed: %s %q", got, why)
	}
	oldPays.mu.Lock()
	oldPays.snap.Net = map[uint64]*netRec{1: {Period: 1, State: netAwait}}
	oldPays.mu.Unlock()
	nc := renewed(t, s.out["p1"].c)
	nc.Settlement.IntervalSec = other.Settlement.IntervalSec
	pc := s.out["p1"].pcfg
	pc.Contract, pc.StatePath = nc, ""
	np, err := NewPayer(pc)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.x.h.Attach("p1", np); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "wait until the old channel settles") {
		t.Fatalf("replace a half not final: %v", err)
	}
	if sv, ok := s.x.h.Link("p1"); !ok || sv.Pays != oldPays || sv.Paid != oldPaid {
		t.Fatal("a closed link not final no longer holds its paid half")
	}
	oldPays.mu.Lock()
	oldPays.snap.Net = nil
	oldPays.mu.Unlock()
	if err := s.x.h.Attach("p1", np); err != nil {
		t.Fatal(err)
	}
	if sv, ok := s.x.h.Link("p1"); !ok || sv.Pays != np || sv.Paid == oldPaid {
		t.Fatal("the new halves are not paired")
	}
}

// TestHostStepSerialized: eight net steps of one neighbor at once never
// overlap. The hook holds each step inside for a while, watching for a
// second one to arrive; with the per-neighbor lock none can. The bound
// only ends the watch: a slow run can miss an overlap, never invent one.
func TestHostStepSerialized(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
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
	other := s.out["p2"].payer
	n.pays = other // not the mirror of P1's half
	h.mu.Unlock()
	other.mu.Lock()
	keepPaid := other.snap.NetPaid
	other.snap.NetPaid = s.in["p1"].paid(t).Channel().String()
	other.mu.Unlock()
	defer func() {
		other.mu.Lock()
		other.snap.NetPaid = keepPaid
		other.mu.Unlock()
	}()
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
	// bound of its own: the run's deadline, less quiesceMargin, is the limit).
	deadline, limited := t.Deadline()
	deadline = deadline.Add(-quiesceMargin)
	for {
		if v := h.Neighbors(); len(v) == 1 && v[0].LastErr != "" {
			if !strings.Contains(v[0].LastErr, "no payer half") {
				t.Fatalf("an unpaired link: %+v", v)
			}
			break
		}
		if limited && time.Now().After(deadline) {
			t.Fatalf("the loop did not step %s before the run's deadline: %+v", quiesceMargin, h.Neighbors())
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

// TestHostCloseCrashRecovers: a crash between the payer half's close save
// and the paid half's leaves the paid half open. The next step closes it,
// a fresh payer half is refused while it is open and never pairs with it,
// and the neighbor's new channel is admitted and paired with the fresh
// half; both pairings are on file at once, before any step.
func TestHostCloseCrashRecovers(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	h := s.x.h
	x, ok := h.Link("p1")
	if !ok {
		t.Fatal("not paired")
	}
	oldPaid := x.Paid
	x.Pays.mu.Lock()
	x.Pays.snap.Closed, x.Pays.snap.Net = true, nil
	if err := x.Pays.durableLocked(); err != nil {
		t.Fatal(err)
	}
	x.Pays.mu.Unlock()
	pc := s.out["p1"].pcfg
	pc.Contract, pc.StatePath = renewed(t, s.out["p1"].c), filepath.Join(t.TempDir(), "np.json")
	np, err := NewPayer(pc)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p1", np); err == nil || !strings.Contains(err.Error(), "still open") {
		t.Fatalf("attach while the paid half is open: %v", err)
	}
	if _, got, why := s.propose(h, s.p["p1"].d, renewed(t, s.in["p1"].c), nil); got != StatusRejected || why != RefuseNeighborHasOpen {
		t.Fatalf("propose while the paid half is open: %s %q", got, why)
	}
	s.restart() // its first step recovers
	h = s.x.h
	oldPaid = h.Server().Station(oldPaid.Channel().String())
	if oldPaid == nil || !oldPaid.Info().Closed {
		t.Fatal("the step after the restart did not close the paid half")
	}
	if err := h.Attach("p1", np); err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Link("p1"); ok {
		t.Fatal("the fresh half paired with no open channel")
	}
	np2, err := NewPayer(func() Config { c := pc; c.Contract, c.StatePath = renewed(t, s.out["p1"].c), ""; return c }())
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p1", np2); err == nil || !strings.Contains(err.Error(), "an open payer half is attached") {
		t.Fatalf("attach over an open, unpaired half: %v", err)
	}
	py, got, why := s.propose(h, s.p["p1"].d, renewed(t, s.in["p1"].c), nil)
	if got != StatusAccepted {
		t.Fatalf("new channel: %s %q", got, why)
	}
	sv, ok := h.Link("p1")
	if !ok || sv.Paid == oldPaid || sv.Paid.Channel() != py.Channel() {
		t.Fatalf("fresh half paired with %v", sv.Paid)
	}
	a, err := readState(pc.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	b, err := readState(sv.Paid.cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if a.Snap.NetPaid != py.Channel().String() || b.Snap.NetPays != np.Channel().String() {
		t.Fatalf("pairing on file: %q %q", a.Snap.NetPaid, b.Snap.NetPays)
	}
}

// TestHostPairedMissing: a payer half whose paired channel the server
// does not hold is a real error, not ErrNotYet.
func TestHostPairedMissing(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	pays := s.out["p1"].payer
	pays.mu.Lock()
	keep := pays.snap.NetPaid
	pays.snap.NetPaid = strings.Repeat("ab", 32)
	pays.mu.Unlock()
	err := s.x.h.StepNeighbor(s.ctx, "p1")
	pays.mu.Lock()
	pays.snap.NetPaid = keep
	pays.mu.Unlock()
	if !errors.Is(err, ErrConfig) || errors.Is(err, ErrNotYet) || !strings.Contains(err.Error(), "not held") {
		t.Fatalf("missing paired channel: %v", err)
	}
	// A recorded paid half bound to another payer half is refused.
	paid := s.in["p1"].paid(t)
	paid.mu.Lock()
	keep = paid.snap.NetPays
	paid.snap.NetPays = strings.Repeat("cd", 32)
	paid.mu.Unlock()
	err = s.x.h.StepNeighbor(s.ctx, "p1")
	paid.mu.Lock()
	paid.snap.NetPays = keep
	paid.mu.Unlock()
	if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "bound to payer half") {
		t.Fatalf("paid half bound elsewhere: %v", err)
	}
}

// TestHostClosePaidOfScope: ClosePaidOf closes only the paid half bound to
// the payer channel named; the current pair's open paid half and a paid
// half bound to another payer are left alone. A pairing field already set
// to another channel is refused.
func TestHostClosePaidOfScope(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	h := s.x.h
	cur := s.in["p1"].paid(t)
	other := s.in["p2"].paid(t)
	other.mu.Lock()
	other.snap.NetPays = strings.Repeat("ef", 32)
	other.mu.Unlock()
	if h.ClosePaidOf(strings.Repeat("01", 32)) || cur.Info().Closed || other.Info().Closed {
		t.Fatal("closed a paid half bound to another payer")
	}
	if h.ClosePaidOf("") {
		t.Fatal("closed on an empty id")
	}
	if !h.ClosePaidOf(strings.Repeat("ef", 32)) || !other.Info().Closed || cur.Info().Closed {
		t.Fatal("ClosePaidOf did not close exactly the bound half")
	}
	err := record(cur, func(sn *snapshot) *string { return &sn.NetPays }, strings.Repeat("02", 32))
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("re-recording another pairing: %v", err)
	}
}

// TestHostCloseNeighbor: the operator closes P1's link through the host
// while period 1's net payment is in flight (broadcast, not mined) and
// while a net step of P1 is running. The close waits for that step, the
// in-flight payment stays on the ledger, both halves close, and once mined
// every period through the final one settles on both stations at the net
// of the reconciled summaries: nothing more, nothing less. P2's link and
// the customer are untouched; a prepay neighbor, an unknown one and a
// second close are refused.
func TestHostCloseNeighbor(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	if err := s.x.h.CloseNeighbor(s.ctx, "c", ""); !errors.Is(err, ErrConfig) {
		t.Fatalf("prepay neighbor: %v", err)
	}
	if err := s.x.h.CloseNeighbor(s.ctx, "nobody", ""); !errors.Is(err, ErrConfig) {
		t.Fatalf("unknown neighbor: %v", err)
	}
	s.next(map[string]uint64{"link-x-p1": 300_000, "link-p1-x": 1_000_000}, 1_000_000)
	p1in := s.in["p1"].payer
	p1in.mu.Lock()
	p1in.cfg.Policy.MineOnBroadcast = false
	p1in.mu.Unlock()
	s.next(map[string]uint64{"link-p1-x": 900_000}, 1_000_000)
	x, _ := s.x.h.Link("p1")
	q, _ := s.p["p1"].h.Link("x")
	inFlight := func(sv Sovereign) bool {
		for _, v := range sv.Ledger() {
			if v.State == netSent || v.State == netAwait {
				return true
			}
		}
		return false
	}
	if !inFlight(x) || !inFlight(q) {
		t.Fatalf("no commitment in flight: %+v %+v", x.Ledger(), q.Ledger())
	}
	// A net step of P1 on X is running when the close arrives.
	entered, release := make(chan struct{}), make(chan struct{})
	s.x.h.midStep = func(string) {
		select {
		case entered <- struct{}{}:
			<-release
		default:
		}
	}
	stepDone := make(chan error, 1)
	go func() { stepDone <- s.x.h.StepNeighbor(s.ctx, "p1") }()
	<-entered
	closeDone := make(chan error, 1)
	go func() { closeDone <- s.x.h.CloseNeighbor(s.ctx, "p1", "change") }()
	select {
	case err := <-closeDone:
		t.Fatalf("the close ran inside a net step: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-stepDone; err != nil && !errors.Is(err, ErrNotYet) {
		t.Fatal(err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("close: %v", err)
	}
	s.x.h.midStep = nil
	if err := s.p["p1"].h.CloseNeighbor(s.ctx, "x", "change"); err != nil {
		t.Fatalf("peer close: %v", err)
	}
	// The final period ends and is recorded; then both halves close.
	s.next(map[string]uint64{}, 1_000_000)
	if !x.Pays.Info().Closed || !q.Pays.Info().Closed || !x.Paid.Info().Closed {
		t.Fatalf("closed: X pays %v, P1 pays %v, X paid %v", x.Pays.Info().Closed, q.Pays.Info().Closed, x.Paid.Info().Closed)
	}
	if err := s.x.h.CloseNeighbor(s.ctx, "p1", ""); !errors.Is(err, ErrNotYet) {
		t.Fatalf("second close: %v", err)
	}
	p1in.mu.Lock()
	p1in.cfg.Policy.MineOnBroadcast = true
	p1in.mu.Unlock()
	if _, err := s.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30 && (!LedgerFinal(x.Pays) || !LedgerFinal(q.Pays)); i++ {
		s.mine(1)
	}
	if !LedgerFinal(x.Pays) || !LedgerFinal(q.Pays) {
		t.Fatalf("ledgers not final: %+v %+v", x.Ledger(), q.Ledger())
	}
	// Every period through the last recorded one settled on both, and the
	// final cumulative position is the net of the reconciled summaries.
	var last uint64
	for _, v := range x.Ledger() {
		last = max(last, v.Period)
	}
	if last == 0 {
		t.Fatal("no period on the ledger")
	}
	s.settledThrough("p1", last)
	sum, err := x.Net(last)
	if err != nil {
		t.Fatal(err)
	}
	var pos int64
	for _, v := range x.Ledger() {
		if v.Period == last {
			pos = v.Pos
		}
	}
	if abs := uint64(max(pos, -pos)); abs != sum.NetSat {
		t.Fatalf("final position %d, the net of the summaries %+v", pos, sum)
	}
	if v, ok := s.x.h.Link("p2"); !ok || v.Pays.Info().Closed {
		t.Fatal("P2's link closed with P1's")
	}
	if s.custPaid().Info().Closed {
		t.Fatal("the customer's channel closed with P1's link")
	}
}

// TestHostCloseWaitHonorsContext: a close waiting for a step lock (the
// host's, then the neighbor's) gives up when its context ends, holding
// neither lock.
func TestHostCloseWaitHonorsContext(t *testing.T) {
	t.Parallel()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	h, err := NewHost(context.Background(), HostConfig{
		Payee:     Config{Deriver: keys.LabDeriver("wait self"), Schedules: map[string]*summary.Schedule{ref: ex}, Chain: &labchain.Client{}},
		Neighbors: []Neighbor{{Name: "a", Key: keys.LabDeriver("wait a").IdentityKey(), Relation: RelationPeer}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	n := h.byName["a"]
	for _, held := range []*sync.Mutex{&h.stepMu, &n.stepMu} {
		held.Lock()
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		t0 := time.Now()
		err := h.CloseNeighbor(ctx, "a", "")
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(t0) > 10*time.Second {
			t.Fatalf("close waiting on a held lock: %v after %s", err, time.Since(t0))
		}
		held.Unlock()
		if !h.stepMu.TryLock() || !n.stepMu.TryLock() {
			t.Fatal("a lock was left held")
		}
		n.stepMu.Unlock()
		h.stepMu.Unlock()
	}
	// Free, the close takes both locks and says the link is not paired.
	if err := h.CloseNeighbor(context.Background(), "a", ""); !errors.Is(err, ErrNotYet) {
		t.Fatalf("unpaired close: %v", err)
	}
}
