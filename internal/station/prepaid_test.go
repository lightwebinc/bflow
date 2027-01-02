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

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// ppChain is a node's view of the chain: a dead process submits nothing.
type ppChain struct {
	*labchain.Client
	n *ppNode
}

var errDead = errors.New("the process is dead")

func (c ppChain) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if c.n.dead.Load() {
		return chainhash.Hash{}, errDead
	}
	if f := c.n.refuse.Load(); f != nil && raw[len(raw)-4]|raw[len(raw)-3]|raw[len(raw)-2] != 0 {
		c.n.refused.Add(1)
		return chainhash.Hash{}, *f
	}
	id, err := c.Client.Submit(ctx, raw)
	if c.n.submits.Add(1) == c.n.dieSent {
		c.n.dead.Store(true) // the chain has it, and nothing here says so
		return chainhash.Hash{}, errDead
	}
	return id, err
}

// ppWallet is a node's wallet toward one neighbor; it lists every coin it
// handed over.
type ppWallet struct {
	w    Wallet
	n    *ppNode
	mu   sync.Mutex
	deny bool
	paid []transaction.Outpoint
}

func (w *ppWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.deny || w.n.dead.Load() {
		return nil, nil, errors.New("the wallet does not pay")
	}
	ins, change, err := w.w.Inputs(ctx, sats)
	for _, in := range ins {
		w.paid = append(w.paid, transaction.Outpoint{Txid: *in.Tx.TxID(), Index: in.Vout})
	}
	return ins, change, err
}

func (w *ppWallet) set(deny bool) { w.mu.Lock(); w.deny = deny; w.mu.Unlock() }

// ppHalf is one paying direction of a prepaid link.
type ppHalf struct {
	link     string
	from, to *ppNode
	c        *contract.Contract
	pcfg     Config
	w        *ppWallet
	payer    *Station
	conn     *Link
	cum      uint64
	readings []ppReading // what the meters of both ends hold
	closing  bool        // as ppNode.closing
}

type ppReading struct{ n, cum, delta uint64 }

// paid is the payee's station, or nil.
func (h *ppHalf) paid() *Station {
	if h.to.h == nil {
		return nil
	}
	id, _ := h.c.Channel()
	return h.to.h.Server().Station(id.String())
}

// ppNode is one station: a Host, its state files and its wallets.
type ppNode struct {
	name  string
	d     *keys.LocalDeriver
	cfg   HostConfig
	h     *Host // nil: down
	board *enforce.Board
	// closing: what runs is closed when the test ends.
	closing bool

	// The crash of a sweep: the process dies at its dieAt-th save, once it
	// is written (dieAfter) or before it is.
	saves    atomic.Int64
	dieAt    int64
	dieAfter bool
	// Or at a save of a station this says yes to, under its lock.
	dieWhen func(st *Station) bool
	// Or right after the chain took its dieSent-th transaction.
	submits atomic.Int64
	dieSent int64
	dead    atomic.Bool
	// Set: what the node's broadcaster answers to every refund (a
	// transaction with a lock time).
	refuse  atomic.Pointer[error]
	refused atomic.Int64
}

// saveFail counts the node's saves and is its crash.
func (n *ppNode) saveFail(st *Station) bool {
	if n.dead.Load() {
		return true
	}
	at := n.saves.Add(1) == n.dieAt
	if n.dieWhen != nil && n.dieWhen(st) {
		at = true
	}
	if !at {
		return false
	}
	n.dead.Store(true)
	return !n.dieAfter
}

// prepaidNet is station x with peers, each link prepaid both ways, on one
// lab chain where a block comes every blockEvery periods.
type prepaidNet struct {
	t          *testing.T
	ctx        context.Context
	clock      *clock
	chain      *labchain.Chain
	nodes      map[string]*ppNode
	order      []string
	halves     []*ppHalf
	period     uint64
	blockEvery uint64
}

type prepaidOpts struct {
	peers      []string
	deposit    uint64
	refund     uint32
	blockEvery uint64
	mutate     func(c *contract.Contract)
	neighbor   func(of string, n *Neighbor) // changes a node's setting of a neighbor
}

func newPrepaidNet(t *testing.T, o prepaidOpts) *prepaidNet {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	chain, err := labchain.New(labchain.Options{Seed: 11})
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
	if o.peers == nil {
		o.peers = []string{"p1"}
	}
	if o.deposit == 0 {
		o.deposit = 200_000
	}
	if o.refund == 0 {
		o.refund = 144
	}
	if o.blockEvery == 0 {
		o.blockEvery = 10
	}
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	l := &prepaidNet{t: t, ctx: ctx, clock: &clock{t: start}, chain: chain, nodes: map[string]*ppNode{}, blockEvery: o.blockEvery}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	dir := t.TempDir()
	l.order = append([]string{"x"}, o.peers...)
	for _, name := range l.order {
		n := &ppNode{name: name, d: keys.LabDeriver("prepaid " + name), board: enforce.NewBoard(enforce.Throttle{}, l.clock.Now)}
		others := []string{"x"}
		if name == "x" {
			others = o.peers
		}
		for _, p := range others {
			nb := Neighbor{Name: p, Key: keys.LabDeriver("prepaid " + p).IdentityKey(), Relation: RelationPeer, Prepay: true, ScheduleRef: ref}
			if o.neighbor != nil {
				o.neighbor(name, &nb)
			}
			n.cfg.Neighbors = append(n.cfg.Neighbors, nb)
		}
		n.cfg.StateDir = filepath.Join(dir, name+"-payee")
		n.cfg.Payee = Config{Deriver: n.d, Schedules: sch, Chain: ppChain{client, n}, Now: l.clock.Now, Board: n.board, Lane: testLane}
		if os.Getenv("BFLOW_PREPAID_CRASH") != "" {
			n.cfg.Payee.Log = func(role contract.Role, ch string, e Event) {
				t.Logf("%s %s %.8s %s %s %s", name, role, ch, e.At, e.Kind, e.Detail)
			}
		}
		l.nodes[name] = n
	}
	for _, p := range o.peers {
		for _, d := range [][2]string{{"x", p}, {p, "x"}} {
			from, to := l.nodes[d[0]], l.nodes[d[1]]
			link := "link-" + d[0] + "-" + d[1]
			c := summary.ExampleContractV4("prepaid "+link+" "+t.Name(), contract.SchemaFlow5V1, []string{link}, []string{contract.DirEgress})
			c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.d.IdentityKey()), Role: "station"}
			c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.d.IdentityKey()), Role: "station"}
			// The payee asks for a settlement, so a next leg, this often.
			c.Settlement.MaxUnsettledPeriods = 200
			if o.mutate != nil {
				o.mutate(c)
			}
			hf := &ppHalf{link: link, from: from, to: to, c: c, w: &ppWallet{w: &LabWallet{D: from.d, F: ChainFunder{chain}}, n: from}}
			hf.pcfg = from.cfg.Payee
			hf.pcfg.Role, hf.pcfg.Board, hf.pcfg.Contract, hf.pcfg.Wallet = contract.RolePayer, nil, c, hf.w
			hf.pcfg.NetSettle = c.NetSettle()
			hf.pcfg.StatePath = filepath.Join(dir, link+"-payer.json")
			hf.pcfg.Policy = Policy{DepositSat: o.deposit, RefundBlocks: o.refund, PrepaidLink: !c.NetSettle()}
			l.halves = append(l.halves, hf)
		}
	}
	return l
}

func (l *prepaidNet) half(from, to string) *ppHalf {
	for _, hf := range l.halves {
		if hf.from.name == from && hf.to.name == to {
			return hf
		}
	}
	l.t.Fatalf("no half %s-%s", from, to)
	return nil
}

func (l *prepaidNet) hook(n *ppNode) {
	var sts []*Station
	for _, hf := range l.halves {
		if hf.from == n && hf.payer != nil {
			sts = append(sts, hf.payer)
		}
	}
	for _, st := range append(sts, n.h.Server().Stations()...) {
		st.mu.Lock()
		if st.saveFail == nil {
			st.saveFail = func() bool { return n.saveFail(st) }
			was := st.sendDrop
			st.sendDrop = func(typ string) bool { return n.dead.Load() || (was != nil && was(typ)) }
		}
		st.mu.Unlock()
	}
}

// up starts a node from its files, as the daemon does.
func (l *prepaidNet) up(n *ppNode) {
	l.t.Helper()
	n.dead.Store(false)
	var err error
	if n.h, err = NewHost(l.ctx, n.cfg); err != nil {
		l.t.Fatal(err)
	}
	h := n.h
	if !n.closing { // once, or the list keeps every start's stations
		n.closing = true
		l.t.Cleanup(func() {
			if n.h != nil {
				n.h.Close()
			}
		})
	}
	if err := h.Server().Listen("127.0.0.1:0"); err != nil {
		l.t.Fatal(err)
	}
	for _, hf := range l.halves {
		if hf.from != n {
			continue
		}
		pc := hf.pcfg
		if _, serr := os.Stat(pc.StatePath); serr == nil {
			pc.Contract = nil
			hf.payer, err = Restore(l.ctx, pc)
		} else {
			hf.payer, err = NewPayer(pc)
		}
		if err != nil {
			l.t.Fatal(err)
		}
		if err := h.Attach(hf.to.name, hf.payer); err != nil {
			l.t.Fatal(err)
		}
	}
	l.hook(n)
}

// down kills a node: nothing of it is left but its files.
func (l *prepaidNet) down(n *ppNode) {
	n.dead.Store(true)
	for _, hf := range l.halves {
		if hf.conn != nil && (hf.from == n || hf.to == n) {
			hf.conn.Close()
			hf.conn = nil
		}
	}
	n.h.Close()
	n.h = nil
}

func (l *prepaidNet) start() {
	l.t.Helper()
	for _, name := range l.order {
		l.up(l.nodes[name])
	}
	l.step()
}

func (l *prepaidNet) live() []*ppNode {
	var out []*ppNode
	for _, name := range l.order {
		if n := l.nodes[name]; n.h != nil {
			out = append(out, n)
		}
	}
	return out
}

// quiesce waits until every message sent has been handled, two equal
// readings in a row (star.quiesce).
func (l *prepaidNet) quiesce() {
	l.t.Helper()
	read := func() (out []lane.Stats) {
		for _, n := range l.live() {
			var p lane.Stats
			for _, hf := range l.halves {
				if hf.to == n && hf.conn != nil {
					st := hf.conn.Stats()
					p.Queued += st.Queued
					p.Written += st.Written
					p.Handled += st.Handled
				}
			}
			out = append(out, p, n.h.Server().ConnStats())
		}
		return out
	}
	deadline, limited := l.t.Deadline()
	deadline = deadline.Add(-quiesceMargin)
	var prev []lane.Stats
	for {
		l.dropEnded()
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
			l.t.Fatalf("not quiescent %s before the run's deadline: %+v", quiesceMargin, cur)
		}
		prev = cur
		time.Sleep(200 * time.Microsecond)
	}
}

// dropEnded forgets a lane that an end has closed; the next connect dials
// again, as the daemon does.
func (l *prepaidNet) dropEnded() {
	for _, hf := range l.halves {
		if hf.conn == nil {
			continue
		}
		select {
		case <-hf.conn.Done():
			l.t.Logf("period %d: %s: the lane was closed: %v", l.period, hf.link, hf.payer.Info().LastErr)
			hf.conn.Close()
			hf.conn = nil
		default:
		}
	}
}

// connect brings up every lane whose ends are both up.
func (l *prepaidNet) connect() {
	l.t.Helper()
	for _, hf := range l.halves {
		if hf.conn != nil || hf.from.h == nil || hf.to.h == nil {
			continue
		}
		c, err := hf.payer.Connect(l.ctx, hf.to.h.Server().Addr())
		if err != nil {
			l.t.Fatal(err)
		}
		hf.conn = c
		if !hf.closing {
			hf.closing = true
			l.t.Cleanup(func() {
				if hf.conn != nil {
					hf.conn.Close()
				}
			})
		}
	}
}

// ingest gives both ends of every half the readings they lack.
func (l *prepaidNet) ingest() {
	l.t.Helper()
	for _, hf := range l.halves {
		sts := []*Station{hf.paid()}
		if hf.from.h != nil {
			sts = append(sts, hf.payer)
		}
		for _, st := range sts {
			if st == nil {
				continue
			}
			in := st.Info()
			if in.Closed {
				continue
			}
			closed := in.MeterClosed
			for _, r := range hf.readings {
				if r.n <= closed || r.n > closed+4 {
					continue // in, or too early: the station catches up first
				}
				if _, err := st.Ingest(linkReading(hf.link, hf.c, r.n, r.cum, r.delta)); err != nil {
					l.t.Fatalf("%s period %d: %v", hf.link, r.n, err)
				}
			}
		}
	}
}

// step is two steps of every node, each followed to quiet lanes. A node
// that died on the way is started again from its files.
func (l *prepaidNet) step() {
	l.t.Helper()
	for i := 0; i < 2; i++ {
		l.connect()
		if i > 0 {
			l.ingest()
		}
		for _, n := range l.live() {
			l.hook(n)
			n.h.StepChannels(l.ctx)
		}
		l.quiesce()
		for _, n := range l.live() {
			for _, v := range n.h.Neighbors() {
				if err := n.h.StepNeighbor(l.ctx, v.Name); err != nil && !errors.Is(err, ErrNotYet) {
					l.t.Fatalf("%s: neighbor %s: %v", n.name, v.Name, err)
				}
			}
		}
		l.quiesce()
		for _, n := range l.live() {
			if n.dead.Load() {
				l.down(n)
				l.up(n)
				l.connect()
				l.ingest()
				l.quiesce()
			}
		}
	}
}

func (l *prepaidNet) mine(n int) {
	l.t.Helper()
	for i := 0; i < n; i++ {
		if _, err := l.chain.Mine(); err != nil {
			l.t.Fatal(err)
		}
	}
	l.step()
}

// next meters one period, bytes[link] on each half (a half with an end down
// carries nothing), and mines a block when one is due.
func (l *prepaidNet) next(bytes map[string]uint64) {
	l.t.Helper()
	l.period++
	for _, hf := range l.halves {
		b := bytes[hf.link]
		if hf.from.h == nil || hf.to.h == nil {
			b = 0
		}
		hf.cum += b
		hf.readings = append(hf.readings, ppReading{l.period, hf.cum, b})
		if len(hf.readings) > 400 {
			hf.readings = hf.readings[1:]
		}
	}
	l.ingest()
	_, end, _ := summary.PeriodBounds(l.halves[0].c, l.period)
	l.clock.Set(end.Add(3 * time.Second))
	l.step()
	if l.period%l.blockEvery == 0 {
		l.mine(1)
	}
}

func (l *prepaidNet) run(periods int, bytes map[string]uint64) {
	l.t.Helper()
	for i := 0; i < periods; i++ {
		l.next(bytes)
	}
}

// until passes quiet periods until cond holds.
func (l *prepaidNet) until(what string, periods int, cond func() bool) {
	l.t.Helper()
	for i := 0; !cond(); i++ {
		if i == periods {
			for _, hf := range l.halves {
				l.t.Logf("%s payer: %s", hf.link, ppDump(hf.payer))
				if q := hf.paid(); q != nil {
					l.t.Logf("%s payee: %s", hf.link, ppDump(q))
				}
			}
			l.t.Fatalf("not within %d periods: %s", periods, what)
		}
		l.next(nil)
	}
}

func ppDump(s *Station) string {
	if s == nil {
		return "down"
	}
	in := s.Info()
	var b strings.Builder
	_, _ = fmt.Fprintf(&b, "status %s closed %v reconciled %d floor %d best %d ask %q", in.Status, in.Closed, in.Reconciled, in.Floor, in.BestCum, s.snap.CloseAsk)
	for _, g := range in.Legs {
		_, _ = fmt.Fprintf(&b, "\n  leg %d %s base %d after %d lock %d", g.Index, g.State, g.Base, g.BaseAfter, g.RefundLockTime)
	}
	evs := slices.DeleteFunc(s.Events(), func(e Event) bool { return e.Kind == "meter_summary" || e.Kind == "reconciled" })
	for _, e := range evs[max(0, len(evs)-40):] {
		_, _ = fmt.Fprintf(&b, "\n  %s %s %s", e.At, e.Kind, e.Detail)
	}
	return b.String()
}

func (l *prepaidNet) closed(hf *ppHalf) bool {
	q := hf.paid()
	return hf.payer.Info().Closed && q != nil && q.Info().Closed
}

// gateOf is what the payee's gate does with a half's payer.
func (hf *ppHalf) gateOf(t *testing.T) enforce.Action {
	t.Helper()
	ps, err := hf.to.board.Payer(hf.c.Parties.Payer.IdentityKey)
	if err != nil {
		return enforce.ActionDropped // no channel yet
	}
	return ps.Action
}

// audit checks a half's money on the chain: every leg was funded at most
// once, every wallet coin spent went to a leg of the half or back, each
// leg's deposit was settled or refunded once, and, with exact, the payee
// kept the metered service and no more.
func (l *prepaidNet) audit(hf *ppHalf, exact bool) {
	l.t.Helper()
	in := hf.payer.Info()
	legs := map[string]bool{}
	for _, g := range in.Legs {
		if g.FundingTxid == "" {
			continue
		}
		if legs[g.FundingTxid] {
			l.t.Fatalf("%s: two legs name funding %s", hf.link, g.FundingTxid)
		}
		id, err := chainhash.NewHashFromHex(g.FundingTxid)
		if err != nil {
			l.t.Fatal(err)
		}
		if _, err := l.chain.Transaction(*id); err != nil {
			continue // never sent
		}
		legs[g.FundingTxid] = true
		by, ok := l.chain.SpentBy(transaction.Outpoint{Txid: *id, Index: g.FundingVout})
		if !ok {
			l.t.Fatalf("%s leg %d (%s): the deposit is still out\n%s", hf.link, g.Index, g.State, ppDump(hf.payer))
		}
		if by.String() != g.SettleTxid && by.String() != g.RefundTxid {
			l.t.Fatalf("%s leg %d (%s): spent by %s, on file settle %s refund %s", hf.link, g.Index, g.State, by, g.SettleTxid, g.RefundTxid)
		}
	}
	for _, c := range hf.w.paid {
		if by, ok := l.chain.SpentBy(c); ok && !legs[by.String()] {
			l.t.Fatalf("%s: wallet coin %s is spent by %s, which funds no leg: a leg was funded twice", hf.link, c.Txid, by)
		}
	}
	if !exact {
		return
	}
	want := hf.cum / 1_000 // the example schedule: 1 sat per 1,000 bytes
	q := hf.paid().Info()
	got := ppPaid(in)
	// A close on a leg with nothing owed on it pays a token, and credit
	// below dust is not returned.
	if got < want || got > want+channel.CloseTokenSat+channel.DustSat || ppPaid(q) != got || in.CreditDueSat != 0 {
		l.t.Fatalf("%s: paid %d by the payer's file and %d by the payee's, metered %d; credit due %d\npayer %s\npayee %s", hf.link, got, ppPaid(q), want, in.CreditDueSat, ppDump(hf.payer), ppDump(hf.paid()))
	}
	for _, st := range []*Station{hf.payer, hf.paid()} {
		rep := l.auditState(st)
		if len(rep.Findings) != 0 {
			l.t.Fatalf("%s, %s: paid %d, floor %d, findings %v", hf.link, rep.Role, rep.PaidSat, rep.FloorSat, rep.Findings)
		}
	}
}

// auditState is the keyless audit of a half's state file.
func (l *prepaidNet) auditState(st *Station) *AuditReport {
	l.t.Helper()
	rep, err := Audit(l.ctx, AuditConfig{StatePath: st.cfg.StatePath, Schedules: st.cfg.Schedules, Chain: st.cfg.Chain})
	if err != nil {
		l.t.Fatal(err)
	}
	return rep
}

// ppPaid is what the channel paid in all: its last settled leg's end, less
// the credit a close returned.
func ppPaid(in Info) (v uint64) {
	for _, g := range in.Legs {
		if g.SettleTxid != "" {
			v = g.BaseAfter
		}
	}
	for _, c := range in.Credits {
		if c.Seq == settle.SeqClose {
			v -= min(v, c.RefundSat)
		}
	}
	return v
}

func (l *prepaidNet) closeAll(from string) {
	l.t.Helper()
	n := l.nodes[from]
	for _, v := range n.h.Neighbors() {
		err := n.h.CloseNeighbor(l.ctx, v.Name, "operator")
		if err != nil && n.dead.Load() { // died on it: the operator asks again
			l.step()
			err = n.h.CloseNeighbor(l.ctx, v.Name, "operator")
		}
		if err != nil {
			l.t.Fatal(err)
		}
	}
}

// Two stations prepay each other over several rolls. A block comes every
// ten periods, and no traffic waits for one: each gate stays funded from the
// first leg on. One station's close ends both halves, each settled to the
// satoshi.
func TestPrepaidBothWaysManyRolls(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{})
	l.start()
	use := map[string]uint64{"link-x-p1": 4_000_000, "link-p1-x": 3_000_000}
	funded := func() bool {
		return l.halves[0].gateOf(t) == enforce.ActionFunded && l.halves[1].gateOf(t) == enforce.ActionFunded
	}
	l.until("both halves funded", 30, funded)
	for i := 0; i < 130; i++ {
		l.next(use)
		if !funded() {
			t.Fatalf("period %d: a gate is not funded: %s, %s\n%s\n%s", l.period, l.halves[0].gateOf(t), l.halves[1].gateOf(t), ppDump(l.halves[0].payer), ppDump(l.halves[1].payer))
		}
	}
	for _, hf := range l.halves {
		if n := len(hf.payer.Info().Legs); n < 4 {
			t.Fatalf("%s: %d legs, want several rolls", hf.link, n)
		}
	}
	l.closeAll("x")
	if l.nodes["x"].h.PrepaidClosed("p1") {
		t.Fatal("closed at once")
	}
	l.until("both halves closed", 60, func() bool { return l.closed(l.halves[0]) && l.closed(l.halves[1]) })
	if !l.nodes["x"].h.PrepaidClosed("p1") || !l.nodes["p1"].h.PrepaidClosed("x") {
		t.Fatal("a link whose halves are closed does not say so")
	}
	l.mine(150) // what was opened ahead and never used is refunded
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// p1 is killed mid-period and never comes back. x settles what p1 committed
// before the leg's refund lock time, its own deposit comes back by the
// refund, and a close asked for ends both halves on x's side alone.
func TestPrepaidNeighborKilled(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	l.start()
	use := map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000}
	l.run(20, use)
	in, out := l.half("p1", "x"), l.half("x", "p1")
	// Half a period more is metered on x; p1 is gone before its end.
	q := in.paid()
	in.cum += 500_000
	if _, err := q.Ingest(linkReading(in.link, in.c, l.period+1, in.cum, 500_000)); err != nil {
		t.Fatal(err)
	}
	best, floor := q.Info().BestCum, q.Info().Floor
	if best <= floor {
		t.Fatalf("committed %d, reconciled %d", best, floor)
	}
	l.down(l.nodes["p1"])
	l.closeAll("x")
	l.until("x's side of both halves closed", 1200, func() bool { return q.Info().Closed && out.payer.Info().Closed })
	if got := ppPaid(q.Info()); got < floor || !hasEvent(q.Events(), "close_unpaid", "unpaid: 0 sat reconciled, and ") {
		t.Fatalf("x was paid %d of the %d reconciled\n%s", got, floor, ppDump(q))
	}
	// p1 lost its chance at x's commitments: x has its deposit back, and
	// says what it never paid.
	if !hasEvent(out.payer.Events(), "close_unpaid", "20000 sat reconciled") {
		t.Fatalf("x does not report the service it has not paid\n%s", ppDump(out.payer))
	}
	if !l.nodes["x"].h.PrepaidClosed("p1") {
		t.Fatal("the link is not closed on x")
	}
	l.audit(out, false)
	// On chain before the lock time: a settlement, not p1's refund.
	for _, g := range q.Info().Legs {
		if g.SettleTxid == "" {
			continue
		}
		id, _ := chainhash.NewHashFromHex(g.FundingTxid)
		if by, ok := l.chain.SpentBy(transaction.Outpoint{Txid: *id, Index: g.FundingVout}); !ok || by.String() != g.SettleTxid {
			t.Fatalf("leg %d: spent by %s, want x's settlement %s", g.Index, by, g.SettleTxid)
		}
	}
}

// p1 is gone for good and x's broadcaster takes nothing when x's deposit
// matures: no answer yet, or a refusal, for many blocks past the lock time
// and over a restart of x. Neither ends the tries: the link is not done until
// the refund is mined to depth, and x sends it with no neighbor there.
func TestPrepaidRefundNeighborGone(t *testing.T) {
	for name, answer := range map[string]error{"no answer": ErrNotAnswered, "refused": errors.New("missing inputs")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
			l.start()
			l.run(12, map[string]uint64{"link-x-p1": 1_000_000})
			x, out := l.nodes["x"], l.half("x", "p1")
			l.down(l.nodes["p1"])
			l.closeAll("x")
			x.refuse.Store(&answer)
			for i := 0; i < 4; i++ {
				if i == 2 {
					l.down(x)
					l.up(x)
				}
				for range 30 {
					l.mine(1)
				}
				if x.h.PrepaidClosed("p1") {
					t.Fatalf("done after %d blocks with the deposit out\n%s", 30*(i+1), ppDump(out.payer))
				}
			}
			if x.refused.Load() < 4 {
				t.Fatalf("the refund was tried %d times", x.refused.Load())
			}
			x.refuse.Store(nil)
			l.mine(1)
			if depositsOut(&out.payer.snap) == 0 {
				t.Fatal("the refund counts before it is mined")
			}
			for i := 0; i < 50 && !x.h.PrepaidClosed("p1"); i++ {
				l.mine(1)
			}
			if !x.h.PrepaidClosed("p1") {
				t.Fatalf("the link is not done\n%s\n%s", ppDump(out.payer), ppDump(l.half("p1", "x").paid()))
			}
			l.audit(out, false)
		})
	}
}

// A leg's settlement is heard of long after its period's result was
// dropped (maxResults): the floor it settled at is still on file. Without it
// the whole leg would count as unused credit.
func TestPrepaidSettlementHeardLate(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
	l.start()
	hf := l.half("x", "p1")
	l.run(6, map[string]uint64{"link-x-p1": 1_000_000})
	hf.w.set(true)
	l.run(30, map[string]uint64{"link-x-p1": 1_000_000})
	var heard atomic.Bool
	q := hf.paid()
	q.mu.Lock()
	was := q.sendDrop
	q.sendDrop = func(typ string) bool { return was(typ) || (typ == channel.TypeLegSettled && !heard.Load()) }
	q.mu.Unlock()
	l.until("p1 settled the leg", 200, func() bool { return q.Info().Legs[0].SettleTxid != "" })
	l.run(maxResults+5, nil)
	if g := hf.payer.Info().Legs[0]; g.State == "settled" {
		t.Fatal("the settlement was heard of: the test proves nothing")
	}
	heard.Store(true)
	hf.conn.Close()
	hf.conn = nil
	l.connect()
	l.until("x hears of it", 20, func() bool { return hf.payer.Info().Legs[0].State == "settled" })
	hf.payer.mu.Lock()
	g := *hf.payer.snap.Legs[1]
	hf.payer.mu.Unlock()
	if headroom := hf.c.Settlement.PrepayCapSat; g.FloorSat+headroom < g.BaseAfter || g.FloorSat > g.BaseAfter {
		t.Fatalf("leg 1 settled at %d over a floor of %d: the floor is not the settlement's", g.BaseAfter, g.FloorSat)
	}
	hf.w.set(false)
	l.closeAll("x")
	l.until("both halves closed", 250, func() bool { return l.closed(l.halves[0]) && l.closed(l.halves[1]) })
	l.mine(60)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// p1 comes back after its leg was settled without it: both halves go on,
// and the service is paid to the satoshi.
func TestPrepaidNeighborReturns(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	l.start()
	use := map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 2_000_000}
	l.run(20, use)
	l.down(l.nodes["p1"])
	l.run(80, nil)
	l.up(l.nodes["p1"])
	l.connect()
	l.ingest()
	l.quiesce()
	l.run(40, use)
	for _, hf := range l.halves {
		if a := hf.gateOf(t); a != enforce.ActionFunded {
			t.Fatalf("%s: gate %s after the return\n%s\n%s", hf.link, a, ppDump(hf.payer), ppDump(hf.paid()))
		}
	}
	l.closeAll("p1")
	l.until("both halves closed", 60, func() bool { return l.closed(l.halves[0]) && l.closed(l.halves[1]) })
	l.mine(60)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// p1 comes back after x has ended both halves alone: p1's side ends too,
// with every deposit settled or refunded. Its wallet may pay one coin before
// p1 hears of the end; that coin stays at p1's key.
func TestPrepaidReturnsToEndedLink(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	l.start()
	l.run(20, map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000})
	l.down(l.nodes["p1"])
	l.closeAll("x")
	l.until("x ended alone", 400, func() bool { return l.nodes["x"].h.PrepaidClosed("p1") })
	p1 := l.nodes["p1"]
	coins := len(l.half("p1", "x").w.paid)
	l.up(p1)
	l.connect()
	l.until("p1's side ended", 200, func() bool { return p1.h.PrepaidClosed("x") })
	late := l.half("p1", "x").w.paid[coins:]
	if len(late) > 1 {
		t.Fatalf("p1's wallet paid %d coins after the end", len(late))
	}
	for _, c := range late {
		if by, ok := l.chain.SpentBy(c); ok {
			t.Fatalf("a coin paid after the end is spent by %s", by)
		}
	}
	l.mine(60)
	for _, hf := range l.halves {
		l.audit(hf, false)
	}
}

// x has ended the half p1 pays alone, and p1 comes back: x asks p1 to close
// until it hears p1's own close, and no longer. p1's close is heard too when
// its first one is lost on a connection that stays up: p1 answers x's next.
func TestPrepaidEndedHalfHearsClose(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprint("first lost ", lost), func(t *testing.T) {
			if !lost {
				alikeTest(t)
			}
			t.Parallel()
			l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
			l.start()
			l.run(20, map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000})
			l.down(l.nodes["p1"])
			l.closeAll("x")
			l.until("x ended alone", 400, func() bool { return l.nodes["x"].h.PrepaidClosed("p1") })
			hf := l.half("p1", "x")
			if !hf.paid().snap.EndedAlone {
				t.Fatal("x's paid half did not end alone: the test proves nothing")
			}
			l.up(l.nodes["p1"])
			var sent, asked atomic.Int64
			p, q := hf.payer, hf.paid()
			p.mu.Lock()
			wasP := p.sendDrop
			p.sendDrop = func(typ string) bool {
				if typ == channel.TypeClose && sent.Add(1) == 1 && lost {
					return true
				}
				return wasP != nil && wasP(typ)
			}
			p.mu.Unlock()
			q.mu.Lock()
			wasQ := q.sendDrop
			q.sendDrop = func(typ string) bool {
				if typ == channel.TypeClose {
					asked.Add(1)
				}
				return wasQ != nil && wasQ(typ)
			}
			q.mu.Unlock()
			l.connect()
			heard := func() bool {
				q.mu.Lock()
				defer q.mu.Unlock()
				return !q.closeHeard.IsZero()
			}
			l.until("x hears p1's close", 400, heard)
			if lost && sent.Load() < 2 {
				t.Fatal("no close of p1 was lost: the test proves nothing")
			}
			n := asked.Load()
			l.mine(200)
			if got := asked.Load(); got != n {
				t.Fatalf("x asked %d times more after it heard p1's close", got-n)
			}
		})
	}
}

// p1 meters and answers but signs no commitment any more. x's gate stops
// it, x settles its best commitment before the lock time, and the other
// half, which x pays, goes on.
func TestPrepaidStopsSigning(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	l.start()
	use := map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000}
	l.run(20, use)
	in, out := l.half("p1", "x"), l.half("x", "p1")
	drop(in.payer, channel.TypeCommitment, channel.TypeClose)
	floor := in.paid().Info().Floor
	for i := 0; i < 20; i++ {
		l.next(use)
	}
	if a := in.gateOf(t); a == enforce.ActionFunded {
		t.Fatalf("x still passes p1's traffic\n%s", ppDump(in.paid()))
	}
	l.run(80, map[string]uint64{"link-x-p1": 1_000_000})
	if a := out.gateOf(t); a != enforce.ActionFunded {
		t.Fatalf("the half x pays is %s", a)
	}
	if got := ppPaid(in.paid().Info()); got < floor {
		t.Fatalf("x was paid %d of the %d reconciled before\n%s", got, floor, ppDump(in.paid()))
	}
}

// p1 withholds its summary of the last period before the close. Neither
// half waits for it for ever: the close is signed on what is reconciled.
func TestPrepaidWithheldLastSummary(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 40, blockEvery: 3})
	l.start()
	use := map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000}
	l.run(40, use)
	for _, st := range []*Station{l.half("p1", "x").payer, l.half("x", "p1").paid()} {
		drop(st, lane.TypeMeterSummary)
	}
	l.closeAll("x")
	l.next(use)
	l.until("both halves closed", 700, func() bool { return l.closed(l.halves[0]) && l.closed(l.halves[1]) })
	l.mine(60)
	for _, hf := range l.halves {
		l.audit(hf, false)
		q := hf.paid().Info()
		if got, metered := ppPaid(q), hf.cum/1_000; got > metered+channel.CloseTokenSat+channel.DustSat || got+1_000 < metered {
			t.Fatalf("%s: paid %d of %d metered, want all but the withheld period\n%s", hf.link, got, metered, ppDump(hf.paid()))
		}
	}
}

// A contract that expires closes both halves, with no operator.
func TestPrepaidExpiryCloses(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{mutate: func(c *contract.Contract) {
		c.ExpiresAt = canon.FormatTime(c.Start().Add(40 * time.Minute))
	}})
	l.start()
	l.run(40, map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 3_000_000})
	l.clock.Set(l.clock.Now().Add(time.Minute))
	for i := 0; i < 40 && (!l.closed(l.halves[0]) || !l.closed(l.halves[1])); i++ {
		l.clock.Set(l.clock.Now().Add(time.Minute))
		l.step()
		l.mine(1)
	}
	if !l.closed(l.halves[0]) || !l.closed(l.halves[1]) {
		t.Fatalf("not closed\n%s\n%s", ppDump(l.halves[0].payer), ppDump(l.halves[0].paid()))
	}
	l.mine(150)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// One of two neighbors is dead and x's wallet toward it does not pay: the
// other link rolls, stays funded and closes as if nothing were wrong.
func TestPrepaidTwoNeighborsOneDead(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{peers: []string{"p1", "p2"}, refund: 24, blockEvery: 2})
	l.start()
	use := map[string]uint64{"link-x-p1": 3_000_000, "link-p1-x": 3_000_000, "link-x-p2": 1_000_000, "link-p2-x": 1_000_000}
	l.run(20, use)
	l.half("x", "p2").w.set(true)
	l.down(l.nodes["p2"])
	good := []*ppHalf{l.half("x", "p1"), l.half("p1", "x")}
	was := len(good[0].payer.Info().Legs)
	for i := 0; i < 60; i++ {
		l.next(use)
		for _, hf := range good {
			if a := hf.gateOf(t); a != enforce.ActionFunded {
				t.Fatalf("period %d: %s is %s with p2 dead", l.period, hf.link, a)
			}
		}
	}
	if n := len(good[0].payer.Info().Legs); n < was+2 {
		t.Fatalf("x's half to p1 has %d legs, had %d: no rolls with p2 dead", n, was)
	}
	l.closeAll("x")
	l.until("p1's link closed", 60, func() bool { return l.closed(good[0]) && l.closed(good[1]) })
	l.until("p2's link ended by x alone", 1200, func() bool { return l.nodes["x"].h.PrepaidClosed("p2") })
	l.mine(50)
	for _, hf := range good {
		l.audit(hf, true)
	}
	l.audit(l.half("x", "p2"), false)
}

// One half carries nothing for longer than a leg's life: its deposits come
// back by their refunds, one by one, and it still pays when it is used.
func TestPrepaidQuietHalf(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{refund: 24, blockEvery: 2})
	l.start()
	busy, quiet := l.half("x", "p1"), l.half("p1", "x")
	l.run(100, map[string]uint64{"link-x-p1": 1_000_000})
	if quiet.payer.Info().Closed || quiet.paid().Info().Closed {
		t.Fatalf("the quiet half closed\n%s\n%s", ppDump(quiet.payer), ppDump(quiet.paid()))
	}
	n := len(quiet.payer.Info().Legs)
	if n < 3 {
		t.Fatalf("the quiet half has %d legs\n%s\n%s", n, ppDump(quiet.payer), ppDump(quiet.paid()))
	}
	use := map[string]uint64{"link-x-p1": 1_000_000, "link-p1-x": 1_000_000}
	l.run(30, use)
	for _, hf := range l.halves {
		if a := hf.gateOf(t); a != enforce.ActionFunded {
			t.Fatalf("%s: gate %s\n%s\n%s", hf.link, a, ppDump(hf.payer), ppDump(hf.paid()))
		}
	}
	l.closeAll("p1")
	l.until("both halves closed", 200, func() bool { return l.closed(busy) && l.closed(quiet) })
	l.mine(60)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
}

// Each station is set to the other discipline: neither accepts the other's
// proposal, each says why, and no money moves.
func TestPrepaidDisciplineMismatch(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{
		neighbor: func(of string, n *Neighbor) { n.Prepay = of == "x" },
		mutate:   nil,
	})
	// p1 proposes what its own setting says.
	in := l.half("p1", "x")
	in.c.Arrangement.Discipline = contract.DisciplineNetSettle
	in.pcfg.NetSettle, in.pcfg.Policy.PrepaidLink = true, false
	l.start()
	l.run(3, nil)
	for _, c := range []struct{ node, of, mine, theirs string }{{"x", "p1", "prepay", "net-settle"}, {"p1", "x", "net-settle", "prepay"}} {
		err := ""
		for _, v := range l.nodes[c.node].h.Neighbors() {
			if v.Name == c.of {
				err = v.LastErr
			}
		}
		for _, want := range []string{"refuses this station's " + c.mine + " contract", "proposes a " + c.theirs + " contract and this station is set to " + c.mine, "must set the same discipline"} {
			if !strings.Contains(err, want) {
				t.Fatalf("%s says %q, want %q in it", c.node, err, want)
			}
		}
	}
	for _, hf := range l.halves {
		if len(hf.w.paid) != 0 || hf.payer.Info().Status != StatusRejected {
			t.Fatalf("%s: %d coins asked for, status %s", hf.link, len(hf.w.paid), hf.payer.Info().Status)
		}
	}
}

// What a host refuses at start: a discipline changed with a channel open, a
// half of the other discipline, legs too short to be replaced in time.
func TestPrepaidStartRefusals(t *testing.T) {
	t.Parallel()
	l := newPrepaidNet(t, prepaidOpts{})
	l.start()
	l.run(20, map[string]uint64{"link-p1-x": 1_000_000})
	x := l.nodes["x"]
	l.down(x)
	cfg := x.cfg
	cfg.Neighbors = slices.Clone(cfg.Neighbors)
	cfg.Neighbors[0].Prepay = false
	cfg.Payee.Board = enforce.NewBoard(enforce.Throttle{}, l.clock.Now)
	if _, err := NewHost(l.ctx, cfg); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "its open channel") {
		t.Fatalf("a discipline changed under an open channel: %v", err)
	}
	cfg.Neighbors[0].Prepay, cfg.Neighbors[0].Relation, cfg.Neighbors[0].Standing = true, RelationCustomer, true
	if _, err := NewHost(l.ctx, cfg); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "standing") {
		t.Fatalf("standing and prepay: %v", err)
	}
	h, err := NewHost(l.ctx, x.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	hf := l.half("x", "p1")
	x.dead.Store(false)
	pc := hf.pcfg
	pc.StatePath = filepath.Join(t.TempDir(), "short.json")
	pc.Contract = renewed(t, hf.c)
	pc.Policy.RefundBlocks = 14
	st, err := NewPayer(pc)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p1", st); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "refund blocks 14") {
		t.Fatalf("short legs: %v", err)
	}
	pc.Policy.RefundBlocks = 144
	net := renewed(t, hf.c)
	net.Arrangement.Discipline = contract.DisciplineNetSettle
	pc.Contract, pc.NetSettle, pc.StatePath = net, true, filepath.Join(t.TempDir(), "net.json")
	if st, err = NewPayer(pc); err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p1", st); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "one discipline") {
		t.Fatalf("a net-settle half on a prepaid link: %v", err)
	}
	pc.Contract, pc.NetSettle, pc.WalletBudgetSat = renewed(t, hf.c), false, pc.Policy.DepositSat
	if _, err = NewPayer(pc); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "below one leg") {
		t.Fatalf("a budget below one leg: %v", err)
	}
}

// ppCrashRun is a short life of a link: funded, two rolls by spending, a
// quiet stretch, a close.
func ppCrashRun(t *testing.T, node string, dieAt int64, after bool, dieSent int64) (saves, submits int64) {
	return ppCrashRunWhen(t, node, dieAt, after, dieSent, func(*prepaidNet) {}, func(*prepaidNet) {})
}

func ppCrashRunWhen(t *testing.T, node string, dieAt int64, after bool, dieSent int64, before, running func(*prepaidNet)) (saves, submits int64) {
	l := newPrepaidNet(t, prepaidOpts{deposit: 40_000, refund: 60, blockEvery: 3, mutate: func(c *contract.Contract) { c.Settlement.PrepayCapSat, c.Settlement.MaxUnsettledPeriods = 6_000, 20 }})
	n := l.nodes[node]
	n.dieAt, n.dieAfter, n.dieSent = dieAt, after, dieSent
	before(l)
	l.start()
	running(l)
	use := map[string]uint64{"link-x-p1": 2_000_000, "link-p1-x": 1_500_000}
	l.run(36, use)
	l.closeAll("x")
	l.until("both halves closed", 250, func() bool { return l.closed(l.halves[0]) && l.closed(l.halves[1]) })
	l.mine(70)
	for _, hf := range l.halves {
		l.audit(hf, true)
	}
	return n.saves.Load(), n.submits.Load()
}

// A station dies at each of its saves in turn, before the file is written
// or after, and starts again from its files: no coin is spent twice, no leg
// funded twice, and every satoshi of service is settled. Short runs take
// some of the saves; BFLOW_PREPAID_CRASH_ALL=1 takes every one, and
// BFLOW_PREPAID_CRASH="x 124 false" one of them.
func TestPrepaidCrashAtEverySave(t *testing.T) {
	if v := os.Getenv("BFLOW_PREPAID_CRASH"); v != "" {
		var node string
		var at int64
		var after bool
		if _, err := fmt.Sscan(v, &node, &at, &after); err != nil {
			t.Fatal(err)
		}
		ppCrashRun(t, node, at, after, 0)
		return
	}
	stride := int64(23)
	if testing.Short() {
		stride = 97
	}
	if raceOn {
		stride = 311 // one or two saves a station, others on every run
	}
	if os.Getenv("BFLOW_PREPAID_CRASH_ALL") != "" {
		stride = 1
	}
	for _, node := range []string{"x", "p1"} {
		total, _ := ppCrashRun(t, node, 0, false, 0)
		t.Logf("%s saves %d times", node, total)
		for at := 1 + rand.Int64N(stride); at <= total; at += stride { //nolint:gosec // a test's choice
			for _, after := range []bool{false, true} {
				t.Run(node+"/"+strconv.FormatInt(at, 10)+"/"+strconv.FormatBool(after), func(t *testing.T) {
					t.Parallel()
					ppCrashRun(t, node, at, after, 0)
				})
			}
		}
	}
}

// A payee dies at the save that holds the payer's close commitment, before
// it settles on it, and no resend of it gets through (one that comes after
// another period reconciled is refused as not final anyway): the payee has
// to settle the close it holds by itself.
func TestPrepaidCrashAtAcceptedClose(t *testing.T) {
	var hit atomic.Bool
	ppCrashRunWhen(t, "p1", 0, true, 0, func(l *prepaidNet) {
		l.nodes["p1"].dieWhen = func(st *Station) bool {
			return st.role == contract.RolePayee && st.closeUnsettledLocked() && hit.CompareAndSwap(false, true)
		}
	}, func(l *prepaidNet) {
		st := l.half("x", "p1").payer
		st.mu.Lock()
		defer st.mu.Unlock()
		was := st.sendDrop
		st.sendDrop = func(typ string) bool {
			return was(typ) || (typ == channel.TypeCommitment && hit.Load())
		}
	})
	if !hit.Load() {
		t.Fatal("no close was accepted")
	}
}

// A payer dies at its first save, its proposal's, before or after it is on
// file: it proposes again and is accepted.
func TestPrepaidCrashAtProposal(t *testing.T) {
	for _, node := range []string{"x", "p1"} {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprint(node, " after ", after), func(t *testing.T) {
				if after != (node == "x") {
					alikeTest(t)
				}
				t.Parallel()
				ppCrashRun(t, node, 1, after, 0)
			})
		}
	}
}

// A payer dies with its second leg's funding on chain and not on file: the
// chain then answers that it holds the transaction, and the leg goes on. It
// is never left to its refund.
func TestPrepaidCrashAtFundingSent(t *testing.T) {
	var hit atomic.Bool
	var l *prepaidNet
	ppCrashRunWhen(t, "x", 0, false, 0, func(n *prepaidNet) {
		l = n
		l.nodes["x"].dieWhen = func(st *Station) bool {
			g := st.snap.Legs[2]
			return st.role == contract.RolePayer && g != nil && g.State == "broadcast" && hit.CompareAndSwap(false, true)
		}
	}, func(*prepaidNet) {})
	if !hit.Load() {
		t.Fatal("no second leg was funded")
	}
	if g := l.half("x", "p1").payer.Info().Legs[1]; g.SettleTxid == "" || g.RefundTxid != "" {
		t.Fatalf("leg 2 is %s: settled by %q, refunded by %q", g.State, g.SettleTxid, g.RefundTxid)
	}
}

// A station dies right after the chain took each of its transactions in turn
// (fundings, settlements, credit refunds, its own refunds), before anything
// says so on file.
func TestPrepaidCrashAfterEverySend(t *testing.T) {
	for _, node := range []string{"x", "p1"} {
		_, total := ppCrashRun(t, node, 0, false, 0)
		if total < 6 {
			t.Fatalf("%s sent %d transactions, want several rolls", node, total)
		}
		first, stride := int64(1), int64(1)
		if testing.Short() {
			first, stride = 2, 4
		}
		if raceOn {
			first, stride = 1, 19 // the first transaction and two later ones
		}
		for at := first; at <= total; at += stride {
			t.Run(node+"/"+strconv.FormatInt(at, 10), func(t *testing.T) {
				t.Parallel()
				ppCrashRun(t, node, 0, false, at)
			})
		}
	}
}
