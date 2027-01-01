package realchain

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// hostSide is one station of a net-settle link, run as bflow-station runs
// it on a real chain: a station.Host over a Chain, with one Wallet for its
// payer half.
type hostSide struct {
	name   string
	d      keys.Deriver
	chain  station.Chain
	wallet func() *Wallet // a new one each start: its record is in the state file
	clear  string         // the wallet hold the next start clears

	c    *contract.Contract // the half this station pays on
	h    *station.Host
	pays *station.Station
	w    *Wallet
	link *station.Link
	cum  uint64 // on c
}

// hostPair is two such stations and the lanes between them.
type hostPair struct {
	t     *testing.T
	ctx   context.Context
	clock *testClock
	dir   string
	sch   map[string]*summary.Schedule
	s     [2]*hostSide
	// prepay: the link is prepaid both ways (prepaid_test.go), not
	// net-settled.
	prepay bool
}

func newHostPair(t *testing.T, ctx context.Context, clock *testClock, a, b *hostSide, prepay bool) *hostPair {
	t.Helper()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	p := &hostPair{t: t, ctx: ctx, clock: clock, dir: t.TempDir(), sch: map[string]*summary.Schedule{ref: ex}, s: [2]*hostSide{a, b}, prepay: prepay}
	tag := time.Now().UTC().Format(time.RFC3339Nano)
	for i, x := range p.s {
		to := p.s[1-i]
		c := summary.ExampleContractV4("hosts "+x.name+" "+tag, contract.SchemaFlow5V1, []string{liveNetLink}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(x.d.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.d.IdentityKey()), Role: "station"}
		c.Enforcement.SettleBlocks = 12 // room for a payment to wait a few blocks for a miner
		if prepay {
			c.Arrangement.Discipline, c.Enforcement.SettleBlocks = contract.DisciplinePrepay, 0
			c.Settlement.PrepayCapSat, c.Settlement.MaxUnsettledPeriods = 3_000, 100
		}
		x.c = c
	}
	for i := range p.s {
		p.open(i)
	}
	p.connect()
	return p
}

// open starts station i from its state files, as the daemon does.
func (p *hostPair) open(i int) {
	p.t.Helper()
	x, to := p.s[i], p.s[1-i]
	base := station.Config{Deriver: x.d, Schedules: p.sch, Chain: x.chain, Now: p.clock.Now, Policy: station.Policy{SettleFeeSat: 300},
		Log: func(role contract.Role, ch string, e station.Event) {
			p.t.Logf("%s %s %.8s %-18s %s", x.name, role, ch, e.Kind, e.Detail)
		}}
	var err error
	if x.h, err = station.NewHost(p.ctx, station.HostConfig{Payee: base, StateDir: filepath.Join(p.dir, x.name+"-payee"),
		Neighbors: []station.Neighbor{{Name: to.name, Key: to.d.IdentityKey(), Relation: station.RelationPeer, Prepay: p.prepay}}}); err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(x.h.Close)
	if err := x.h.Server().Listen("127.0.0.1:0"); err != nil {
		p.t.Fatal(err)
	}
	x.w = x.wallet()
	pc := base
	pc.Role, pc.NetSettle, pc.Wallet = contract.RolePayer, true, x.w
	if p.prepay {
		pc.NetSettle, pc.WalletBudgetSat = false, x.w.Budget
		pc.Policy.PrepaidLink, pc.Policy.DepositSat, pc.Policy.RefundBlocks = true, prepaidDeposit, prepaidRefund
	}
	pc.StatePath, pc.ClearWalletHold = filepath.Join(p.dir, x.name+"-payer.json"), x.clear
	x.clear = ""
	if _, serr := os.Stat(pc.StatePath); errors.Is(serr, fs.ErrNotExist) {
		pc.Contract = x.c
		x.pays, err = station.NewPayer(pc)
	} else {
		x.pays, err = station.Restore(p.ctx, pc)
	}
	if err != nil {
		p.t.Fatal(err)
	}
	if err := x.h.Attach(to.name, x.pays); err != nil {
		p.t.Fatal(err)
	}
}

// disconnect drops both lanes; connect brings up those that are down.
func (p *hostPair) disconnect() {
	for _, x := range p.s {
		if x.link != nil {
			x.link.Close()
			x.link = nil
		}
	}
}

func (p *hostPair) connect() {
	p.t.Helper()
	for i, x := range p.s {
		if x.link != nil {
			continue
		}
		var err error
		if x.link, err = x.pays.Connect(p.ctx, p.s[1-i].h.Server().Addr()); err != nil {
			p.t.Fatal(err)
		}
		p.t.Cleanup(x.link.Close)
	}
}

// restart stops station i and starts it from its state files.
func (p *hostPair) restart(i int) {
	p.t.Helper()
	p.disconnect()
	p.s[i].h.CollectWallets(DefaultWalletTimeout) // as if the user had answered before the stop
	p.s[i].h.Close()
	p.open(i)
	p.connect()
}

// step is a few steps of both stations, with room for their messages.
func (p *hostPair) step() {
	p.t.Helper()
	for i := 0; i < 3; i++ {
		for _, x := range p.s {
			if err := x.h.Step(p.ctx); err != nil {
				p.t.Logf("%s: %v", x.name, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// meter feeds period n on every station that meters it, and sets the clock
// past its end: a's bytes are the carriage a pays for, b's the ones b does.
// The first period waits for the pairing, however slow the machine is.
func (p *hostPair) meter(n, a, b uint64) {
	p.t.Helper()
	if n == 1 && !p.prepay {
		p.paired(time.Minute)
	}
	for i, bytes := range []uint64{a, b} {
		x := p.s[i]
		x.cum += bytes
		sts := []*station.Station{x.pays}
		if q := p.s[1-i].h.Server().Station(x.c.ChannelID); q != nil {
			sts = append(sts, q)
		} else {
			p.t.Fatalf("%s's half is not held by its peer", x.name)
		}
		for _, st := range sts {
			if _, err := st.Ingest(liveNetReading(x.c, n, x.cum, bytes)); err != nil {
				p.t.Fatal(err)
			}
		}
	}
	_, end, _ := summary.PeriodBounds(p.s[0].c, n)
	p.clock.Set(end.Add(3 * time.Second))
}

// view is period n on station i's ledger.
func (p *hostPair) view(i int, n uint64) station.NetView {
	sv, ok := p.s[i].h.Link(p.s[1-i].name)
	if ok {
		for _, v := range sv.Ledger() {
			if v.Period == n {
				return v
			}
		}
	}
	return station.NetView{}
}

func (p *hostPair) until(what string, wait time.Duration, block func(), cond func() bool) {
	p.t.Helper()
	for end := time.Now().Add(wait); ; block() {
		p.step()
		if cond() {
			return
		}
		if time.Now().After(end) || p.ctx.Err() != nil {
			p.t.Fatalf("stopped waiting for %s after %s", what, wait)
		}
	}
}

// paired waits until each station holds both halves of the link.
func (p *hostPair) paired(wait time.Duration) {
	p.t.Helper()
	p.until("the pairing", wait, func() {}, func() bool {
		_, x := p.s[0].h.Link(p.s[1].name)
		_, y := p.s[1].h.Link(p.s[0].name)
		return x && y
	})
}

func proven(v station.NetView) bool { return v.State == "mined" || v.State == "settled" }

// agreed: period n is proven on both stations, by one transaction of one
// document, acknowledged to its payer.
func (p *hostPair) agreed(n uint64) bool {
	a, b := p.view(0, n), p.view(1, n)
	return proven(a) && proven(b) && a.Txid == b.Txid && a.Doc == b.Doc && (a.Acked || b.Acked)
}

// run is a link's life on a real chain as two daemons see it: a net payment
// whose station restarts before it is mined, an outage of the lanes over a
// period the other station pays, a close asked for by one side.
func (p *hostPair) run(wait time.Duration, block func()) {
	t := p.t
	t.Helper()
	a, b := p.s[0], p.s[1]
	p.paired(wait)
	// Period 1: a pays 600 net. Its station restarts with the payment sent.
	p.meter(1, 900_000, 300_000)
	p.until("the net payment of period 1", wait, func() {}, func() bool { return p.view(0, 1).Txid != "" })
	first, asked := p.view(0, 1).Txid, a.w.Asked()
	p.restart(0)
	if a.w.Asked() != asked {
		t.Fatalf("the restarted wallet's record says %d sat asked, want %d", a.w.Asked(), asked)
	}
	p.until("period 1 proven on both stations", wait, block, func() bool { return p.agreed(1) })
	if got := p.view(0, 1).Txid; got != first || a.w.Asked() != asked {
		t.Fatalf("after the restart period 1 is paid by %s (%d sat asked), before by %s (%d)", got, a.w.Asked(), first, asked)
	}
	// Periods 2 and 3 pass with the lanes down: b owes 800 net of period 2.
	p.disconnect()
	p.meter(2, 0, 800_000)
	p.step()
	p.meter(3, 0, 0)
	p.step()
	if n := p.view(1, 2); n.State != "" {
		t.Fatalf("period 2 on the ledger with no lane: %+v", n)
	}
	p.connect()
	p.until("period 2 proven on both stations", wait, block, func() bool { return p.agreed(2) })
	// a closes in period 4.
	if err := a.h.CloseNeighbor(p.ctx, b.name, "test"); err != nil {
		t.Fatal(err)
	}
	p.meter(4, 0, 0)
	p.until("both stations closed", wait, block, func() bool {
		return a.pays.Info().Closed && b.pays.Info().Closed
	})
	if x, y := a.w.Asked(), b.w.Asked(); x != 600+900 || y != 800+900 {
		t.Fatalf("wallets asked for %d and %d sat, want one payment each (1500, 1700)", x, y)
	}
	for n, sat := range map[uint64]uint64{1: 600, 2: 800} {
		if v := p.view(0, n); v.Sat != sat || v.Try != 1 {
			t.Fatalf("period %d: %+v, want %d sat in one try", n, v, sat)
		}
	}
}

// fakeHosts is a pair over one faked real chain, each side with its own
// view of it.
func fakeHosts(t *testing.T, ctx context.Context, seed uint64, prepay bool) (*hostPair, [2]*network, [2]*lagging, [2]*fakeWallet) {
	t.Helper()
	n := newNetwork(t, seed)
	var nets [2]*network
	var lags [2]*lagging
	var fws [2]*fakeWallet
	var sides [2]*hostSide
	clock := &testClock{t: time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)}
	for i, name := range []string{"a", "b"} {
		// One chain, two services: each side's fail on their own.
		nets[i] = &network{c: n.c, sent: map[string]int{}, forced: map[string]string{}, spentBy: map[string]string{}}
		lags[i], fws[i] = &lagging{t: n.c.Tracker()}, &fakeWallet{c: n.c}
		d, ch, fw := keys.LabDeriver("hosts "+name), chainOver(nets[i], lags[i]), fws[i]
		sides[i] = &hostSide{name: name, d: d, chain: Pace(ctx, ch), wallet: func() *Wallet {
			return &Wallet{D: d, W: fw, Budget: 1_000_000, Keep: ch.Remember, Now: clock.Now, Life: ctx}
		}}
	}
	return newHostPair(t, ctx, clock, sides[0], sides[1], prepay), nets, lags, fws
}

// TestNetHostsOverRealChain runs the link TestLiveNetHosts runs, over fakes.
func TestNetHostsOverRealChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, _, _ := fakeHosts(t, ctx, 41, false)
	p.run(time.Minute, func() {
		_, _ = nets[0].c.Mine()
	})
}

// TestLiveNetHosts runs two stations as bflow-station runs them on a real
// chain, with a restart before the first net payment is mined, an outage of
// the lanes, and a close by one side. It takes the settings TestLiveChannel
// does, asks the wallet for 3,200 sat (plus the wallet's own fees), and
// waits for the chain's blocks. It mines nothing.
func TestLiveNetHosts(t *testing.T) {
	liveHosts(t, liveNetBudget, false, (*hostPair).run)
}

// liveHosts runs run over two stations on the live chain liveConfig names.
func liveHosts(t *testing.T, budget uint64, prepay bool, run func(p *hostPair, wait time.Duration, block func())) {
	t.Helper()
	cfg, walletURL, wait := liveConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*wait+5*time.Minute)
	t.Cleanup(cancel)
	var sides [2]*hostSide
	for i, name := range []string{"a", "b"} {
		d := liveKey(t, "hosts-"+name)
		ch, err := Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		w, err := OpenWallet(walletURL, cfg.Regtest, d, budget, ch, cfg.Note)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.CheckNetwork(ctx); err != nil {
			t.Fatal(err)
		}
		w.Life = ctx
		sides[i] = &hostSide{name: name, d: d, chain: Pace(ctx, ch), wallet: w.ForChannel}
	}
	clock := &testClock{t: time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)}
	run(newHostPair(t, ctx, clock, sides[0], sides[1], prepay), wait, func() {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	})
}

// TestNetHostsFaults is a seeded run of the same link under the failures of
// a real chain's services, each side's on their own: the broadcaster down
// or losing its answer, no status, no proof, a chain view that fails, a
// header source behind or down, any of them slower than a step waits, in
// half the seeds with more than a minute between steps, a wallet that denies, breaks off or pays
// and answers nothing (held until an operator clears it), stations
// restarted and lanes down at any time. Once the services are back every
// period is paid by exactly one mined transaction both stations hold, and
// no coin a wallet handed over went anywhere else.
func TestNetHostsFaults(t *testing.T) {
	seeds := uint64(6)
	if testing.Short() {
		seeds = 2
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			runHostFaults(t, seed)
		})
	}
}

// calmSide ends every failure of one side's services.
func calmSide(n *network, l *lagging, w *fakeWallet) {
	n.set(func() { n.submitErr, n.statusErr, n.proofErr, n.txErr, n.slow = nil, nil, nil, nil, 0 })
	l.mu.Lock()
	l.cap, l.err, l.slow = 0, nil, 0
	l.mu.Unlock()
	w.mu.Lock()
	w.err, w.noBEEF = nil, false
	w.mu.Unlock()
}

// failSide gives one side's services failure k (11 and more: none).
func failSide(k int, chain *labchain.Chain, n *network, l *lagging, w *fakeWallet) {
	down := errors.New("connection reset by peer")
	switch k {
	case 0:
		n.set(func() { n.submitErr = down })
	case 1:
		n.set(func() { n.statusErr = down })
	case 2:
		n.set(func() { n.proofErr = down })
	case 3:
		n.set(func() { n.txErr = down })
	case 4:
		l.setCap(max(chain.Height(), 3) - 2)
	case 5:
		l.mu.Lock()
		l.err = down
		l.mu.Unlock()
	case 6:
		w.mu.Lock()
		w.err = errors.New("user denied the request")
		w.mu.Unlock()
	case 7:
		w.mu.Lock()
		w.err = down
		w.mu.Unlock()
	case 8:
		w.mu.Lock()
		w.noBEEF = true
		w.mu.Unlock()
	case 9:
		n.set(func() { n.slow = slowAnswer })
	case 10:
		l.set(func() { l.slow = slowAnswer })
	}
}

// clearHold is the operator clearing station i's wallet hold, if any.
func (p *hostPair) clearHold(i int) {
	p.t.Helper()
	if h := p.s[i].w.Held(); h != nil {
		p.s[i].clear = h.KeyID
		p.restart(i)
	}
}

func runHostFaults(t *testing.T, seed uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	rng := rand.New(rand.NewPCG(seed, 0x6e6574)) //nolint:gosec // a test's schedule
	p, nets, lags, fws := fakeHosts(t, ctx, 100+seed, false)
	chain := nets[0].c
	mine := func() { _, _ = chain.Mine() }
	calm := func(i int) { calmSide(nets[i], lags[i], fws[i]) }
	clearHold := p.clearHold
	p.step()
	const periods = 12
	long := seed%2 == 0 // its steps are more than a minute apart
	pos := int64(0)
	for n := uint64(1); n <= periods; n++ {
		for i := range p.s {
			calm(i)
			failSide(rng.IntN(12), chain, nets[i], lags[i], fws[i])
		}
		a, b := uint64(rng.IntN(1_000))*1_000, uint64(rng.IntN(1_000))*1_000
		p.meter(n, a, b)
		pos += int64(a) - int64(b) //nolint:gosec // small
		for k := rng.IntN(3); k >= 0; k-- {
			p.step()
			if long {
				time.Sleep(2 * slowAnswer)
				for _, x := range p.s {
					age(x.chain.(*Paced), answerKeep+time.Second)
				}
			}
			mine()
		}
		switch rng.IntN(5) {
		case 0:
			p.restart(rng.IntN(2))
		case 1:
			p.disconnect()
		default:
			p.connect()
		}
		if rng.IntN(3) == 0 {
			i := rng.IntN(2)
			clearHold(i)
		}
	}
	// The services are back; the operator clears what holds are left.
	p.connect()
	for i := range p.s {
		calm(i)
		clearHold(i)
	}
	p.until("every period final on both stations", 2*time.Minute, func() {
		mine()
		p.clock.Set(p.clock.Now().Add(20 * time.Second))
	}, func() bool {
		for n := uint64(1); n <= periods; n++ {
			for i := range p.s {
				if s := p.view(i, n).State; s != "settled" && s != "none" {
					return false
				}
			}
		}
		return true
	})
	sum := int64(0)
	seen := map[string]bool{}
	for n := uint64(1); n <= periods; n++ {
		a, b := p.view(0, n), p.view(1, n)
		if a.Doc != b.Doc || a.Txid != b.Txid || a.Sat != b.Sat || a.Try > 1 || b.Try > 1 {
			t.Fatalf("period %d: %+v and %+v", n, a, b)
		}
		if a.Sat == 0 {
			continue // a change below the minimum is carried forward
		}
		if a.Txid == "" || seen[a.Txid] {
			t.Fatalf("period %d is paid by %q, or that transaction pays two periods", n, a.Txid)
		}
		seen[a.Txid] = true
		sv, _ := p.s[0].h.Link("b")
		if (a.Payer == "a") == sv.SideA() {
			sum += int64(a.Sat) //nolint:gosec // small
		} else {
			sum -= int64(a.Sat) //nolint:gosec // small
		}
	}
	carried, least := pos/1_000-sum, int64(p.s[0].c.Pricing.MinimumSettlementSat) //nolint:gosec // small
	if carried >= least || carried <= -least {
		t.Fatalf("paid %d sat net of %d: %d is left, more than a carried change", sum, pos/1_000, carried)
	}
	// Every coin a wallet handed over that is spent is spent by one of
	// those transactions: no other net payment is on the chain.
	for i := range fws {
		for _, id := range fws[i].paidTxids() {
			by, ok := chain.SpentBy(transaction.Outpoint{Txid: id, Index: 0})
			if ok && !seen[by.String()] {
				t.Fatalf("coin %s is spent by %s, which pays no period", id, by)
			}
			if ok {
				if tx, err := chain.Transaction(by); err != nil {
					t.Fatal(err)
				} else if _, _, err := settle.DecodeTokenLock(*tx.Outputs[0].LockingScript); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}
