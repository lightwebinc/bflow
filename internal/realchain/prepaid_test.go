package realchain

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// A link prepaid both ways, over the pair of stations hosts_test.go runs.
const (
	prepaidDeposit = 20_000
	prepaidRefund  = 30
	// prepaidLeg is what each leg takes from the wallet.
	prepaidLeg = prepaidDeposit + 100 + station.ChangeFloorSat
	// livePrepaidBudget is the most TestLivePrepaidHosts asks each side's
	// wallet for.
	livePrepaidBudget = 6 * prepaidLeg
)

func (p *hostPair) paidHalf(i int) *station.Station {
	return p.s[1-i].h.Server().Station(p.s[i].c.ChannelID)
}

// gates reports whether each station passes the other's traffic.
func (p *hostPair) gates() bool {
	for i := range p.s {
		q := p.paidHalf(i)
		if q == nil {
			return false
		}
		in := q.Info()
		// Until a leg is funded the gate is not on the feed at all.
		if len(in.Legs) == 0 || in.Legs[0].State == "acked" || in.Gate == nil || in.Gate.Action != enforce.ActionFunded {
			return false
		}
	}
	return true
}

// passes is gates with time for what is on its way between the stations: a
// gate is throttled from a period's end until that period's commitment comes.
// It steps nothing and mines nothing, so a gate that waits for a block stays
// shut.
func (p *hostPair) passes() bool {
	for end := time.Now().Add(30 * time.Second); !p.gates(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			return false
		}
	}
	return true
}

func (p *hostPair) prepaidClosed() bool {
	return p.s[0].h.PrepaidClosed(p.s[1].name) && p.s[1].h.PrepaidClosed(p.s[0].name) &&
		p.s[0].pays.Info().Closed && p.s[1].pays.Info().Closed
}

// paidSat is what a channel paid in all: its last settled leg's end, less
// the credit a close returned.
func paidSat(in station.Info) (v uint64) {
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

// paidExactly checks that both stations of each half count what the meters
// billed, and no more than a close token and dust on top.
func (p *hostPair) paidExactly() {
	p.t.Helper()
	for i, x := range p.s {
		want, in, q := x.cum/1_000, x.pays.Info(), p.paidHalf(i).Info()
		got := paidSat(in)
		if got < want || got > want+channel.CloseTokenSat+channel.DustSat || paidSat(q) != got || in.CreditDueSat != 0 {
			p.t.Fatalf("%s pays: %d by its own file, %d by the peer's, %d metered, credit due %d\n%+v\n%+v", x.name, got, paidSat(q), want, in.CreditDueSat, in.Legs, q.Legs)
		}
	}
}

// runPrepaid is a prepaid link's life on a real chain: both halves funded, a
// station that restarts with its second leg's funding sent, an outage of the
// lanes, and one station's close, which ends both halves.
func (p *hostPair) runPrepaid(wait time.Duration, block func()) {
	t := p.t
	t.Helper()
	a, b := p.s[0], p.s[1]
	mine := block
	block = func() { mine(); p.clock.Set(p.clock.Now().Add(20 * time.Second)) }
	p.until("both first legs funded", wait, mine, p.gates)
	if x, y := a.w.Asked(), b.w.Asked(); x != prepaidLeg || y != prepaidLeg {
		t.Fatalf("asked %d and %d sat for the first legs, want %d each", x, y, prepaidLeg)
	}
	n := uint64(0)
	next := func(x, y uint64) { n++; p.meter(n, x, y); p.step() }
	for len(a.pays.Info().Legs) < 2 {
		if n == 20 {
			t.Fatal("no second leg in 20 periods")
		}
		next(2_000_000, 1_000_000)
		if !p.passes() {
			t.Fatalf("period %d: a gate is not funded", n)
		}
	}
	asked := a.w.Asked()
	p.restart(0)
	p.until("the second leg funded", wait, func() {
		mine()
		if !p.passes() {
			t.Fatal("a gate waits for a block")
		}
	}, func() bool { l := a.pays.Info().Legs; return len(l) > 1 && l[1].State == "funded" })
	if got := a.w.Asked(); got != asked {
		t.Fatalf("the restart asked the wallet again: %d sat, was %d", got, asked)
	}
	p.disconnect()
	next(0, 0)
	p.connect()
	p.step()
	next(1_000_000, 2_000_000)
	if err := a.h.CloseNeighbor(p.ctx, b.name, "test"); err != nil {
		t.Fatal(err)
	}
	next(0, 0)
	p.until("both halves closed", wait, block, p.prepaidClosed)
	p.paidExactly()
	for _, x := range p.s {
		if want := uint64(len(x.pays.Info().Legs)) * prepaidLeg; x.w.Asked() != want {
			t.Fatalf("%s: the wallet was asked for %d sat, want %d for its legs", x.name, x.w.Asked(), want)
		}
	}
}

// TestPrepaidHostsOverRealChain runs the link TestLivePrepaidHosts runs,
// over fakes.
func TestPrepaidHostsOverRealChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, _, fws := fakeHosts(t, ctx, 43, true)
	p.runPrepaid(time.Minute, func() { _, _ = nets[0].c.Mine() })
	p.refunded(nets[0].c, fws)
}

// TestLivePrepaidHosts runs two stations that prepay each other on a real
// chain. It takes the settings TestLiveChannel does and asks the wallet for
// at most 253,200 sat (12 legs). Deposits never used come back by their
// refunds only while a station runs with the state files, after 30 blocks:
// the test does not wait for them. It mines nothing.
func TestLivePrepaidHosts(t *testing.T) {
	liveHosts(t, livePrepaidBudget, true, (*hostPair).runPrepaid)
}

// refunded mines until every deposit is settled or refunded, and checks the
// chain: no leg was funded twice, no deposit is left, and no coin a wallet
// handed over went anywhere but to a leg.
func (p *hostPair) refunded(chain *labchain.Chain, fws [2]*fakeWallet) {
	p.t.Helper()
	out := func() (left string, legs map[string]bool) {
		legs = map[string]bool{}
		for _, x := range p.s {
			for _, g := range x.pays.Info().Legs {
				if g.FundingTxid == "" {
					continue
				}
				id, err := chainhash.NewHashFromHex(g.FundingTxid)
				if err != nil {
					p.t.Fatal(err)
				}
				if _, err := chain.Transaction(*id); err != nil {
					continue // never sent
				}
				if legs[g.FundingTxid] {
					p.t.Fatalf("two legs name funding %s", id)
				}
				legs[g.FundingTxid] = true
				by, ok := chain.SpentBy(transaction.Outpoint{Txid: *id, Index: g.FundingVout})
				switch {
				case !ok:
					left = fmt.Sprintf("%s leg %d (%s)", x.name, g.Index, g.State)
				case by.String() != g.SettleTxid && by.String() != g.RefundTxid:
					left = fmt.Sprintf("%s leg %d (%s) spent by %s", x.name, g.Index, g.State, by)
				}
			}
		}
		return left, legs
	}
	p.until("every deposit settled or refunded", 2*time.Minute, func() { _, _ = chain.Mine() }, func() bool { l, _ := out(); return l == "" })
	_, legs := out()
	for i := range fws {
		for _, id := range fws[i].paidTxids() {
			if by, ok := chain.SpentBy(transaction.Outpoint{Txid: id, Index: 0}); ok && !legs[by.String()] {
				p.t.Fatalf("coin %s is spent by %s, which funds no leg", id, by)
			}
		}
	}
}

// TestPrepaidHostsFaults is TestNetHostsFaults for a prepaid link. Once the
// services are back the link closes, every satoshi of service is paid once,
// and every deposit is settled or refunded. BFLOW_PREPAID_SEEDS sets how
// many seeds run.
func TestPrepaidHostsFaults(t *testing.T) {
	seeds := uint64(6)
	if testing.Short() {
		seeds = 2
	}
	if v := os.Getenv("BFLOW_PREPAID_SEEDS"); v != "" {
		if _, err := fmt.Sscan(v, &seeds); err != nil {
			t.Fatal(err)
		}
	}
	for seed := uint64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			runPrepaidFaults(t, seed)
		})
	}
}

func runPrepaidFaults(t *testing.T, seed uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)
	rng := rand.New(rand.NewPCG(seed, 0x707265)) //nolint:gosec // a test's schedule
	p, nets, lags, fws := fakeHosts(t, ctx, 200+seed, true)
	chain := nets[0].c
	mine := func() { _, _ = chain.Mine() }
	p.until("both first legs funded", time.Minute, mine, p.gates)
	long := seed%2 == 0
	n := uint64(0)
	for n < 20 {
		n++
		for i := range p.s {
			calmSide(nets[i], lags[i], fws[i])
			failSide(rng.IntN(12), chain, nets[i], lags[i], fws[i])
		}
		p.meter(n, uint64(rng.IntN(2_000))*1_000, uint64(rng.IntN(2_000))*1_000)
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
			p.clearHold(rng.IntN(2))
		}
	}
	p.connect()
	for i := range p.s {
		calmSide(nets[i], lags[i], fws[i])
		p.clearHold(i)
	}
	i := rng.IntN(2)
	if err := p.s[i].h.CloseNeighbor(ctx, p.s[1-i].name, "test"); err != nil {
		t.Fatal(err)
	}
	n++
	p.meter(n, 0, 0)
	p.until("both halves closed", 3*time.Minute, func() {
		mine()
		p.clock.Set(p.clock.Now().Add(20 * time.Second))
		for i := range p.s {
			p.clearHold(i)
		}
	}, p.prepaidClosed)
	p.paidExactly()
	p.refunded(chain, fws)
}

// A wallet whose user does not answer holds up its own next leg and nothing
// else: the station's steps stay short, the half the neighbor pays goes on,
// and the leg opens once the wallet answers.
func TestPrepaidHostsSlowWallet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	p, nets, _, fws := fakeHosts(t, ctx, 47, true)
	mine := func() { _, _ = nets[0].c.Mine() }
	p.until("both first legs funded", time.Minute, mine, p.gates)
	hang := make(chan struct{})
	fws[0].mu.Lock()
	fws[0].hang = hang
	fws[0].mu.Unlock()
	a := p.s[0]
	for n := uint64(1); n <= 16; n++ {
		p.meter(n, 2_000_000, 1_000_000)
		at := time.Now()
		_ = a.h.Step(ctx)
		if d := time.Since(at); d > 5*time.Second {
			t.Fatalf("a step took %s with the wallet waiting", d)
		}
		p.step()
		mine()
		if in := p.paidHalf(1).Info(); in.Gate.Action != enforce.ActionFunded {
			t.Fatalf("period %d: the half b pays is %s", n, in.Gate.Action)
		}
	}
	if in := a.pays.Info(); len(in.Legs) != 1 || p.paidHalf(0).Info().Gate.Action == enforce.ActionFunded {
		t.Fatalf("a's half went on without its wallet: %+v", in.Legs)
	}
	close(hang)
	p.until("a's half funded again", time.Minute, mine, p.gates)
}
