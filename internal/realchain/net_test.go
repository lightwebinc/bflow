package realchain

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

const liveNetLink = "link-a-b"

// liveNetBudget is each station's wallet budget: example values, not terms.
// Station A pays 600 sat net in period 1 and B pays 800 sat in period 2;
// each asks its wallet for the net plus three 300 sat fees (the first
// version's and two raises on the same coin).
const liveNetBudget = 2_000

// netSide is one half-channel of the live net link: its payer station, the
// peer's payee server, and the lane between them.
type netSide struct {
	c     *contract.Contract
	sv    *station.Server
	payer *station.Station
	link  *station.Link
	cum   uint64
}

func (h *netSide) payee(t *testing.T) *station.Station {
	t.Helper()
	sts := h.sv.Stations()
	if len(sts) != 1 {
		t.Fatalf("%d payee stations", len(sts))
	}
	return sts[0]
}

// TestLiveNet runs a sovereign link whose two half-channels net-settle
// (contract v4) on a real chain: station A pays the net of period 1 and
// station B the reversal of period 2, each in one transaction from its own
// BRC-100 wallet to a fresh key of the other. The payer sends the payee
// the transaction with its Merkle proof once mined; the payee checks the
// proof against its own headers and the transaction against its own net
// summary, and acknowledges it. Both stations must hold the same
// transaction for every period, and a chain that only reads audits each
// from scratch. Station B then spends period 1's commitment token to its
// own key and waits for that spend to be mined. Finality (6 blocks) is not waited for. It takes the settings TestLiveChannel
// does, spends about 2,000 sat from the wallet (plus the wallet's own fees)
// and waits for the chain's blocks. It mines nothing.
func TestLiveNet(t *testing.T) {
	cfg, walletURL, wait := liveConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*wait+5*time.Minute)
	t.Cleanup(cancel)
	a, b := liveKey(t, "net-a"), liveKey(t, "net-b")
	chainA, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	chainB, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	walletOf := func(d keys.Deriver, ch *Chain) *Wallet {
		w, err := OpenWallet(walletURL, cfg.Regtest, d, liveNetBudget, ch, cfg.Note)
		if err != nil {
			t.Fatal(err)
		}
		keep := w.Keep
		w.Keep = func(tx *transaction.Transaction) {
			t.Logf("wallet payment %s: %d sat to the net payer's key", tx.TxID(), tx.Outputs[0].Satoshis)
			keep(tx)
		}
		return w
	}
	wA, wB := walletOf(a, chainA), walletOf(b, chainB)
	tip, err := chainA.CurrentHeight(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("header source tip %d; station A %s, station B %s", tip, keys.PubKeyHex(a.IdentityKey()), keys.PubKeyHex(b.IdentityKey()))

	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	clock := &testClock{t: start}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	pol := station.Policy{SettleFeeSat: 300}
	dir := t.TempDir()
	logf := func(role contract.Role, ch string, e station.Event) {
		t.Logf("%s %.8s %-18s %s", role, ch, e.Kind, e.Detail)
	}
	tag := time.Now().UTC().Format(time.RFC3339Nano)
	half := func(label string, from, to keys.Deriver, fromChain, toChain *Chain, w *Wallet) *netSide {
		c := summary.ExampleContractV4("live net "+label+" "+tag, contract.SchemaFlow5V1, []string{liveNetLink}, []string{contract.DirEgress})
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(from.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(to.IdentityKey()), Role: "station"}
		// The deadline counts the real chain's blocks: room for a payment
		// to wait a few blocks for a miner.
		c.Enforcement.SettleBlocks = 12
		qcfg := station.Config{Role: contract.RolePayee, Deriver: to, Schedules: sch, Chain: toChain, Now: clock.Now, Policy: pol, Log: logf,
			Board: enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, clock.Now), NetSettle: true}
		pcfg := station.Config{Role: contract.RolePayer, Deriver: from, Schedules: sch, Chain: fromChain, Now: clock.Now, Policy: pol, Log: logf,
			Contract: c, StatePath: filepath.Join(dir, label+"-payer.json"), Wallet: w, NetSettle: true}
		h := &netSide{c: c}
		var err error
		if h.sv, err = station.NewServer(ctx, qcfg, filepath.Join(dir, label+"-payee")); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.sv.Close)
		if err := h.sv.Listen("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		if h.payer, err = station.NewPayer(pcfg); err != nil {
			t.Fatal(err)
		}
		if h.link, err = h.payer.Connect(ctx, h.sv.Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.link.Close)
		return h
	}
	// A pays B on ab for the carriage B provides; B pays A on ba. Each
	// station's own chain serves both of its halves.
	ab := half("a-b", a, b, chainA, chainB, wA)
	ba := half("b-a", b, a, chainB, chainA, wB)
	sides := []*netSide{ab, ba}

	quiesce := func() {
		t.Helper()
		for _, h := range sides {
			deadline := time.Now().Add(30 * time.Second)
			for stable := 0; stable < 3; time.Sleep(3 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the lane did not go quiet")
				}
				p, q := h.link.Stats(), h.sv.ConnStats()
				if p.Queued == p.Written && q.Queued == q.Written && p.Written == q.Handled && q.Written == p.Handled {
					stable++
				} else {
					stable = 0
				}
			}
		}
	}
	var stA, stB station.Sovereign
	step := func() {
		t.Helper()
		for i := 0; i < 3; i++ {
			for _, h := range sides {
				h.sv.Step(ctx)
				h.payer.Step(ctx)
			}
			quiesce()
			for _, s := range []station.Sovereign{stA, stB} {
				if s.Pays == nil {
					continue
				}
				if err := s.Step(ctx); err != nil {
					t.Fatal(err)
				}
			}
			quiesce()
		}
	}
	block := func() {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
	until := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(wait)
		for {
			step()
			if cond() {
				return
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				t.Fatalf("stopped waiting for %s after %s: A %+v B %+v", what, wait, stA.Ledger(), stB.Ledger())
			}
			block()
		}
	}
	step()
	stA = station.Sovereign{Pays: ab.payer, Paid: ba.payee(t)}
	stB = station.Sovereign{Pays: ba.payer, Paid: ab.payee(t)}
	for _, s := range []station.Sovereign{stA, stB} {
		if err := s.Check(); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("channels: A to B %s, B to A %s; station A is side a: %v", ab.c.ChannelID, ba.c.ChannelID, stA.SideA())

	period := func(n, abBytes, baBytes uint64) {
		t.Helper()
		for _, x := range []struct {
			h *netSide
			b uint64
		}{{ab, abBytes}, {ba, baBytes}} {
			x.h.cum += x.b
			for _, st := range []*station.Station{x.h.payer, x.h.payee(t)} {
				if _, err := st.Ingest(liveNetReading(x.h.c, n, x.h.cum, x.b)); err != nil {
					t.Fatal(err)
				}
			}
		}
		_, end, _ := summary.PeriodBounds(ab.c, n)
		clock.Set(end.Add(3 * time.Second))
		step()
	}
	view := func(s station.Sovereign, n uint64) station.NetView {
		for _, v := range s.Ledger() {
			if v.Period == n {
				return v
			}
		}
		return station.NetView{}
	}
	// paid: both stations hold the period paid by a Merkle proof that
	// checks against their own headers (mined, or buried and final), and
	// the payee acknowledged it.
	proven := func(st string) bool { return st == "mined" || st == "settled" }
	raws := map[uint64][]byte{}
	paid := func(n uint64) func() bool {
		return func() bool {
			va, vb := view(stA, n), view(stB, n)
			for _, v := range []station.NetView{va, vb} {
				if v.Raw != nil {
					raws[n] = v.Raw // the payer's bytes, kept until final
				}
			}
			return proven(va.State) && proven(vb.State) && (va.Acked || vb.Acked)
		}
	}
	// Period 1: A owes B 900 sat, B owes A 300 sat: A pays 600 net.
	period(1, 900_000, 300_000)
	until("the net transaction of period 1 proven on both stations", paid(1))
	// Period 2: B's carriage reverses the position: B pays 800 net.
	period(2, 0, 800_000)
	until("the net transaction of period 2 proven on both stations", paid(2))

	reader, err := OpenReader(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	wantPayer := []string{"A", "B"}
	wantSat := []uint64{600, 800}
	var net1 *transaction.Transaction // period 1's mined net transaction
	var signed int64
	for n := uint64(1); n <= 2; n++ {
		va, vb := view(stA, n), view(stB, n)
		if va.Doc != vb.Doc || va.Txid != vb.Txid || va.Height != vb.Height || va.Sat != wantSat[n-1] {
			t.Fatalf("period %d: the stations disagree or the net is wrong:\n%+v\n%+v", n, va, vb)
		}
		payer := "B"
		if (va.Payer == "a") == stA.SideA() {
			payer = "A"
			signed += int64(va.Sat)
		} else {
			signed -= int64(va.Sat)
		}
		if payer != wantPayer[n-1] {
			t.Fatalf("period %d paid by %s, want %s", n, payer, wantPayer[n-1])
		}
		// The audit: Atomic BEEF from a chain that never saw the link, SPV
		// against the header source, the payload committing to the period.
		id, err := chainhash.NewHashFromHex(va.Txid)
		if err != nil {
			t.Fatal(err)
		}
		beef, err := reader.AtomicBEEF(ctx, *id)
		if err != nil {
			t.Fatal(err)
		}
		p, err := settle.VerifyAtomicBEEF(ctx, beef, id, reader, 1)
		if err != nil {
			t.Fatal(err)
		}
		if raw := raws[n]; raw != nil && !bytes.Equal(p.Tx.Bytes(), raw) {
			t.Fatalf("period %d: the mined transaction differs from the stations' bytes", n)
		}
		if n == 1 {
			net1 = p.Tx
		}
		_, pl, err := settle.DecodeTokenLock(*p.Tx.Outputs[0].LockingScript)
		if err != nil || uint64(pl.Seq) != n || fmt.Sprintf("%x", pl.SummaryHash[:]) != va.Doc {
			t.Fatalf("period %d payload %+v: %v", n, pl, err)
		}
		var out uint64
		for _, o := range p.Tx.Outputs {
			out += o.Satoshis
		}
		t.Logf("period %d net transaction %s: %s pays %d sat, height %d, %d confirmation(s), %d outputs, %d sat out",
			n, va.Txid, payer, va.Sat, p.BlockHeight, p.Confirmations, len(p.Tx.Outputs), out)
	}
	pos := view(stA, 2).Pos // final once buried 6 blocks: not waited for here
	if !stA.SideA() {
		pos = -pos
	}
	if signed != pos || pos != -200 {
		t.Fatalf("net payments sum to %d sat A to B, the reconciled difference is %d", signed, pos)
	}
	// Both gates first: closing one station's paying half closes the
	// other's payee gate.
	for _, s := range []station.Sovereign{stA, stB} {
		if g := s.Paid.Gate().Status(); g.Action != enforce.ActionFunded || g.Stale {
			t.Fatalf("gate %+v", g)
		}
	}
	// Close: each paying half closes once period 3, the one holding the
	// close time, is reconciled, recorded and paid (nothing moves in it).
	for _, s := range []station.Sovereign{stA, stB} {
		if err := s.Close(ctx, "test"); err != nil {
			t.Fatal(err)
		}
	}
	period(3, 0, 0)
	until("both stations closed", func() bool {
		return stA.Pays.Info().Closed && stA.Paid.Info().Closed && stB.Pays.Info().Closed && stB.Paid.Info().Closed
	})
	t.Logf("net payments sum to %d sat A to B, the reconciled difference; wallets asked for %d sat (A) and %d sat (B)", signed, wA.Asked(), wB.Asked())

	// Station B collects period 1: it spends the commitment token, output 0
	// of A's net transaction, alone to its own key, and the chain mines it.
	// The token's key is "<channel_id> net 1" on A's half-channel.
	chAB, err := ab.c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	spend := collect(t, ctx, chainB, b, net1, keys.NetKeyID(chAB, 1), a.IdentityKey(), wait, block)
	t.Logf("station B collected period 1: token spend %s leaves %d sat at B's identity key", spend.TxID(), spend.Outputs[0].Satoshis)
}

// liveNetReading is a flow5-v1 reading of one link-wide flow.
func liveNetReading(c *contract.Contract, n, cum, delta uint64) meter.Reading {
	start, end, _ := summary.PeriodBounds(c, n)
	lf := leaf.Flow5V1{BytesAB: delta, BytesABCumulative: cum, Dst: "2001:db8::b:1", Src: "2001:db8::a:1", Link: liveNetLink,
		Proto: 6, Sport: 40000, Dport: 9000, FirstSeen: uint64(c.Start().Unix()), LastSeen: uint64(end.Unix()), SchemaID: leaf.SchemaFlow5V1}
	return meter.Reading{Subject: liveNetLink, Direction: leaf.DirEgress, PeriodStart: start, PeriodEnd: end, Units: delta, UnitsCum: cum,
		Epoch: 1, RecordID: fmt.Sprintf("%s/%d", liveNetLink, n), Leaves: []meter.Sample{{Leaf: lf, Cumulative: true}}}
}
