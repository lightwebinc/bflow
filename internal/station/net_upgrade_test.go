package station

import (
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/summary"
)

// oldNet is a net-settle link at rest: both stations' state files as a
// release wrote them, and the lab chain they refer to. Late is a try of
// period 1 credited long ago.
type oldNet struct {
	Files  map[string]string `json:"files"`
	Blocks [][]string        `json:"blocks"` // but the coinbase
	Clock  time.Time         `json:"clock"`
	Period uint64            `json:"period"`
	CumAB  uint64            `json:"cum_ab"`
	CumBA  uint64            `json:"cum_ba"`
	Late   string            `json:"late"`
	Tip    string            `json:"tip"`
}

// loadNetLink restores the link in testdata file name with this version.
func loadNetLink(t *testing.T, name string) (*netLink, oldNet) {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var o oldNet
	if err := json.NewDecoder(z).Decode(&o); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for p, body := range o.Files {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, p)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, p), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// The same transactions at the same heights give the same chain.
	chain, err := labchain.New(labchain.Options{Seed: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, txs := range o.Blocks {
		mined := false
		for _, s := range txs {
			raw, err := hex.DecodeString(s)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := transaction.NewTransactionFromBytes(raw)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := chain.SubmitRaw(raw); err != nil { // the faucet's: minted again
				if _, err := chain.Fund(tx.Outputs[0].LockingScript, tx.Outputs[0].Satoshis); err != nil {
					t.Fatal(err)
				}
				mined = true
			}
		}
		if !mined {
			if _, err := chain.Mine(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if h, _ := chain.Tracker().Header(chain.Height()); h.Hash().String() != o.Tip {
		t.Fatal("the chain is not the one the files were written with")
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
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
	l := &netLink{t: t, ctx: ctx, clock: &clock{t: o.Clock}, chain: chain, period: o.Period}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	pol := Policy{SettleFeeSat: 300, MineOnBroadcast: true}
	half := func(label string, from, to *keys.LocalDeriver, cum uint64) *netHalf {
		path := filepath.Join(dir, label+"-payer.json")
		sf, err := readState(path)
		if err != nil {
			t.Fatal(err)
		}
		c, err := contract.Decode(sf.Contract)
		if err != nil {
			t.Fatal(err)
		}
		h := &netHalf{c: c, cum: cum}
		h.pcfg = Config{Role: contract.RolePayer, Deriver: from, Schedules: sch, Chain: client, Now: l.clock.Now, Policy: pol,
			Contract: c, StatePath: path, Wallet: &LabWallet{D: from, F: faucet}, NetSettle: true, Lane: testLane}
		if h.sv, err = NewServer(ctx, Config{Role: contract.RolePayee, Deriver: to, Schedules: sch, Chain: client, Now: l.clock.Now, Policy: pol,
			Board: enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, l.clock.Now), NetSettle: true, Lane: testLane}, filepath.Join(dir, label+"-payee")); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.sv.Close)
		if err := h.sv.Listen("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		if h.payer, err = Restore(ctx, h.pcfg); err != nil {
			t.Fatal(err)
		}
		if h.link, err = h.payer.Connect(ctx, h.sv.Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(h.link.Close)
		return h
	}
	a, b := keys.LabDeriver("station a"), keys.LabDeriver("station b")
	l.ab, l.ba = half("a-b", a, b, o.CumAB), half("b-a", b, a, o.CumBA)
	l.stA = Sovereign{Pays: l.ab.payer, Paid: l.ba.payee(t)}
	l.stB = Sovereign{Pays: l.ba.payer, Paid: l.ab.payee(t)}
	l.step()
	return l, o
}

// TestNetUpgradeFromV0110: both stations of a link that ran v0.11.0 for 71
// periods, with a try of period 1 credited and its record dropped since,
// are restored by this version. The proof of that try, sent again, is not
// credited twice; a new late try is, and the open credit is returned once
// when the link has run on and closed.
func TestNetUpgradeFromV0110(t *testing.T) {
	t.Parallel()
	l, o := loadNetLink(t, "v0.11.0-net.json.gz")
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	b := l.stB.Pays
	b.mu.Lock()
	paid := b.snap.NetSettled[1]
	b.mu.Unlock()
	if paid == "" || paid == o.Late {
		t.Fatalf("period 1 is on file as paid by %q", paid)
	}
	again := func() {
		t.Helper()
		_, open, total := netCredits(b)
		beef, err := l.chain.AtomicBEEF(l.txid(o.Late))
		if err != nil {
			t.Fatal(err)
		}
		l.sendNet(1, beef)
		l.step()
		if _, open2, total2 := netCredits(b); open2 != open || total2 != total {
			t.Fatalf("credited twice: open %d then %d, total %d then %d", open, open2, total, total2)
		}
	}
	again()
	held := holdFirstTry(l)
	l.next(900_000, 300_000)
	n := l.period
	for i := 0; i < 20 && tryOf(netRecOf(t, l.stA, n).Try) < 2; i++ {
		l.mine(1)
	}
	l.mine(netBury)
	submitHeld(t, l, held())
	l.mine(1)
	l.mine(netBury)
	l.step()
	if own, _, total := netCredits(l.stA.Pays); own != 600 || total != 0 {
		t.Fatalf("a new late try: A counts %d", own)
	}
	if _, open, total := netCredits(b); open != 600 || total != 1200 {
		t.Fatalf("a new late try: B counts %d open of %d", open, total)
	}
	l.next(0, 0)
	again()
	if err := l.stA.Close(l.ctx, "upgrade"); err != nil {
		t.Fatal(err)
	}
	l.next(0, 300_000) // B pays the last one: A's credit stays open
	l.mine(1)
	l.mine(netBury)
	l.closedThrough(l.period)
	l.mine(1)
	again()
	for _, s := range []*Station{l.stA.Pays, l.stB.Pays} {
		s.mu.Lock()
		own, peer, ret, got := s.snap.NetCreditOwn, s.snap.NetCreditPeer, s.snap.NetReturnedSat, s.snap.NetCreditReturned
		s.mu.Unlock()
		if own != 0 || peer != 0 || ret+got != 600 {
			t.Fatalf("credit: own %d, peer's %d, returned %d, taken back %d", own, peer, ret, got)
		}
	}
	for _, s := range []*Station{l.stA.Pays, l.stB.Pays} {
		for _, k := range []string{"net_credit_disagrees", "net_credit_unpaid", "net_unsettled"} {
			if n := countEvents(s, k, ""); n != 0 {
				t.Fatalf("%d %s", n, k)
			}
		}
	}
}

// TestNetUpgradeStatementThenAck: a state file of v0.11.0 does not say
// that credit was taken from the peer's statement. The try's delayed
// NET_ACK does not count it again, and credit the statement did not hold is
// counted from the next one.
func TestNetUpgradeStatementThenAck(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	if !l.stA.SideA() {
		t.Skip("lab keys")
	}
	l.next(900_000, 300_000)
	s := l.stA.Pays
	id := chainhash.HashH([]byte("late"))
	s.mu.Lock()
	s.snap.NetLate = append(s.snap.NetLate, &netLate{Period: 1, Try: 2, Sat: 600, Mined: id.String()})
	state := func(sat uint64) {
		t.Helper()
		body, err := (&channel.NetCreditOwed{FinalPeriod: 1, CreditSat: sat}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		s.onNetCreditOwedLocked(body, []byte("{}"))
	}
	state(600)
	s.snap.NetCreditAdopted = 0 // as v0.11.0 leaves it
	s.finishLocked()
	s.mu.Unlock()
	l.ab.link.Close()
	st, err := Restore(l.ctx, l.ab.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	s = st
	s.mu.Lock()
	defer s.mu.Unlock()
	ack, err := (&channel.NetAck{Period: 1, Txid: id, CreditSat: 600}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	s.onNetAckLocked(ack)
	if s.snap.NetCreditOwn != 600 {
		t.Fatalf("credit %d after the ack, want 600", s.snap.NetCreditOwn)
	}
	state(1000)
	if s.snap.NetCreditOwn != 1000 {
		t.Fatalf("credit %d after the next statement, want 1000", s.snap.NetCreditOwn)
	}
}
