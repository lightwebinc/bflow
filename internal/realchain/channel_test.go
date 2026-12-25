package realchain

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

const subject = "cu_lab000000001"

// Example values of the test channel, not terms: one leg holds a 6,000 sat
// deposit, so the wallet is asked for 7,100 (deposit, funding fee 100, and
// the 1,000 the station adds).
const (
	testDeposit = 6_000
	testNeed    = testDeposit + 100 + 1_000
)

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

// rig is a payer station and a payee server over the payment lane, each
// with a chain of its own, as two processes would have.
type rig struct {
	t     *testing.T
	ctx   context.Context
	clock *testClock
	c     *contract.Contract
	sv    *station.Server
	payer *station.Station
	pcfg  station.Config
	qcfg  station.Config
	dir   string
	link  *station.Link
	cum   map[string]uint64
}

func newRig(t *testing.T, ctx context.Context, payerD, payeeD keys.Deriver, payerChain, payeeChain station.Chain, w station.Wallet, opts ...func(*contract.Contract, *station.Policy)) *rig {
	t.Helper()
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	r := &rig{t: t, ctx: ctx, clock: &testClock{t: start}, cum: map[string]uint64{}}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	sch := map[string]*summary.Schedule{ref: ex}
	r.c = summary.ExampleContract("real chain "+t.Name()+time.Now().String(), contract.SchemaUsageV1, []string{subject}, []string{contract.DirEgress, contract.DirIngress})
	r.c.Parties.Payer.IdentityKey = keys.PubKeyHex(payerD.IdentityKey())
	r.c.Parties.Payee.IdentityKey = keys.PubKeyHex(payeeD.IdentityKey())
	r.c.Settlement.PrepayCapSat = 1_000
	r.c.Settlement.MaxUnsettledPeriods = 1_000 // no settlement by elapsed periods: the close settles
	pol := station.Policy{DepositSat: testDeposit, SettleFeeSat: 300, RefundFeeSat: 200, FundingFeeSat: 100}
	ppol := pol
	for _, o := range opts {
		o(r.c, &ppol)
	}
	dir := t.TempDir()
	r.dir = dir
	board := enforce.NewBoard(enforce.Throttle{BytesPerSecond: 1000}, r.clock.Now)
	logf := func(role contract.Role, _ string, e station.Event) { t.Logf("%s %-20s %s", role, e.Kind, e.Detail) }
	qcfg := station.Config{Role: contract.RolePayee, Deriver: payeeD, Schedules: sch, Chain: payeeChain, Now: r.clock.Now, Board: board, Policy: pol, Log: logf}
	pcfg := station.Config{Role: contract.RolePayer, Deriver: payerD, Schedules: sch, Chain: payerChain, Now: r.clock.Now, Policy: ppol,
		Contract: r.c, StatePath: filepath.Join(dir, "payer.json"), Wallet: w, Log: logf}
	var err error
	if r.sv, err = station.NewServer(ctx, qcfg, filepath.Join(dir, "payee")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.sv.Close)
	if err := r.sv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	r.pcfg, r.qcfg = pcfg, qcfg
	if r.payer, err = station.NewPayer(pcfg); err != nil {
		t.Fatal(err)
	}
	if r.link, err = r.payer.Connect(ctx, r.sv.Addr()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.link.Close)
	return r
}

// quiesce waits until the lane has delivered everything queued.
func (r *rig) quiesce() {
	r.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for stable := 0; time.Now().Before(deadline); time.Sleep(3 * time.Millisecond) {
		p, q := r.link.Stats(), r.sv.ConnStats()
		if p.Queued == p.Written && q.Queued == q.Written && p.Written == q.Handled && q.Written == p.Handled {
			if stable++; stable >= 3 {
				return
			}
		} else {
			stable = 0
		}
	}
	r.t.Fatal("the lane did not go quiet")
}

func (r *rig) step() {
	r.t.Helper()
	for i := 0; i < 2; i++ {
		r.sv.Step(r.ctx)
		r.quiesce()
		r.payer.Step(r.ctx)
		r.quiesce()
	}
}

func (r *rig) payee() *station.Station {
	r.t.Helper()
	sts := r.sv.Stations()
	if len(sts) != 1 {
		r.t.Fatalf("%d payee stations", len(sts))
	}
	return sts[0]
}

// until steps both sides until cond holds, running between (a block, or a
// wait for one) after each step that did not get there.
func (r *rig) until(what string, timeout time.Duration, cond func() bool, between func()) {
	r.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		r.step()
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out after %s waiting for %s; payer %+v", timeout, what, r.payer.Info())
		}
		if r.ctx.Err() != nil {
			r.t.Fatalf("stopped waiting for %s: %v", what, r.ctx.Err())
		}
		between()
	}
}

// period meters one period of the same traffic on both sides and closes it.
func (r *rig) period(n, bytes uint64) {
	r.t.Helper()
	ps, pe, _ := summary.PeriodBounds(r.c, n)
	for name, st := range map[string]*station.Station{"payee": r.payee(), "payer": r.payer} {
		r.cum[name] += bytes
		w := &meter.UsageWire{
			ConsumerID: subject, EdgeID: "lab-edge-1", Bytes: bytes, BytesTotal: r.cum[name], Epoch: 1,
			RecordID: fmt.Sprintf("%s-%d", name, n), PeriodStart: canon.FormatTime(ps), PeriodEnd: canon.FormatTime(pe),
			Classes: map[string]meter.ClassVolume{"tx": {Bytes: bytes}},
		}
		rd, ok, err := meter.UsageRecordConfig{Contract: r.c, EdgeID: "lab-edge-1"}.Map(w, 0)
		if err != nil || !ok {
			r.t.Fatalf("map: %v", err)
		}
		if _, err := st.Ingest(rd); err != nil {
			r.t.Fatal(err)
		}
	}
	r.clock.Set(pe.Add(3 * time.Second))
	r.step()
}

func legState(in station.Info, leg uint32) string {
	for _, l := range in.Legs {
		if l.Index == leg {
			return l.State
		}
	}
	return ""
}

// run opens a prepaid channel, funds leg 1, pays for three periods and
// closes; block is what happens between two steps that wait on the chain.
// It returns the funding and the settlement txids once the payer has
// verified the mined settlement by SPV.
func (r *rig) run(wait time.Duration, block func()) (funding, settlement chainhash.Hash) {
	r.t.Helper()
	r.until("leg 1 funded on both sides", wait, func() bool {
		return legState(r.payer.Info(), 1) == "funded" && len(r.sv.Stations()) == 1 && legState(r.payee().Info(), 1) == "funded"
	}, block)
	for n := uint64(1); n <= 3; n++ {
		r.period(n, 300_000) // 300 sat a period at the example rate
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if pi.Reconciled != 3 || qi.Reconciled != 3 || qi.BestCum < 900 || qi.BestCum != pi.BestCum || qi.Gate.Action != enforce.ActionFunded {
		r.t.Fatalf("after three periods: payer %+v payee %+v", pi, qi)
	}
	if len(pi.Legs) != 1 {
		r.t.Fatalf("the channel rolled a leg: %+v", pi.Legs)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		r.t.Fatal(err)
	}
	r.until("the close settlement verified by the payer", wait, func() bool {
		in := r.payer.Info()
		return in.Closed && legState(in, 1) == "settled" && !in.Pending
	}, block)
	pi = r.payer.Info()
	f, err := chainhash.NewHashFromHex(pi.Legs[0].FundingTxid)
	if err != nil {
		r.t.Fatal(err)
	}
	s, err := chainhash.NewHashFromHex(pi.Legs[0].SettleTxid)
	if err != nil {
		r.t.Fatalf("no settlement txid: %+v", pi.Legs[0])
	}
	return *f, *s
}

// collectFeeSat is the fee of the payee's spend of a commitment token (one
// input, one output, about 160 bytes): an example value, not a term.
const collectFeeSat = 200

// collect is the payee collecting a mined settlement: it spends the
// commitment token, output 0 of src, locked to d's key under keyID with the
// payer as counterparty, to a P2PKH of d's own identity key, sends the
// spend through chain, waits for it to be mined (block is what happens
// between two looks) and checks its proof by SPV. The token is retired.
func collect(t *testing.T, ctx context.Context, chain *Chain, d keys.Deriver, src *transaction.Transaction, keyID string, payer *ec.PublicKey, wait time.Duration, block func()) *transaction.Transaction {
	t.Helper()
	in := settle.WalletInput{Tx: src, Vout: 0, KeyID: keyID, Counterparty: keys.Other(payer)}
	tx := transaction.NewTransaction()
	sat, i, err := settle.AddTokenInput(tx, d, in)
	if err != nil {
		t.Fatalf("collect %s: %v", src.TxID(), err)
	}
	if sat <= collectFeeSat {
		t.Fatalf("collect %s: the token holds %d sat, the fee is %d", src.TxID(), sat, collectFeeSat)
	}
	to, err := settle.P2PKH(d.IdentityKey())
	if err != nil {
		t.Fatal(err)
	}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: sat - collectFeeSat, LockingScript: to})
	if err := settle.SignTokenInput(tx, d, i, in); err != nil {
		t.Fatal(err)
	}
	id := *tx.TxID()
	raw := tx.Bytes()
	chain.Remember(src)
	deadline := time.Now().Add(wait)
	for sent := false; ; block() {
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("stopped waiting for the token spend %s (sent: %v)", id, sent)
		}
		if !sent {
			switch _, err := chain.Submit(ctx, raw); {
			case err == nil:
				sent = true
				t.Logf("token spend %s sent: output 0 of %s (%d sat) to the payee's own key, %d sat after a %d sat fee, %d bytes", id, src.TxID(), sat, sat-collectFeeSat, collectFeeSat, len(raw))
			case errors.Is(err, ErrNoVerdict):
				continue
			default:
				t.Fatalf("the network did not take the token spend %s: %v", id, err)
			}
		}
		beef, err := chain.AtomicBEEF(ctx, id)
		switch {
		case errors.Is(err, ErrNotMined):
			continue
		case err != nil:
			t.Fatalf("proof of the token spend %s: %v", id, err)
		}
		p, err := settle.VerifyAtomicBEEF(ctx, beef, &id, chain, 1)
		if err != nil {
			t.Fatalf("SPV of the token spend %s: %v", id, err)
		}
		t.Logf("token spend %s mined: height %d, %d confirmation(s)", id, p.BlockHeight, p.Confirmations)
		return p.Tx
	}
}

// audit checks the mined settlement from scratch, as a third party would:
// Atomic BEEF from a chain that never saw the channel, SPV against the
// header source, the MCH payload naming the contract.
func (r *rig) audit(c *Chain, funding, settlement chainhash.Hash) (fund, set *settle.Proof) {
	r.t.Helper()
	var err error
	for _, x := range []struct {
		id  chainhash.Hash
		out **settle.Proof
	}{{funding, &fund}, {settlement, &set}} {
		beef, err := c.AtomicBEEF(r.ctx, x.id)
		if err != nil {
			r.t.Fatalf("evidence of %s: %v", x.id, err)
		}
		if *x.out, err = settle.VerifyAtomicBEEF(r.ctx, beef, &x.id, c, 1); err != nil {
			r.t.Fatalf("SPV of %s: %v", x.id, err)
		}
	}
	if fund.Tx.Outputs[0].Satoshis != testDeposit {
		r.t.Fatalf("funding output 0 is %d sat", fund.Tx.Outputs[0].Satoshis)
	}
	if in := set.Tx.Inputs[0]; *in.SourceTXID != funding || in.SourceTxOutIndex != 0 {
		r.t.Fatal("the settlement does not spend the funding output")
	}
	if len(set.Tx.Outputs) < 1 || len(set.Tx.Outputs) > 2 || set.Tx.Outputs[0].LockingScript == nil {
		r.t.Fatalf("settlement has %d outputs", len(set.Tx.Outputs))
	}
	_, pl, err := settle.DecodeTokenLock(*set.Tx.Outputs[0].LockingScript)
	if err != nil {
		r.t.Fatalf("commitment token: %v", err)
	}
	hash, err := r.c.Hash()
	if err != nil {
		r.t.Fatal(err)
	}
	if pl.ContractHash != hash || pl.Seq != settle.SeqClose {
		r.t.Fatalf("MCH payload names contract %x seq %d", pl.ContractHash, pl.Seq)
	}
	if got, want := set.Tx.Outputs[0].Satoshis, r.payee().Info().BestCum; got != want {
		r.t.Fatalf("settlement pays %d sat, best commitment %d", got, want)
	}
	return fund, set
}

// TestChannelOverRealChain runs a whole channel through the real-chain seam
// with every service faked over a synthetic lab chain: a wallet payment
// funds the leg, the funding and the settlement go out through the
// broadcaster in Extended Format, each side waits for blocks it does not
// mine, and each proof is checked against a header source.
func TestChannelOverRealChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	n := newNetwork(t, 31)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	payerHS, payeeHS := &lagging{t: n.c.Tracker()}, &lagging{t: n.c.Tracker()}
	payerChain, payeeChain := chainOver(n, payerHS), chainOver(n, payeeHS)
	fw := &fakeWallet{c: n.c}
	w := &Wallet{D: payerD, W: fw, Budget: testNeed, Keep: payerChain.Remember}
	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w)

	// The payee's header source is one block behind the payer's when the
	// funding evidence arrives: it must wait, not refuse the leg.
	blocks := 0
	block := func() {
		if _, err := n.c.Mine(); err != nil {
			t.Fatal(err)
		}
		blocks++
		if blocks == 1 {
			payeeHS.setCap(n.c.Height() - 1)
			r.step()
			if got := legState(r.payer.Info(), 1); got != "funded" {
				t.Fatalf("payer leg after its block: %s", got)
			}
			if got := legState(r.payee().Info(), 1); got == "funded" {
				t.Fatal("the payee took funding its header source has not reached")
			}
			// The payer's first commitment reached a payee that could not
			// check the funding yet and was refused; the payee takes the
			// funding once its headers catch up, and the next commitment.
			payeeHS.setCap(0)
		}
	}
	funding, settlement := r.run(time.Minute, block)
	if fw.callCount() != 1 || w.Asked() != testNeed {
		t.Fatalf("wallet asked %d times for %d sat", fw.callCount(), w.Asked())
	}
	if n.sentCount(funding.String()) != 1 || n.sentCount(settlement.String()) != 1 {
		t.Fatalf("broadcasts: funding %d, settlement %d", n.sentCount(funding.String()), n.sentCount(settlement.String()))
	}
	_, set := r.audit(chainOver(n, &lagging{t: n.c.Tracker()}), funding, settlement)
	// The payee collects: it spends the close's commitment token alone.
	ch, err := r.c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	spend := collect(t, ctx, payeeChain, payeeD, set.Tx, keys.CloseKeyID(ch), payerD.IdentityKey(), time.Minute, block)
	if n.sentCount(spend.TxID().String()) != 1 || spend.Outputs[0].Satoshis != set.Tx.Outputs[0].Satoshis-collectFeeSat {
		t.Fatalf("token spend: sent %d times, pays %d sat", n.sentCount(spend.TxID().String()), spend.Outputs[0].Satoshis)
	}
	if by, err := payeeChain.SpentBy(ctx, transaction.Outpoint{Txid: settlement, Index: 0}); err != nil || by == nil || *by.TxID() != *spend.TxID() {
		t.Fatalf("the chain view does not show the token spent by the payee's spend: %v", err)
	}
}

// TestWalletHoldOutlivesARestart: a payment the wallet may have made holds
// the payer across restarts, with the amount counted; a restart with the
// hold cleared by the operator asks the wallet again.
func TestWalletHoldOutlivesARestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	n := newNetwork(t, 32)
	payerD, payeeD := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	payerChain, payeeChain := chainOver(n, &lagging{t: n.c.Tracker()}), chainOver(n, &lagging{t: n.c.Tracker()})
	fw := &fakeWallet{c: n.c, err: errors.New("connection reset by peer")}
	w := &Wallet{D: payerD, W: fw, Budget: 2 * testNeed, Keep: payerChain.Remember}
	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w)
	r.step()
	r.step()
	if fw.callCount() != 1 || w.Held() == nil || w.Asked() != testNeed || len(r.payer.Info().Legs) != 0 {
		t.Fatalf("lost answer: %d calls, hold %+v, asked %d", fw.callCount(), w.Held(), w.Asked())
	}
	fw.mu.Lock()
	fw.err = nil // the wallet is fine from here on
	fw.mu.Unlock()
	restart := func(clear string) *Wallet {
		t.Helper()
		r.link.Close()
		nw := &Wallet{D: payerD, W: fw, Budget: 2 * testNeed, Keep: payerChain.Remember}
		r.pcfg.Wallet, r.pcfg.ClearWalletHold = nw, clear
		var err error
		if r.payer, err = station.Restore(ctx, r.pcfg); err != nil {
			t.Fatal(err)
		}
		if r.link, err = r.payer.Connect(ctx, r.sv.Addr()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.link.Close)
		r.step()
		r.step()
		return nw
	}
	w2 := restart("")
	if fw.callCount() != 1 || w2.Held() == nil || w2.Held().KeyID != w.Held().KeyID || w2.Asked() != testNeed || len(r.payer.Info().Legs) != 0 {
		t.Fatalf("after a restart: %d calls, hold %+v, asked %d", fw.callCount(), w2.Held(), w2.Asked())
	}
	w3 := restart(w.Held().KeyID)
	if fw.callCount() != 2 || w3.Held() != nil || w3.Asked() != 2*testNeed || len(r.payer.Info().Legs) != 1 {
		t.Fatalf("after the hold was cleared: %d calls, hold %+v, asked %d, legs %d", fw.callCount(), w3.Held(), w3.Asked(), len(r.payer.Info().Legs))
	}
	// The hold stays cleared, and the budget is spent: a later restart
	// without the flag asks for nothing.
	w4 := restart("")
	if fw.callCount() != 2 || w4.Held() != nil || w4.Asked() != 2*testNeed {
		t.Fatalf("a restart after that: %d calls, hold %+v, asked %d", fw.callCount(), w4.Held(), w4.Asked())
	}
}
