package station

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Owed credit returned later: announced only once mined to
// depth, the net moved then; repeat returns, each to its own key; any
// inputs, a wallet funding what the tokens do not; a refused or evicted
// return; credit reckoned by a later leg that used it.

// owedWallet counts the payee wallet's coins; short, when set, funds the
// next one with only that much.
type owedWallet struct {
	w     Wallet
	n     atomic.Int32
	short atomic.Uint64
}

func (c *owedWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	c.n.Add(1)
	if s := c.short.Swap(0); s != 0 {
		sats = s
	}
	return c.w.Inputs(ctx, sats)
}

// stockWallet hands over a coin minted earlier, once, then asks w: a coin
// the payer's lab wallet mints mines a block, which would mine whatever
// waits for the chain at that moment.
type stockWallet struct {
	w      Wallet
	mu     sync.Mutex
	ins    []settle.WalletInput
	change *script.Script
}

func (s *stockWallet) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ins != nil {
		ins, ch := s.ins, s.change
		s.ins = nil
		return ins, ch, nil
	}
	return s.w.Inputs(ctx, sats)
}

// stockPayer mints the payer's next leg coin now and has its wallet hand it
// over when asked.
func (r *rig) stockPayer() {
	r.t.Helper()
	ins, ch, err := r.pcfg.Wallet.Inputs(r.ctx, r.pcfg.Policy.LegNeedSat())
	if err != nil {
		r.t.Fatal(err)
	}
	r.pcfg.Wallet = &stockWallet{w: r.pcfg.Wallet, ins: ins, change: ch}
}

// payeeWallet gives the payee a lab wallet (the faucet), counted.
func (r *rig) payeeWallet() *owedWallet {
	r.t.Helper()
	w := &owedWallet{w: &LabWallet{D: r.qcfg.Deriver, F: r.pcfg.Wallet.(*LabWallet).F}}
	r.qcfg.Wallet = w
	return w
}

// returnScripts is the scripts of the payer's credit-owed keys of leg (the
// first 16 returns) and, with refund, its credit refund key.
func (r *rig) returnScripts(leg uint32, refund bool) [][]byte {
	r.t.Helper()
	q := r.payee()
	payer := keys.LabKey("payer").PubKey()
	var out [][]byte
	if refund {
		lk, err := keys.PayeeLegKeys(r.qcfg.Deriver, payer, q.ch, leg)
		if err != nil {
			r.t.Fatal(err)
		}
		s, _ := settle.P2PKH(lk.PayerCredit)
		out = append(out, *s)
	}
	for n := uint32(1); n <= 16; n++ {
		k, err := keys.PayerOwedKeyByPayee(r.qcfg.Deriver, payer, q.ch, leg, n)
		if err != nil {
			r.t.Fatal(err)
		}
		s, _ := settle.P2PKH(k)
		out = append(out, *s)
	}
	return out
}

// refuseFirst is a Chain that refuses for good (a policy refusal) the first
// left transactions paying one of its scripts (left < 0: every one).
type refuseFirst struct {
	Chain
	scripts [][]byte
	left    atomic.Int32
}

func (c *refuseFirst) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if tx, err := transaction.NewTransactionFromBytes(raw); err == nil {
		for _, o := range tx.Outputs {
			for _, s := range c.scripts {
				if o.LockingScript != nil && string(*o.LockingScript) == string(s) && c.left.Load() != 0 {
					c.left.Add(-1)
					return chainhash.Hash{}, errRefusedTest
				}
			}
		}
	}
	return c.Chain.Submit(ctx, raw)
}

func (c *refuseFirst) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

var errRefusedTest = refusedErr("the network refused the transaction (test policy)")

type refusedErr string

func (e refusedErr) Error() string { return string(e) }

// owedLater sets a payer gone after a roll whose token cannot be read at
// the last block: the refund-safety settlement returns what its own token
// holds and leg 2's credit carried by the roll is owed. It returns the
// period reached, the leg's net and what is owed.
func (r *rig) owedLater(fl *flakyBEEF) (n, net, owed uint64) {
	r.t.Helper()
	n = r.rolled(false)
	roll := r.payee().Info().Settlements[0]
	fl.txid.Store(roll.Txid)
	fl.on.Store(true)
	r.link.Close() // the payer is gone
	r.mineUntil(2)
	q := r.payee()
	q.Step(r.ctx)
	qi := q.Info()
	if len(qi.Settlements) != 2 || len(qi.Credits) != 1 || qi.Credits[0].OwedSat == 0 || len(qi.OwedReturns) != 0 {
		r.t.Fatalf("settlements %+v, credits %+v, owed %+v, events %v", qi.Settlements, qi.Credits, qi.OwedReturns, q.Events())
	}
	st, cr := qi.Settlements[1], qi.Credits[0]
	return n, st.Cumulative - cr.RefundSat, cr.OwedSat
}

// coreNet is the payee core's and state file's end of leg 2.
func (r *rig) coreNet() (uint64, uint64) {
	q := r.payee()
	core, _ := q.payee.Net(2)
	return core, q.Info().Legs[1].BaseAfter
}

// mine mines a block.
func (r *rig) mine() {
	r.t.Helper()
	if _, err := r.client.Mine(r.ctx, 1); err != nil {
		r.t.Fatal(err)
	}
}

// An owed return is announced, and the leg's net moved, only once it is
// mined to depth. Sent and not mined, the net stays; evicted, it is sent
// again. The payer comes back meanwhile: its CHANNEL_OPEN of leg 3 waits.
// The payer is then gone again when the return is mined (the
// CREDIT_RETURNED goes nowhere); back once more, it is told on connecting,
// verifies the return, and leg 3 opens on the lower base: no commitment is
// refused, the nets agree, both journals replay, and a verify-only agent
// following the payee's tee mirrors the move once.
func TestOwedReturnAnnouncedAtDepth(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	n, before, owed := r.owedLater(fl)
	// From here no broadcast is mined on its own, and the payer's next leg
	// coin is minted already.
	r.stockPayer()
	r.qcfg.Policy.MineOnBroadcast, r.pcfg.Policy.MineOnBroadcast = false, false
	q := r.payee()
	q.mu.Lock()
	q.cfg.Policy.MineOnBroadcast = false
	q.mu.Unlock()
	fl.on.Store(false)
	q.Step(r.ctx)
	o := q.Info().OwedReturns
	if len(o) != 1 || !o[0].Sent || o[0].Announced || o[0].RefundSat != owed || o[0].N != 1 {
		t.Fatalf("owed %+v, events %v", o, q.Events())
	}
	if core, state := r.coreNet(); core != before || state != before {
		t.Fatalf("the net moved to %d (state %d) before the return is mined; want %d", core, state, before)
	}
	id, _ := chainhash.NewHashFromHex(o[0].Txid)
	if err := r.chain.Evict(*id); err != nil {
		t.Fatal(err)
	}
	q.Step(r.ctx)
	if st := r.chain.TxStatus(*id); !st.Known || q.Info().OwedReturns[0].Announced {
		t.Fatalf("evicted return: chain %+v, owed %+v", st, q.Info().OwedReturns)
	}

	// The payer comes back while the return is not mined.
	r.restart()
	for i := 0; i < 3; i++ {
		r.step()
	}
	q = r.payee()
	if qi := q.Info(); len(qi.Legs) != 2 || qi.OwedReturns[0].Announced || !hasEvent(q.Events(), "open_deferred", "a return of credit of leg 2") {
		t.Fatalf("legs %+v, owed %+v, events %v", qi.Legs, qi.OwedReturns, q.Events())
	}
	if pi := r.payer.Info(); len(pi.Legs) > 2 && pi.Legs[2].State != "opening" && pi.Legs[2].State != "" {
		t.Logf("payer leg 3 %+v", pi.Legs[2])
	}

	// Gone again when it is mined: CREDIT_RETURNED goes nowhere.
	r.link.Close()
	r.mine()
	q.Step(r.ctx)
	if o = q.Info().OwedReturns; !o[0].Announced || q.Info().Credits[0].OwedSat != 0 {
		t.Fatalf("not announced at depth: %+v", o)
	}
	net := before - owed
	if core, state := r.coreNet(); core != net || state != net {
		t.Fatalf("net %d (state %d), want %d", core, state, net)
	}

	// Back: told on connecting, and leg 3 opens on the lower base.
	r.qcfg.Policy.MineOnBroadcast, r.pcfg.Policy.MineOnBroadcast = true, true
	r.restart()
	for i := 0; i < 6; i++ {
		r.step()
		r.mine()
	}
	pi := r.payer.Info()
	got := false
	for _, c := range pi.Credits {
		got = got || (c.Txid == o[0].Txid && c.RefundSat == owed)
	}
	if !got || pi.Legs[1].BaseAfter != net || pi.Results["credit_return_refused"] != 0 {
		t.Fatalf("payer credits %+v, legs %+v, results %v; events %v", pi.Credits, pi.Legs, pi.Results, r.payer.Events())
	}
	r.netsAgree(net)
	for k := n + 1; k < n+6; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	pi, qi := r.payer.Info(), r.payee().Info()
	if len(pi.Legs) < 3 || pi.Legs[2].Base != net || len(qi.Legs) < 3 || qi.Legs[2].Base != net {
		t.Fatalf("leg 3 not opened on the lower base %d: payer %+v, payee %+v", net, pi.Legs, qi.Legs)
	}
	bad := channel.Reason(channel.ErrSignature)
	if qi.Results[bad] != 0 || pi.Results[bad] != 0 {
		t.Fatalf("commitments refused after the owed return: payee %v, payer %v", qi.Results, pi.Results)
	}
	r.replayAgree()

	// The verify-only agent: the return is on the tee twice (announced,
	// sent again on connecting); the agent moves the leg once.
	q = r.payee()
	recs := q.Tee(0, 0).Records
	crs := 0
	for _, rec := range recs {
		if strings.Contains(string(rec.Data), "CREDIT_RETURNED") || strings.Contains(string(rec.Data), "credit_returned") {
			crs++
		}
	}
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &fakeTee{recs: recs}, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	if got, ok := ag.payee.Net(2); !ok || got != net || ag.Info().Refused["credit_returned"] != 0 {
		t.Fatalf("agent leg 2 ends at %d (%v), want %d; refused %v; %d tee records name the return", got, ok, net, ag.Info().Refused, crs)
	}
}

// The chain refuses the first owed return: it is kept. Once a token it spends
// is spent by another transaction, and that mined, it is dropped with the net
// unmoved and built again, numbered 2 (its own key), without that token, from the payee's credit change and its wallet; the payer,
// back, verifies return 2.
func TestOwedReturnRefusedIsBuiltAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	rf := &refuseFirst{Chain: fl}
	r.qcfg.Chain = rf
	r.payeeWallet()
	r.start()
	_, before, owed := r.owedLater(fl)
	rf.scripts = r.returnScripts(2, false)
	rf.left.Store(1)
	roll := r.payee().Info().Settlements[0].Txid
	fl.on.Store(false)
	q := r.payee()
	q.Step(r.ctx)
	if qi := q.Info(); len(qi.OwedReturns) != 1 || qi.OwedReturns[0].Sent || qi.Credits[0].OwedRebuilds != 0 {
		t.Fatalf("refused, and not kept: owed %+v, credits %+v", qi.OwedReturns, qi.Credits)
	}
	r.sweepRoll()
	q.mu.Lock()
	q.progressOwedLocked(r.ctx, 0, 1)
	q.mu.Unlock()
	qi := q.Info()
	if len(qi.OwedReturns) != 0 || qi.Credits[0].OwedRebuilds != 1 || qi.Credits[0].OwedSat != owed || !hasEvent(q.Events(), "credit", "is dead") {
		t.Fatalf("owed %+v, credits %+v, events %v", qi.OwedReturns, qi.Credits, q.Events())
	}
	if core, state := r.coreNet(); core != before || state != before {
		t.Fatalf("a refused return moved the net to %d (state %d); want %d", core, state, before)
	}
	q.Step(r.ctx)
	qi = q.Info()
	if len(qi.OwedReturns) != 1 || qi.OwedReturns[0].N != 2 || !qi.OwedReturns[0].Announced || qi.OwedReturns[0].RefundSat != owed || qi.Credits[0].OwedSat != 0 {
		t.Fatalf("owed %+v, credits %+v, events %v", qi.OwedReturns, qi.Credits, q.Events())
	}
	for _, in := range qi.OwedReturns[0].Inputs {
		if in == roll {
			t.Fatalf("return 2 spends the token return 1's refusal named: %+v", qi.OwedReturns[0])
		}
	}
	net := before - owed
	if core, state := r.coreNet(); core != net || state != net {
		t.Fatalf("net %d (state %d), want %d", core, state, net)
	}
	r.restart()
	for i := 0; i < 4; i++ {
		r.step()
		r.mine()
	}
	pi := r.payer.Info()
	got := false
	for _, c := range pi.Credits {
		got = got || c.Txid == qi.OwedReturns[0].Txid
	}
	if !got || pi.Results["credit_return_refused"] != 0 || pi.Results["credit_short"] != 0 {
		t.Fatalf("payer credits %+v, results %v", pi.Credits, pi.Results)
	}
	r.netsAgree(net)
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() {
		t.Fatalf("audit %+v", rep)
	}
	r.replayAgree()
}

// No token is left to return a leg's credit (its roll token swept by
// hand), and the payee's wallet funds the return: the first coin covers a
// part only, so the credit goes back in two returns, each to its own key,
// until nothing is owed. The payer verifies both; the tokens are released;
// the audit counts both returned.
func TestOwedReturnFundedByWalletInParts(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	w := r.payeeWallet()
	w.short.Store(1_500)
	r.start()
	r.rolled(true)
	base := r.payee().Info().Legs[1].Base
	r.sweepRoll()
	r.link.Close() // the payer is gone: no next leg carries the credit
	r.mineUntil(2)
	q := r.payee()
	for i := 0; i < 4; i++ {
		q.Step(r.ctx)
		r.mine()
	}
	qi := q.Info()
	owed := base - qi.Floor
	o := qi.OwedReturns
	if len(o) != 2 || o[0].N != 1 || o[1].N != 2 || !o[0].Announced || !o[1].Announced || o[0].RefundSat+o[1].RefundSat != owed ||
		len(o[0].Inputs)+len(o[1].Inputs) != 0 || len(o[0].Coins) == 0 || qi.Credits[0].OwedSat != 0 || w.n.Load() != 2 {
		t.Fatalf("owed %d: returns %+v, credits %+v, wallet %d, events %v", owed, o, qi.Credits, w.n.Load(), q.Events())
	}
	if o[0].RefundSat >= owed || owed-o[0].RefundSat < channel.DustSat {
		t.Fatalf("first return %d of %d", o[0].RefundSat, owed)
	}
	net := base - owed
	r.restart()
	for i := 0; i < 4; i++ {
		r.step()
		r.mine()
	}
	r.netsAgree(net)
	pi := r.payer.Info()
	seen := 0
	for _, c := range pi.Credits {
		if c.Txid == o[0].Txid || c.Txid == o[1].Txid {
			seen++
		}
	}
	if seen != 2 || pi.Results["credit_short"] != 0 || pi.Results["credit_return_refused"] != 0 {
		t.Fatalf("payer credits %+v, results %v", pi.Credits, pi.Results)
	}
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range refs {
		if ref.Held != "" {
			t.Fatalf("held with nothing owed: %+v", ref)
		}
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.ReturnedSat < owed {
		t.Fatalf("audit %+v, owed %d", rep, owed)
	}
	r.replayAgree()
}

// Credit owed on leg 2 that the payer's next leg carries as its base, then
// uses up (the floor passes it), is reckoned when the channel closes with
// nothing above the floor to return: nothing stays owed, no return is
// made, and the audit has no finding.
func TestOwedReckonedWhenLaterLegUsesIt(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	rf := &refuseFirst{Chain: fl}
	r.qcfg.Chain = rf
	r.start()
	n := r.rolled(false)
	roll := r.payee().Info().Settlements[0]
	fl.txid.Store(roll.Txid)
	fl.on.Store(true)
	rf.scripts = r.returnScripts(2, false) // no owed return of leg 2 goes through
	rf.left.Store(-1)
	r.mineUntil(2)
	r.step()
	q := r.payee()
	if cr := q.Info().Credits; len(cr) != 1 || cr[0].OwedSat == 0 {
		t.Fatalf("credits %+v", cr)
	}
	for i := 0; i < 24 && (r.payer.Info().ActiveLeg != 3 || r.payee().Info().Floor <= r.payee().Info().Legs[2].Base); i++ {
		n++
		r.period(n, 6_000_000, 10_000)
	}
	qi := r.payee().Info()
	if qi.ActiveLeg != 3 || qi.Floor <= qi.Legs[2].Base {
		t.Fatalf("leg 3 did not use the carried credit: payee %+v", qi)
	}
	// Used up, and not settled yet: nothing is owed back.
	if rep := r.audit(r.payeeState()); qi.Credits[0].OwedSat == 0 || !rep.OK() || !strings.Contains(strings.Join(rep.Notes, "; "), "used up by later service") {
		t.Fatalf("on file as owed %d, paid %d, floor %d, findings %q, notes %q", qi.Credits[0].OwedSat, rep.PaidSat, rep.FloorSat, rep.Findings, rep.Notes)
	}
	r.payerClean()
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6 && !r.payer.Info().Closed; i++ {
		r.step()
		r.mine()
	}
	q = r.payee()
	qi = q.Info()
	if !qi.Closed || qi.Credits[0].OwedSat != 0 || !strings.Contains(qi.Credits[0].Why, "reckoned with leg 3") || len(qi.OwedReturns) != 0 {
		t.Fatalf("closed %v, credits %+v, owed %+v, events %v", qi.Closed, qi.Credits, qi.OwedReturns, q.Events())
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() {
		t.Fatalf("audit %+v", rep)
	}
}
