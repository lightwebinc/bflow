package station

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/settle"
)

// openNext has the payer open its next leg now. The payee counter-signs it;
// with mined false the funding waits in the mempool.
func (r *rig) openNext(mined bool) {
	r.t.Helper()
	p := r.payer
	p.mu.Lock()
	was := p.cfg.Policy.MineOnBroadcast
	p.cfg.Policy.MineOnBroadcast = mined && was
	p.openLegLocked(r.ctx, "test")
	p.mu.Unlock()
	r.quiesce()
	p.mu.Lock()
	p.cfg.Policy.MineOnBroadcast = was
	p.mu.Unlock()
}

// leg3Agreed rolls to leg 2, which carries credit, has leg 3 counter-signed
// and never tells the payee that it is funded; the payer's refund takes leg
// 2. settle runs in between, on the payee.
func (r *rig) leg3Agreed(settle func(q *Station)) {
	r.t.Helper()
	r.pcfg.Policy.RefundBlocks = 14
	r.payeeWallet()
	r.start()
	r.rolled(false)
	r.payer.mu.Lock()
	r.payer.cfg.Policy.RefundBlocks = 90
	r.payer.mu.Unlock()
	r.openNext(false)
	if r.payee().snap.Legs[3] == nil {
		r.t.Fatalf("leg 3 not agreed: %+v; %v", r.payer.Info().Legs, r.payee().Events())
	}
	if settle != nil {
		settle(r.payee())
		r.quiesce()
	}
	r.payerAlone(2)
	if st := r.payer.snap.Legs[3].State; st != "funded" {
		r.t.Fatalf("leg 3 is %s", st)
	}
}

// told hands the payer a LEG_SETTLED as if its payee had sent it.
func (r *rig) told(m *channel.LegSettled) {
	r.t.Helper()
	b, err := m.Encode()
	if err != nil {
		r.t.Fatal(err)
	}
	r.payer.mu.Lock()
	r.payer.onLegSettledLocked(r.ctx, b)
	r.payer.mu.Unlock()
}

// lastOn is the last seq the payer signed on leg and its cumulative.
func lastOn(p *Station, leg uint32) (seq uint32, cum uint64) {
	for k, c := range p.snap.Signed {
		if k >= seq && k != settle.SeqClose && p.payer.ActiveLeg() == leg {
			seq, cum = k, c
		}
	}
	return seq, cum
}

// A payee that names a credit refund the chain does not have, with a
// settlement the payer's refund beat, lowers nothing of what the payer
// counts as paid.
func TestToldRefundNeedsProof(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.leg3Agreed(nil)
	p := r.payer
	base := p.snap.Legs[2].Base
	seq, cum := lastOn(p, 2)
	fund, err := chainhash.NewHashFromHex(p.snap.Legs[2].FundingTxid)
	if err != nil {
		t.Fatal(err)
	}
	if base == 0 || cum <= base {
		t.Fatalf("leg 2 rests on %d, signed to %d", base, cum)
	}
	for _, id := range []chainhash.Hash{{1, 2, 3}, *fund} { // not on chain, and on chain but no refund
		for _, sat := range []uint64{cum, cum - base + 1, cum - base, 1} {
			r.told(&channel.LegSettled{Leg: 2, Seq: seq, Txid: chainhash.Hash{9}, RefundTxid: id, RefundSat: sat})
			for i := 0; i < 3; i++ {
				p.Step(r.ctx)
				r.mine()
			}
			if p.snap.Legs[2].State == "settled" || p.snap.Legs[3].Base != 0 && p.snap.Legs[3].Base < base || p.payer.SignedOn(3) || p.snap.TakenSat != 0 {
				t.Fatalf("a refund of %d sat (%s) was counted on the payee's word: legs %+v, taken %d", sat, id, p.Info().Legs, p.snap.TakenSat)
			}
		}
	}
	// The truth, told later, replaces it: nothing was settled.
	r.told(&channel.LegSettled{Leg: 2})
	if l := p.snap.Legs[2]; l.State != "settled" || l.BaseAfter != base || p.snap.Legs[3].Base != base || p.Info().ActiveLeg != 3 {
		t.Fatalf("legs %+v, active %d; events %v", p.Info().Legs, p.Info().ActiveLeg, p.Events())
	}
}

// Both sides honest: the payee settles leg 2 and returns its credit, and the
// network drops both. Leg 3 is agreed already. However often they
// reconnect, both sides end at the same base, the channel goes on and
// closes, and each coin is paid once.
func TestSettlementAndRefundLost(t *testing.T) {
	t.Parallel()
	for _, again := range []int{0, 1, 4} {
		t.Run(fmt.Sprint(again), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 14
			w := r.watch()
			var c *dropChain
			r.leg3Agreed(func(q *Station) {
				q.mu.Lock()
				c = &dropChain{Chain: q.cfg.Chain, say: true, lost: map[string]bool{}, fund: map[string]bool{q.snap.Legs[2].FundingTxid: true}}
				q.cfg.Chain = c
				q.mu.Unlock()
				if _, err := q.Claim(r.ctx); err != nil {
					t.Fatal(err)
				}
				if n := len(q.snap.Credits); n == 0 || !q.snap.Credits[n-1].Sent || len(c.lost) < 2 {
					t.Fatalf("no refund sent and lost with the settlement: %+v, lost %v", q.snap.Credits, c.lost)
				}
			})
			r.qcfg.Chain = c
			base := r.payer.snap.Legs[2].Base
			for i := 0; i <= again; i++ {
				r.reconnect(w)
				r.idle(3)
			}
			p, q := r.payer, r.payee()
			if p.snap.Legs[3].Base != q.snap.Legs[3].Base || p.snap.Legs[3].Base >= base || p.Info().ActiveLeg != 3 {
				t.Fatalf("leg 3 rests on %d and %d, leg 2 on %d; payer events %v\npayee events %v", p.snap.Legs[3].Base, q.snap.Legs[3].Base, base, p.Events(), q.Events())
			}
			r.goesOn(p.Info().Reconciled+1, 5)
			r.closesAtTheFloor()
			if len(p.snap.PendingSettled) > 0 && string(p.snap.PendingSettled) != "null" {
				t.Fatalf("the payer still waits for %s", p.snap.PendingSettled)
			}
			w.check("")
			w.paidForUse()
			r.replayAgree()
			for _, path := range []string{r.payeeState(), r.pcfg.StatePath} {
				if rep := r.audit(path); len(rep.Findings) != 0 {
					t.Fatalf("%s: %v", path, rep.Findings)
				}
			}
		})
	}
}

// A LEG_SETTLED that names a refund nobody will ever mine, on a leg settled
// already, holds no later leg back.
func TestDeadRefundHoldsNothing(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.payeeWallet()
	r.start()
	n := r.rolled(false)
	l := r.payer.snap.Legs[1]
	id, err := chainhash.NewHashFromHex(l.SettleTxid)
	if err != nil {
		t.Fatal(err)
	}
	r.told(&channel.LegSettled{Leg: 1, Seq: l.SettledSeq, Txid: *id, RefundTxid: chainhash.Hash{7}, RefundSat: 1000})
	for i := 0; i < 16 && r.payer.Info().ActiveLeg != 3; i++ {
		r.period(n, 2_000_000, 10_000)
		n++
	}
	if r.payer.Info().ActiveLeg != 3 {
		t.Fatalf("leg 2 is not settled behind it: %+v; events %v", r.payer.Info().Legs, r.payer.Events())
	}
	r.closesAtTheFloor()
}

// The payee says it settled nothing on leg 1 and mines a commitment of it
// after all: the payer finds it, and leg 2 does not pay it again.
func TestSettledAfterNothing(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.payer.mu.Lock()
	r.payer.cfg.Policy.RefundBlocks = 90
	r.payer.mu.Unlock()
	r.openNext(false)
	r.link.Close()
	p := r.payer
	r.mine()
	p.Step(r.ctx)
	r.told(&channel.LegSettled{Leg: 1})
	if p.Info().ActiveLeg != 2 || p.snap.Legs[2].Base != 0 {
		t.Fatalf("legs %+v", p.Info().Legs)
	}
	if _, err := r.payee().Claim(r.ctx); err != nil {
		t.Fatal(err)
	}
	out0 := r.payee().snap.Settlements[0].Out0Sat
	for i := 0; i < 25; i++ {
		r.mine()
		p.Step(r.ctx)
	}
	check := func(p *Station) {
		t.Helper()
		if p.snap.Legs[2].Base != out0 || p.snap.Legs[1].BaseAfter != out0 {
			t.Fatalf("the payee mined %d of leg 1; leg 2 rests on %d: %+v; events %v", out0, p.snap.Legs[2].Base, p.Info().Legs, p.Events())
		}
		if _, open := p.payer.Provisional(1); open {
			t.Fatal("still open what spent leg 1")
		}
	}
	check(p)
	p2, err := Restore(r.ctx, r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	check(p2)
}

// A refund the broadcaster took, and the network dropped for a settlement
// that is mined, is not sent for ever, and the leg is not shown as refunded.
func TestRefundBeatenAfterAll(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.start()
	r.period(1, 2_000_000, 10_000)
	p := r.payer
	c := &dropChain{Chain: p.cfg.Chain, say: true, lost: map[string]bool{}, fund: map[string]bool{p.snap.Legs[1].FundingTxid: true}}
	p.mu.Lock()
	p.cfg.Chain = c
	p.mu.Unlock()
	r.link.Close()
	for i := 0; i < 40 && p.snap.Legs[1].State != "refunded"; i++ {
		r.mine()
		p.Step(r.ctx)
	}
	if l := p.snap.Legs[1]; l.State != "refunded" || l.RefundDeep {
		t.Fatalf("%+v", l)
	}
	if _, err := r.payee().Claim(r.ctx); err != nil {
		t.Fatal(err)
	}
	clear(c.fund) // the network answers truthfully again
	for i := 0; i < 4; i++ {
		r.mine()
		p.Step(r.ctx)
	}
	if l := p.snap.Legs[1]; l.State != "refund_failed" || l.RefundTxid != "" || l.RefundLost != r.payee().snap.Settlements[0].Txid {
		t.Fatalf("%+v; events %v", l, p.Events())
	}
}

// The settlement of leg 1 is lost after leg 2 ended empty behind it: both
// legs end at leg 1's base, and what was metered is paid on leg 3. The
// settlement was never sent, or it was announced with a credit refund.
func TestLostBehindEmptyLeg(t *testing.T) {
	t.Parallel()
	for _, say := range []bool{false, true} {
		t.Run(fmt.Sprint(say), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 14
			w := r.watch()
			r.payeeWallet()
			r.start()
			r.period(1, 2_000_000, 10_000)
			r.loses(1, say)
			r.pcfg.Policy.RefundBlocks = 90
			r.reconnect(w)
			if say {
				if _, err := r.payee().Claim(r.ctx); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < 2; i++ {
				r.openNext(true)
				r.idle(1)
			}
			if l := r.payee().snap.Legs[2]; l == nil || l.State != "settled" || l.SettledSeq != 0 || r.payee().snap.Legs[3] == nil {
				t.Fatalf("leg 2 not ended empty: %+v; %v", r.payee().Info().Legs, r.payee().Events())
			}
			r.idle(20)
			p, q := r.payer.snap.Legs, r.payee().snap.Legs
			if p[3].Base != 0 || q[3].Base != 0 || r.payer.Info().ActiveLeg != 3 || q[2].BaseAfter != 0 {
				t.Fatalf("leg 3 rests on %d and %d; payer events %v\npayee events %v", p[3].Base, q[3].Base, r.payer.Events(), r.payee().Events())
			}
			r.goesOn(2, 3)
			r.closesAtTheFloor()
			w.check("")
			w.paidForUse()
			r.replayAgree()
		})
	}
}

// The payee ends an empty leg while the settlement of the leg before it, a
// roll, has not reached the chain: the state file's base of the empty leg is
// behind the core's. That settlement is then taken and never mined, the
// payer's refund takes its leg, and the credit refund planned on the empty
// leg is built again. Both sides have one base for the leg after it.
func TestEmptyLegBehindUnannounced(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 14
	w := r.watch()
	r.payeeWallet()
	r.start()
	n := r.rolled(false)
	c := r.loses(2, false)
	r.pcfg.Policy.RefundBlocks = 90
	r.reconnect(w)
	r.openNext(true)
	r.idle(1)
	q := r.payee()
	if q.Info().ActiveLeg != 3 || len(q.snap.Unbroadcast) != 1 || q.payee.BestOnLeg(3) != nil {
		t.Fatalf("leg 2 not rolled, its settlement held: %+v; %v", q.Info().Legs, q.Events())
	}
	if _, err := q.Claim(r.ctx); err != nil {
		t.Fatal(err)
	}
	held := q.snap.Unbroadcast
	if len(held) != 2 || held[1].Leg != 3 || held[1].Seq != 0 || held[1].Refund == nil {
		t.Fatalf("no credit refund planned on leg 3: %+v; %v", held, q.Events())
	}
	if base, _ := q.payee.Base(3); base <= q.snap.Legs[3].Base {
		t.Fatalf("the file's base %d is not behind the core's %d", q.snap.Legs[3].Base, base)
	}
	c.say = true // taken from here on, and never mined
	r.idle(40)
	q = r.payee()
	if q.snap.LostSat == 0 || len(q.snap.Unbroadcast) != 0 {
		t.Fatalf("leg 2's settlement not lost: %+v; %v", q.Info().Legs, q.Events())
	}
	r.goesOn(n, 3)
	leg := r.payer.Info().ActiveLeg
	core, _ := q.payee.Base(leg)
	if p, f := r.payer.snap.Legs[leg].Base, q.snap.Legs[leg].Base; p != core || f != core {
		t.Fatalf("leg %d rests on %d for the payer, %d for the payee, %d on its file", leg, p, core, f)
	}
	if bad := q.Info().Results["bad_signature"]; bad != 0 {
		t.Fatalf("%d commitments refused", bad)
	}
	for i := 0; i < 60 && (!r.payer.Info().Closed || !q.Info().Closed); i++ {
		_ = r.payer.Close(r.ctx, "test")
		r.idle(1)
	}
	if pi := r.payer.Info(); !pi.Closed || !q.Info().Closed || pi.Results["credit_short"] != 0 || q.snap.LostSat != r.payer.snap.TakenSat {
		t.Fatalf("payer %+v; events %v\npayee events %v", pi, r.payer.Events(), q.Events())
	}
	w.check("")
	r.replayAgree()
}

// A leg the payee counter-signed, never heard was funded, and the payer's
// refund has taken since holds the channel up no longer: the payer tells it
// again once it opens the next leg.
func TestRefundedLegNeverHeard(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 14
	r.payeeWallet()
	r.start()
	n := r.rolled(false)
	r.openNext(false)
	r.payerAlone(3)
	r.pcfg.Policy.RefundBlocks = 90
	r.restart()
	r.idle(1)
	for i := 0; i < 3; i++ {
		r.wait(FundedResend)
		r.idle(3)
	}
	r.goesOn(n, 3)
	r.closesAtTheFloor()
}

// A closed payer waits for the deposit of a leg until the chain proves that
// another transaction took it: that refund can never be mined. Settled with
// nothing or still funded, and also when the broadcaster gives no answer.
func TestClosedPayerLostRefund(t *testing.T) {
	t.Parallel()
	for _, v := range []struct{ nothing, silent bool }{{false, false}, {true, false}, {false, true}} {
		t.Run(fmt.Sprintf("%+v", v), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			r.start()
			r.period(1, 2_000_000, 10_000)
			r.link.Close()
			p := r.payer
			if v.nothing {
				r.told(&channel.LegSettled{Leg: 1})
			}
			p.mu.Lock()
			p.snap.Closed, p.snap.Status = true, StatusClosed
			if v.silent {
				p.cfg.Chain = silentChain{p.cfg.Chain}
			}
			p.mu.Unlock()
			if _, err := r.payee().Claim(r.ctx); err != nil {
				t.Fatal(err)
			}
			p.Step(r.ctx)
			if out := p.DepositsOut(); len(out) != 1 {
				t.Fatalf("before the lock time: %+v", out)
			}
			for i := 0; i < 30; i++ {
				r.mine()
				p.Step(r.ctx)
			}
			if l := p.snap.Legs[1]; l.RefundLost != r.payee().snap.Settlements[0].Txid || l.State == "funded" || l.RefundTxid != "" {
				t.Fatalf("%+v; events %v", l, p.Events())
			}
			if out := p.DepositsOut(); len(out) != 0 {
				t.Fatalf("still waits for a deposit the payee has: %+v", out)
			}
			if err := RefuseClosedState(r.pcfg.StatePath); !errors.Is(err, ErrChannelClosed) {
				t.Fatalf("the file is not done: %v", err)
			}
		})
	}
}

// silentChain answers no broadcast.
type silentChain struct{ Chain }

func (silentChain) Submit(context.Context, []byte) (chainhash.Hash, error) {
	return chainhash.Hash{}, ErrNotAnswered
}

func (c silentChain) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	return c.Chain.(SpendView).SpentBy(ctx, op)
}

// A LEG_SETTLED by the close, of a payer that signed none, closes nothing.
func TestUnsignedCloseNotTaken(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.leg3Agreed(nil)
	p := r.payer
	r.told(&channel.LegSettled{Leg: 2, Seq: settle.SeqClose, Txid: chainhash.Hash{9}})
	p.Step(r.ctx)
	if p.Info().Closed || p.snap.Legs[2].State == "settled" {
		t.Fatalf("closed on a close never signed: %+v; events %v", p.Info(), p.Events())
	}
}

// A LEG_SETTLED held back because the state could not be saved goes out with
// the first step that saves it, on the same connection.
func TestSettledSentOnceSaved(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	q := r.payee()
	said := 0
	q.mu.Lock()
	q.sendTap = func(typ string, _ []byte) bool {
		if typ == channel.TypeLegSettled {
			said++
		}
		return false
	}
	q.mu.Unlock()
	dir := filepath.Join(r.dir, "payee")
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	q.mu.Lock()
	q.announceSettledLocked(&channel.LegSettled{Leg: 1, Seq: 2, Txid: chainhash.Hash{9}})
	q.mu.Unlock()
	q.Step(r.ctx)
	if said != 0 {
		t.Fatal("said before it was on file")
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	q.Step(r.ctx)
	q.Step(r.ctx)
	if said != 1 {
		t.Fatalf("said %d times once saved; events %v", said, q.Events())
	}
}

// editPayer changes the payer's state file and has the payer read it again.
func (r *rig) editPayer(edit func(sn map[string]any)) {
	r.t.Helper()
	r.link.Close()
	b, err := os.ReadFile(r.pcfg.StatePath)
	if err != nil {
		r.t.Fatal(err)
	}
	var f map[string]any
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.UseNumber()
	if err := d.Decode(&f); err != nil {
		r.t.Fatal(err)
	}
	for _, v := range f {
		if sn, ok := v.(map[string]any); ok && sn["legs"] != nil {
			edit(sn)
		}
	}
	if b, err = json.Marshal(f); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(r.pcfg.StatePath, b, 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// The payee took the close, the payer's file is of a version that did not
// write that down, and the close is then lost: the payer closes all the
// same, or, when the file does not say what the payee answered, tells its
// operator what to do.
func TestCloseTakenByEarlierVersion(t *testing.T) {
	t.Parallel()
	for _, known := range []bool{true, false} {
		t.Run(fmt.Sprint(known), func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.pcfg.Policy.RefundBlocks = 12
			r.payeeWallet()
			r.start()
			r.rolled(false)
			r.loses(2, false)
			r.restart()
			if err := r.payer.Close(r.ctx, "test"); err != nil {
				t.Fatal(err)
			}
			r.step()
			r.editPayer(func(sn map[string]any) {
				if sn["close_accepted"] != true {
					t.Fatalf("the close is not taken: %v", sn["close_accepted"])
				}
				delete(sn, "close_accepted")
				if !known {
					sn["events"] = []any{}
				}
			})
			r.restart()
			r.idle(40)
			if pi, qi := r.payer.Info(), r.payee().Info(); !qi.Closed || pi.Closed != known {
				t.Fatalf("closed %v %v; legs %+v; events %v", pi.Closed, qi.Closed, pi.Legs, r.payer.Events())
			}
			if !known && !hasEvent(r.payer.Events(), "close", "open a new channel") {
				t.Fatalf("no way out given: %v", r.payer.Events())
			}
		})
	}
}

// With no new use the payer signs its earlier best again on each next leg,
// where that is above the leg's base, and nothing where it is not.
func TestQuietLegSigned(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.payeeWallet()
	r.start()
	r.rolled(false)
	best := r.payer.Info().BestCum
	r.idle(40)
	legs := r.payer.Info().Legs
	if len(legs) < 4 || r.payer.Info().BestCum != best {
		t.Fatalf("legs %+v, best %d, was %d", legs, r.payer.Info().BestCum, best)
	}
	for _, l := range legs[2 : len(legs)-1] {
		if l.Base >= best || !r.payer.payer.SignedOn(l.Index) {
			t.Fatalf("leg %d rests on %d, best %d, signed %v", l.Index, l.Base, best, r.payer.payer.SignedOn(l.Index))
		}
	}

	r = newRig(t, nil)
	r.payeeWallet()
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.openNext(true)
	r.idle(6)
	if pi := r.payer.Info(); pi.ActiveLeg != 2 || pi.Legs[1].Base != pi.BestCum || r.payer.payer.SignedOn(2) {
		t.Fatalf("leg 2 with nothing above its base: %+v, best %d, signed %v", pi.Legs, pi.BestCum, r.payer.payer.SignedOn(2))
	}
}

// coinWatch follows the coin, not what either side says of it: every output
// the payer's signatures put at stake, against what it signed for and what
// was metered.
type coinWatch struct {
	r    *rig
	out0 map[uint32]map[uint32]uint64 // by leg and seq: what the commitment pays
	most uint64                       // the largest cumulative signed
	risk map[uint32]uint64            // by leg: what channel.Payer.Provisional said of it
}

// watch makes the rig's payer and records all that it signs. The payer of a
// later connection is recorded through reconnect.
func (r *rig) watch() *coinWatch {
	r.t.Helper()
	w := &coinWatch{r: r, out0: map[uint32]map[uint32]uint64{}, risk: map[uint32]uint64{}}
	r.payer = nil
	var err error
	if r.payer, err = NewPayer(r.pcfg); err != nil {
		r.t.Fatal(err)
	}
	w.tap()
	return w
}

func (w *coinWatch) tap() {
	p := w.r.payer
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sendTap = func(typ string, body []byte) bool {
		m, err := channel.DecodeCommitment(body)
		if typ != channel.TypeCommitment || err != nil {
			return false
		}
		if w.out0[m.Leg] == nil {
			w.out0[m.Leg] = map[uint32]uint64{}
		}
		if _, sent := w.out0[m.Leg][m.Seq]; !sent { // the base it was signed on
			w.out0[m.Leg][m.Seq] = m.CumulativeSat - min(p.snap.Legs[m.Leg].Base, m.CumulativeSat)
			w.most = max(w.most, m.CumulativeSat)
		}
		return false
	}
}

// reconnect restarts both sides, the payer watched from its first message.
func (r *rig) reconnect(w *coinWatch) {
	r.t.Helper()
	r.link.Close()
	r.sv.Close()
	var err error
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		r.t.Fatal(err)
	}
	w.tap()
	r.start()
}

// coins is what the chain shows the payee was paid on the payer's legs, what
// it can still take with the commitments it holds, and the credit that came
// back.
func (w *coinWatch) coins() (paid, open, back uint64) {
	w.r.t.Helper()
	p := w.r.payer
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, l := range p.snap.Legs {
		id, err := chainhash.NewHashFromHex(l.FundingTxid)
		if err != nil || l.FundingTxid == "" {
			continue
		}
		by, err := w.r.client.SpentBy(w.r.ctx, transaction.Outpoint{Txid: *id, Index: l.FundingVout})
		if err != nil {
			w.r.t.Fatal(err)
		}
		switch {
		case by == nil:
			var top uint64
			for _, sat := range w.out0[i] {
				top = max(top, sat)
			}
			open += top
		case !isRefundOf(l, by):
			paid += by.Outputs[0].Satoshis
		}
	}
	for _, c := range p.snap.Credits {
		if id, err := chainhash.NewHashFromHex(c.Txid); err == nil && c.Sent && c.Txid != "" {
			if _, err := w.r.client.AtomicBEEF(w.r.ctx, *id); err != nil {
				w.r.t.Fatalf("the payer counts credit %s that is not on chain: %+v", c.Txid, c)
			}
			back += c.RefundSat
		}
	}
	return paid, open, back
}

// check fails when the payee has been paid, or can take, more than the
// largest cumulative the payer signed. A leg the payee ended with nothing
// (seq 0) though commitments were signed on it is at the payer's risk
// (channel.Payer.Provisional): what it signs on the next leg before the chain
// shows a commitment of that one rests on the lower base.
func (w *coinWatch) check(did string) {
	w.r.t.Helper()
	paid, open, back := w.coins()
	risk := uint64(0)
	for i := range w.r.payer.snap.Legs {
		sat, _ := w.r.payer.payer.Provisional(i)
		w.risk[i] = max(w.risk[i], sat)
		risk += w.risk[i]
	}
	if paid+open > w.most+back+risk {
		w.r.t.Fatalf("paid %d, %d more can be taken, %d came back: above the %d signed (at risk %d); %s\nlegs %+v\nevents %v", paid, open, back, w.most, risk, did, w.r.payer.Info().Legs, w.r.payer.Events())
	}
}

// paidForUse fails when a closed channel was paid another sum than was
// metered, by the coin.
func (w *coinWatch) paidForUse() {
	w.r.t.Helper()
	paid, _, back := w.coins()
	qi := w.r.payee().Info()
	most := qi.Floor + channel.CloseTokenSat
	for _, cr := range qi.Credits {
		most += cr.DustSat + cr.UnreturnedSat
	}
	if got := paid - back; got < qi.Floor || got > most {
		w.r.t.Fatalf("paid %d, back %d: %d for %d metered (at most %d)", paid, back, paid-back, qi.Floor, most)
	}
}

// blindChain is a chain view whose spend index does not answer, or says
// that nothing spent the output.
type blindChain struct {
	Chain
	err error
}

func (c blindChain) SpentBy(context.Context, transaction.Outpoint) (*transaction.Transaction, error) {
	return nil, c.err
}

// notMinedChain answers for a transaction in the mempool as a real chain
// view does.
type notMinedChain struct{ Chain }

func (c notMinedChain) AtomicBEEF(ctx context.Context, id chainhash.Hash) ([]byte, error) {
	b, err := c.Chain.AtomicBEEF(ctx, id)
	if err != nil {
		return nil, err
	}
	if tx, err := transaction.NewTransactionFromBEEF(b); err == nil && tx.MerklePath == nil {
		return nil, fmt.Errorf("not mined yet: %w", ErrNotMined)
	}
	return b, nil
}
