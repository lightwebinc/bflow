package station

import (
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/channel"
)

// payerBlindToSettlements is a rig whose payer cannot get a proof of any
// settlement the payee made, as on a real chain until the next block: the
// payee's LEG_SETTLED arrives long before the payer can verify it.
func payerBlindToSettlements(t *testing.T, r *rig) *pickyChain {
	t.Helper()
	pc := &pickyChain{Chain: r.client}
	r.pcfg.Chain = pc
	r.start()
	q := r.payee()
	pc.set(func() {
		pc.hideIf = func(txid string) bool {
			for _, s := range q.Info().Settlements {
				if s.Txid == txid {
					return true
				}
			}
			return false
		}
	})
	return pc
}

// TestLegRollNoLapse: a paying sender keeps its prepaid credit across leg
// rolls while the payee's settlements are not yet mined. The payee settles
// leg k, and counts nothing more on it, as soon as leg k+1 is funded. The
// payer moves its commitments to leg k+1 on the payee's LEG_SETTLED, which
// names the last commitment signed on leg k, and does not wait for the
// block: no commitment is refused and the gate never leaves "funded". The
// settlements are verified when their proofs show, and only then are the
// legs settled on the payer's books.
func TestLegRollNoLapse(t *testing.T) {
	r := newRig(t, nil)
	pc := payerBlindToSettlements(t, r)
	q := r.payee()
	var n uint64
	for len(q.Info().Settlements) < 2 {
		if n++; n > 16 {
			t.Fatalf("no two rolls in %d periods: payee %+v", n, q.Info())
		}
		r.period(n, 2_000_000, 10_000)
		pi, qi := r.payer.Info(), q.Info()
		if qi.Gate == nil || qi.Gate.Action != "funded" {
			t.Fatalf("period %d: the gate is %+v (payer best %d on leg %d, payee best %d on leg %d): %v", n, qi.Gate, pi.BestCum, pi.ActiveLeg, qi.BestCum, qi.ActiveLeg, r.payer.Events())
		}
		if got := countEvents(r.payer, "commitment_refused", ""); got != 0 {
			t.Fatalf("period %d: %d commitments refused: %v", n, got, r.payer.Events())
		}
	}
	pi, qi := r.payer.Info(), q.Info()
	if pi.ActiveLeg != 3 || len(pi.Settlements) != 0 || countEvents(r.payer, "leg_roll", "commitments continue on leg") != 2 {
		t.Fatalf("payer %+v events %v", pi, r.payer.Events())
	}
	r.payer.mu.Lock()
	left1, left2, state1 := r.payer.snap.Legs[1].Left, r.payer.snap.Legs[2].Left, r.payer.snap.Legs[1].State
	base3 := r.payer.snap.Legs[3].Base
	r.payer.mu.Unlock()
	if !left1 || !left2 || state1 != "funded" || base3 != qi.Settlements[1].Cumulative {
		t.Fatalf("payer legs: left %v %v, leg 1 %q, leg 3 base %d, payee settled at %d", left1, left2, state1, base3, qi.Settlements[1].Cumulative)
	}
	// A restart replays the early moves.
	r.restart()
	q = r.payee()
	n++
	r.period(n, 2_000_000, 10_000)
	if pi, qi := r.payer.Info(), q.Info(); pi.ActiveLeg != 3 || pi.BestCum != qi.BestCum || qi.Gate.Action != "funded" {
		t.Fatalf("after the restart: payer %+v payee gate %+v", pi, qi.Gate)
	}
	// The proofs show: both settlements are verified, oldest first.
	pc = r.pcfg.Chain.(*pickyChain)
	pc.set(func() { pc.hideIf = nil })
	r.step()
	r.step()
	pi, qi = r.payer.Info(), q.Info()
	if len(pi.Settlements) != 2 || pi.Settlements[0].Txid != qi.Settlements[0].Txid || pi.Settlements[1].Txid != qi.Settlements[1].Txid || pi.Legs[0].State != "settled" || pi.Legs[1].State != "settled" || pi.Pending {
		t.Fatalf("after the proofs: payer %+v payee %+v", pi, qi)
	}
	r.payer.mu.Lock()
	left1, left2 = r.payer.snap.Legs[1].Left, r.payer.snap.Legs[2].Left
	r.payer.mu.Unlock()
	if left1 || left2 {
		t.Fatal("settled legs still marked as left")
	}
}

// resendSettled has the payee send its last LEG_SETTLED again.
func resendSettled(r *rig, q *Station) {
	r.t.Helper()
	q.mu.Lock()
	_ = q.sendLocked(channel.TypeLegSettled, q.snap.LastSettled)
	q.mu.Unlock()
	r.quiesce()
}

// TestLegRollHoldsCommitments: once its next leg is funded, the payer signs
// nothing more on the leg before it while it waits for the payee's
// LEG_SETTLED (Policy.RollHold): the payee is settling that leg, and a
// commitment signed on it now would be refused and would stand in the way
// of the move. When the word comes, the payer moves at once.
func TestLegRollHoldsCommitments(t *testing.T) {
	r := newRig(t, nil)
	r.pcfg.Policy.RollHold = time.Hour
	payerBlindToSettlements(t, r)
	q := r.payee()
	drop(q, channel.TypeLegSettled)
	var n uint64
	r.run(&n, func() bool { return len(q.Info().Settlements) == 1 })
	before := r.payer.Info()
	n++
	r.period(n, 2_000_000, 10_000)
	pi := r.payer.Info()
	if pi.ActiveLeg != 1 || pi.BestSeq != before.BestSeq || countEvents(r.payer, "commitment_refused", "") != 0 {
		t.Fatalf("the payer signed on the leg being settled: before %+v after %+v events %v", before, pi, r.payer.Events())
	}
	drop(q)
	resendSettled(r, q)
	pi, qi := r.payer.Info(), q.Info()
	if pi.ActiveLeg != 2 || pi.BestSeq != before.BestSeq+1 || pi.BestCum != qi.BestCum || countEvents(r.payer, "leg_roll", "commitments continue on leg 2") != 1 || countEvents(r.payer, "commitment_refused", "") != 0 {
		t.Fatalf("after the payee's word: payer %+v payee best %d events %v", pi, qi.BestCum, r.payer.Events())
	}
}

// TestLegRollWaitsOnOlderCommitment: the payer signed once more on a leg
// the payee had already settled (its LEG_SETTLED came late). The payee's
// word then names a commitment that is not the last one signed, and the
// payer does not move on it: it waits for the settlement on chain, as it
// always did, and carries on from there.
func TestLegRollWaitsOnOlderCommitment(t *testing.T) {
	r := newRig(t, nil)
	pc := payerBlindToSettlements(t, r)
	q := r.payee()
	drop(q, channel.TypeLegSettled)
	var n uint64
	r.run(&n, func() bool { return len(q.Info().Settlements) == 1 })
	// The hold runs out with no word from the payee: the payer signs on.
	n++
	r.period(n, 2_000_000, 10_000)
	if pi := r.payer.Info(); pi.ActiveLeg != 1 || countEvents(r.payer, "commitment_refused", "leg_frozen") != 1 {
		t.Fatalf("payer %+v events %v", pi, r.payer.Events())
	}
	drop(q)
	resendSettled(r, q)
	if pi := r.payer.Info(); pi.ActiveLeg != 1 || len(pi.Settlements) != 0 || countEvents(r.payer, "leg_roll", "commitments stay on it") != 1 {
		t.Fatalf("the payer moved on an older commitment: %+v events %v", pi, r.payer.Events())
	}
	pc.set(func() { pc.hideIf = nil })
	r.step()
	pi, qi := r.payer.Info(), q.Info()
	if pi.ActiveLeg != 2 || len(pi.Settlements) != 1 || pi.Settlements[0].Txid != qi.Settlements[0].Txid || pi.Settlements[0].Cumulative != qi.Settlements[0].Cumulative {
		t.Fatalf("after the proof: payer %+v payee %+v", pi, qi)
	}
	r.run(&n, func() bool {
		pi, qi := r.payer.Info(), q.Info()
		return pi.ActiveLeg == qi.ActiveLeg && pi.BestCum == qi.BestCum && qi.Gate.Action == "funded"
	})
}

// TestReanchorNoLapse: the same across a cooperative re-anchor. The payer
// signs on the leg the settlement made as soon as the chain has taken its
// own broadcast of the settlement, and the payee counts on it from the
// payer's release: neither waits for the block, no commitment is refused
// and the gate stays "funded".
func TestReanchorNoLapse(t *testing.T) {
	r, _ := reRig(t)
	pc := payerBlindToSettlements(t, r)
	q := r.payee()
	var n uint64
	check := func() {
		t.Helper()
		pi, qi := r.payer.Info(), q.Info()
		if qi.Gate == nil || qi.Gate.Action != "funded" {
			t.Fatalf("period %d: the gate is %+v (payer best %d on leg %d, payee best %d on leg %d): %v", n, qi.Gate, pi.BestCum, pi.ActiveLeg, qi.BestCum, qi.ActiveLeg, r.payer.Events())
		}
		if got := countEvents(r.payer, "commitment_refused", ""); got != 0 {
			t.Fatalf("period %d: %d commitments refused: %v", n, got, r.payer.Events())
		}
	}
	for len(q.Info().Settlements) < 1 {
		if n++; n > 16 {
			t.Fatalf("no re-anchor in %d periods: payee %+v", n, q.Info())
		}
		r.period(n, 2_000_000, 10_000)
		check()
	}
	if got := reasons(q.Info()); got[0] != "reanchor" {
		t.Fatalf("payee settlements %v", got)
	}
	for i := 0; i < 2; i++ {
		n++
		r.period(n, 2_000_000, 10_000)
		check()
	}
	pi, qi := r.payer.Info(), q.Info()
	if pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || pi.BestCum != qi.BestCum || len(pi.Settlements) != 0 {
		t.Fatalf("payer %+v payee %+v", pi, qi)
	}
	pc.set(func() { pc.hideIf = nil })
	r.step()
	if pi := r.payer.Info(); len(pi.Settlements) != 1 || pi.Settlements[0].Reason != "reanchor" {
		t.Fatalf("after the proof: payer %+v", pi)
	}
}
