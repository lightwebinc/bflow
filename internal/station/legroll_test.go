package station

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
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
	t.Parallel()
	r := newRig(t, nil)
	pc := payerBlindToSettlements(t, r)
	q := r.payee()
	var n uint64
	for len(q.Info().Settlements) < 3 {
		if n++; n > 20 {
			t.Fatalf("no three rolls in %d periods: payee %+v", n, q.Info())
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
	if pi.ActiveLeg != 4 || len(pi.Settlements) != 0 || countEvents(r.payer, "leg_roll", "commitments continue on leg") != 3 {
		t.Fatalf("payer %+v events %v", pi, r.payer.Events())
	}
	r.payer.mu.Lock()
	left1, left2, state1 := r.payer.snap.Legs[1].Left, r.payer.snap.Legs[2].Left && r.payer.snap.Legs[3].Left, r.payer.snap.Legs[1].State
	base4 := r.payer.snap.Legs[4].Base
	waiting := len(r.payer.pendingSettledLocked())
	r.payer.mu.Unlock()
	if !left1 || !left2 || state1 != "funded" || base4 != qi.Settlements[2].Cumulative || waiting != 3 {
		t.Fatalf("payer legs: left %v %v, leg 1 %q, leg 4 base %d, payee settled at %d; %d settlements wait for depth", left1, left2, state1, base4, qi.Settlements[2].Cumulative, waiting)
	}
	// A restart replays the early moves.
	r.restart()
	q = r.payee()
	n++
	r.period(n, 2_000_000, 10_000)
	if pi, qi := r.payer.Info(), q.Info(); pi.ActiveLeg != 4 || pi.BestCum != qi.BestCum || qi.Gate.Action != "funded" {
		t.Fatalf("after the restart: payer %+v payee gate %+v", pi, qi.Gate)
	}
	// The proofs show: all three settlements are verified, oldest first.
	pc = r.pcfg.Chain.(*pickyChain)
	pc.set(func() { pc.hideIf = nil })
	for i := 0; i < 3; i++ {
		r.step()
	}
	pi, qi = r.payer.Info(), q.Info()
	if len(pi.Settlements) != 3 || pi.Legs[0].State != "settled" || pi.Legs[1].State != "settled" || pi.Legs[2].State != "settled" || pi.Pending {
		t.Fatalf("after the proofs: payer %+v payee %+v", pi, qi)
	}
	for i := range pi.Settlements {
		if pi.Settlements[i].Txid != qi.Settlements[i].Txid || pi.Settlements[i].Cumulative != qi.Settlements[i].Cumulative {
			t.Fatalf("settlement %d: payer %+v payee %+v", i, pi.Settlements[i], qi.Settlements[i])
		}
	}
	r.payer.mu.Lock()
	left1, left2 = r.payer.snap.Legs[1].Left, r.payer.snap.Legs[2].Left || r.payer.snap.Legs[3].Left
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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

// TestPendingSettledKeptPerLeg: the LEG_SETTLED messages that wait for
// depth are kept one per leg, in leg order, and one leg's never displaces
// another's.
func TestPendingSettledKeptPerLeg(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	body := func(leg, seq uint32) []byte {
		b, err := (&channel.LegSettled{Leg: leg, Seq: seq, Txid: chainhash.Hash{byte(leg), byte(seq)}}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	s := r.payer
	s.mu.Lock()
	defer s.mu.Unlock()
	legs := func() (out []uint32) {
		for _, b := range s.pendingSettledLocked() {
			m, err := channel.DecodeLegSettled(b)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, m.Leg*100+m.Seq)
		}
		return out
	}
	same := func(want ...uint32) bool {
		got := legs()
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}
	s.pendSettledLocked(2, body(2, 5))
	s.pendSettledLocked(4, body(4, 9))
	s.pendSettledLocked(3, body(3, 7))
	s.pendSettledLocked(1, body(1, 2))
	if !same(102, 205, 307, 409) || s.pendingSettledLegLocked() != 1 {
		t.Fatalf("kept %v, first leg %d", legs(), s.pendingSettledLegLocked())
	}
	// The latest word on a leg takes the place of the one before, and of
	// no other.
	s.pendSettledLocked(3, body(3, 6))
	if !same(102, 205, 306, 409) {
		t.Fatalf("after a second word on leg 3: %v", legs())
	}
	s.unpendSettledLocked(1)
	if !same(205, 306, 409) || s.pendingSettledLegLocked() != 2 || len(s.snap.PendingSettledNext) == 0 {
		t.Fatalf("after leg 1 is done: %v", legs())
	}
	// A later leg's can be done first (its settlement is proven first).
	s.unpendSettledLocked(3)
	if !same(205, 409) {
		t.Fatalf("after leg 3 is done: %v", legs())
	}
	s.pendSettledLocked(3, body(3, 6))
	for leg := uint32(5); leg <= 12; leg++ {
		s.pendSettledLocked(leg, body(leg, 1))
	}
	if got := legs(); len(got) != maxPendingSettled || got[0] != 205 || got[len(got)-1] != 901 {
		t.Fatalf("beyond the bound: %v", got)
	}
	// A leg already kept is still updated at the bound.
	s.pendSettledLocked(9, body(9, 2))
	if got := legs(); got[len(got)-1] != 902 {
		t.Fatalf("an update at the bound: %v", got)
	}
	// The state file carries them.
	b, err := json.Marshal(s.snap)
	if err != nil {
		t.Fatal(err)
	}
	var back snapshot
	if err := json.Unmarshal(b, &back); err != nil || len(back.PendingSettledLater) != maxPendingSettled-2 {
		t.Fatalf("snapshot: %v, %d later", err, len(back.PendingSettledLater))
	}
	for _, q := range s.pendingSettledLocked() {
		m, _ := channel.DecodeLegSettled(q)
		s.unpendSettledLocked(m.Leg)
	}
	if len(legs()) != 0 || s.snap.PendingSettled != nil {
		t.Fatalf("after all are done: %v", legs())
	}
}

// TestLeftLegSettledByOlderSeq: the payer left leg 1 on the payee's word
// that its last commitment settled the leg, and what is mined is an older
// commitment. Once the payee names it and it is proven, the payer books the
// leg as settled by it, with what it paid; leg 2 keeps the base its
// commitments were signed on.
func TestLeftLegSettledByOlderSeq(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	qc := &pickyChain{Chain: r.client, refuse: func(*transaction.Transaction) bool { return true }}
	r.qcfg.Chain = qc
	r.start()
	q := r.payee()
	q.mu.Lock()
	older := q.payee.Best()
	q.mu.Unlock()
	if older == nil {
		t.Fatal("no commitment at the opening")
	}
	// The payee's settlement of leg 1 does not reach the chain, so it says
	// nothing; the test speaks for it.
	var n uint64
	r.run(&n, func() bool { return q.Info().Pending })
	pi := r.payer.Info()
	if pi.ActiveLeg != 1 || pi.BestSeq == older.Commitment.Seq {
		t.Fatalf("payer %+v", pi)
	}
	say := func(m *channel.LegSettled) {
		t.Helper()
		b, err := m.Encode()
		if err != nil {
			t.Fatal(err)
		}
		q.mu.Lock()
		_ = q.sendLocked(channel.TypeLegSettled, b)
		q.mu.Unlock()
		r.quiesce()
	}
	say(&channel.LegSettled{Leg: 1, Seq: pi.BestSeq, Txid: chainhash.Hash{9}})
	left := r.payer.Info()
	if left.ActiveLeg != 2 || len(left.Settlements) != 0 {
		t.Fatalf("after the payee's word: %+v events %v", left, r.payer.Events())
	}
	r.payer.mu.Lock()
	base2 := r.payer.snap.Legs[2].Base
	r.payer.mu.Unlock()
	tx, err := channel.Complete(older, r.qcfg.Deriver)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.chain.SubmitAndMine(tx); err != nil {
		t.Fatal(err)
	}
	say(&channel.LegSettled{Leg: 1, Seq: older.Commitment.Seq, Txid: *tx.TxID()})
	pi = r.payer.Info()
	if len(pi.Settlements) != 1 || pi.Settlements[0].Txid != tx.TxID().String() || pi.Settlements[0].Seq != older.Commitment.Seq || pi.Settlements[0].Cumulative != older.Commitment.CumulativeSat || pi.Legs[0].State != "settled" || pi.ActiveLeg != 2 || pi.Pending {
		t.Fatalf("after the proof of the older commitment: %+v events %v", pi, r.payer.Events())
	}
	r.payer.mu.Lock()
	after2, left1 := r.payer.snap.Legs[2].Base, r.payer.snap.Legs[1].Left
	r.payer.mu.Unlock()
	if after2 != base2 || left1 || base2 == older.Commitment.CumulativeSat || countEvents(r.payer, "leg_roll", "an older commitment than the one the payee named") != 1 {
		t.Fatalf("leg 2 base %d (was %d), leg 1 left %v, events %v", after2, base2, left1, r.payer.Events())
	}
	// A restart replays it.
	r.link.Close()
	p2, err := Restore(r.ctx, r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	if i := p2.Info(); i.ActiveLeg != 2 || i.Legs[0].State != "settled" || i.BestCum != pi.BestCum {
		t.Fatalf("restored: %+v", i)
	}
}

// TestLegRollProofShortOfDepth: the payee's settlement is in a block but
// not yet at the contract's depth when its LEG_SETTLED arrives. The payer
// moves to the next leg all the same, and books the settlement when it is
// deep enough.
func TestLegRollProofShortOfDepth(t *testing.T) {
	t.Parallel()
	r := newRig(t, func(c *contract.Contract) { c.Settlement.ConfirmationDepth = 2 })
	// The payee's settlement waits for the test's blocks; the payer signs
	// nothing on leg 1 while the payee's word is held back.
	r.qcfg.Policy.MineOnBroadcast = false
	r.pcfg.Policy.RollHold = time.Hour
	r.start()
	q := r.payee()
	drop(q, channel.TypeLegSettled)
	var n uint64
	r.run(&n, func() bool { return len(q.Info().Settlements) == 1 })
	if _, err := r.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	block := func() {
		_ = r.chain.MineEmpty(1)
		r.step()
	}
	drop(q)
	resendSettled(r, q)
	pi, qi := r.payer.Info(), q.Info()
	if pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || len(pi.Settlements) != 0 || !pi.Pending || countEvents(r.payer, "leg_roll", "commitments continue on leg 2") != 1 || countEvents(r.payer, "commitment_refused", "") != 0 {
		t.Fatalf("payer %+v payee leg %d events %v", pi, qi.ActiveLeg, r.payer.Events())
	}
	block()
	pi = r.payer.Info()
	if len(pi.Settlements) != 1 || pi.Settlements[0].Txid != qi.Settlements[0].Txid || pi.Legs[0].State != "settled" {
		t.Fatalf("at depth: payer %+v", pi)
	}
}
