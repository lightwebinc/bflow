package station

import (
	"reflect"
	"slices"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/settle"
)

// commitments are a settled floor plus prepaid credit; settlement pays
// the settled floor; unused credit returns to the payer.

// replayed stops both stations and restores each from its state file
// alone (the journal replay).
func (r *rig) replayed() (payer, payee Info) {
	r.t.Helper()
	r.link.Close()
	r.sv.Close()
	qc := r.qcfg
	qc.StatePath = r.payeeState()
	q, err := Restore(r.ctx, qc)
	if err != nil {
		r.t.Fatal(err)
	}
	p, err := Restore(r.ctx, r.pcfg)
	if err != nil {
		r.t.Fatal(err)
	}
	return p.Info(), q.Info()
}

// sameMoney checks that a replayed station stands where it stood: legs,
// settlements, credit refunds, best and floor.
func sameMoney(t *testing.T, who string, before, after Info) {
	t.Helper()
	if !reflect.DeepEqual(before.Credits, after.Credits) || !reflect.DeepEqual(before.OwedReturns, after.OwedReturns) || !slices.Equal(before.Settlements, after.Settlements) ||
		len(before.Legs) != len(after.Legs) || before.BestCum != after.BestCum || before.Floor != after.Floor || before.Closed != after.Closed {
		t.Fatalf("%s replayed:\n before %+v\n after  %+v", who, before, after)
	}
	for i := range before.Legs {
		if before.Legs[i].Base != after.Legs[i].Base || before.Legs[i].State != after.Legs[i].State {
			t.Fatalf("%s leg %d replayed: %+v, was %+v", who, i+1, after.Legs[i], before.Legs[i])
		}
	}
}

// An idle channel opens at the whole prepay cap: the opening commitment is
// prepaid credit, not payment. Closed with nothing used, the payer pays
// only the close token.
func TestIdleOpenWholeCapClosePaysToken(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.InitialSpendSat = 0 // the default: the whole cap
	r.start()
	pi := r.payer.Info()
	if pi.BestSeq != 1 || pi.BestCum != r.c.Settlement.PrepayCapSat {
		t.Fatalf("opening commitment %d at seq %d, want the whole cap %d", pi.BestCum, pi.BestSeq, r.c.Settlement.PrepayCapSat)
	}
	l := activeLeg(t, r)
	if err := r.payer.Close(r.ctx, "idle"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	r.step()
	checkClose(t, r, l, channel.CloseTokenSat)
	st, _ := closeTx(t, r)
	qi := r.payee().Info()
	if st.Cumulative != channel.CloseTokenSat || len(qi.Credits) != 0 {
		t.Fatalf("idle close %+v, credits %+v", st, qi.Credits)
	}
	if rep := r.audit(r.payeeState()); rep.PaidSat != channel.CloseTokenSat || rep.ReturnedSat != 0 {
		t.Fatalf("audit %+v", rep)
	}
}

// With the opening at the whole cap, a first period whose rate is above a
// third of the cap is not throttled. (The gate wants owed plus
// lookahead_periods of spend, so no opening carries a rate above
// cap / (1 + lookahead_periods): half the cap here.)
func TestFirstPeriodAboveThirdOfCapNotThrottled(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.InitialSpendSat = 0
	r.start()
	capSat := r.c.Settlement.PrepayCapSat
	bytes := capSat * 45 / 100 * 1_000 // 1 sat per 1,000 bytes: 45% of the cap
	for n := uint64(1); n <= 3; n++ {
		r.period(n, bytes, 10_000)
		if qi := r.payee().Info(); qi.Gate == nil || qi.Gate.Action != enforce.ActionFunded {
			t.Fatalf("period %d: gate %+v (best %d, owed %d)", n, qi.Gate, qi.BestCum, qi.Owed)
		}
	}
	if n := countEvents(r.payee(), "gate", "throttled"); n != 0 {
		t.Fatalf("throttled %d times: %v", n, r.payee().Events())
	}
	if qi := r.payee().Info(); qi.Floor <= capSat/3 {
		t.Fatalf("floor %d after the first periods, not above a third of the cap %d", qi.Floor, capSat)
	}
}

// A busy channel pays exactly the settled floor of the final reconciled
// period (and the close token when a roll carried the base past it), and
// the replayed journals agree.
func TestBusyClosePaysFloorAndReplays(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for n := uint64(1); n <= 3; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	l := activeLeg(t, r)
	best := r.payer.Info().BestCum
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	r.step()
	st, _ := closeTx(t, r)
	pi, qi := r.payer.Info(), r.payee().Info()
	// Paid in all: the floor, or, when a roll carried the leg's base past
	// it, the floor and the close token, with the carried credit returned.
	want := qi.Floor
	if l.Base >= qi.Floor {
		want += channel.CloseTokenSat
	}
	if st.Cumulative != max(qi.Floor, l.Base+channel.CloseTokenSat) || qi.Floor != pi.Floor || st.Cumulative >= best {
		t.Fatalf("close %d, floor %d (payer %d), base %d, best before %d", st.Cumulative, qi.Floor, pi.Floor, l.Base, best)
	}
	if rep := r.audit(r.payeeState()); rep.PaidSat != want || rep.PaidSat+rep.ReturnedSat != st.Cumulative {
		t.Fatalf("audit paid %d returned %d, want paid %d", rep.PaidSat, rep.ReturnedSat, want)
	}
	checkClose(t, r, l, st.Cumulative-l.Base)
	p2, q2 := r.replayed()
	sameMoney(t, "payer", pi, p2)
	sameMoney(t, "payee", qi, q2)
}

// A close over a period older than the payee's latest reconciled one is
// refused (close_not_final); the payer closes again over the final period,
// and that close pays its floor.
func TestCloseNotFinalRefused(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for n := uint64(1); n <= 2; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	// Sign a close over period 1, as a payer behind by one period would.
	s := r.payer
	s.mu.Lock()
	res := s.results[1]
	floor, err := s.rateLocked(res.Summary)
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	li := s.snap.Legs[s.payer.ActiveLeg()]
	cum, _ := channel.SettledCumulative(li.Base, floor)
	sum, err := s.commitSummaryLocked(res.Summary, settle.SeqClose)
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	cm, err := s.payer.Close(cum, sum)
	if err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.recordSignedLocked(cm.Seq, cum, 1)
	s.snap.Closing, s.snap.ClosePeriod = "test", 1
	b, _ := cm.Encode()
	s.snap.Pending = b
	_ = s.sendLocked(channel.TypeCommitment, b)
	s.mu.Unlock()
	r.quiesce()
	r.step()
	q := r.payee()
	if countEvents(q, "commitment_refused", "close over period 1") != 1 {
		t.Fatalf("stale close not refused: %v", q.Events())
	}
	if countEvents(r.payer, "commitment_refused", "close_not_final") == 0 {
		t.Fatalf("payer did not see close_not_final: %v", r.payer.Events())
	}
	st, _ := closeTx(t, r)
	qi := q.Info()
	if st.Cumulative != qi.Floor || st.Cumulative <= cum {
		t.Fatalf("close %d, final floor %d, stale close %d", st.Cumulative, qi.Floor, cum)
	}
}

// A payer gone after a roll: the refund-safety settlement of the new leg
// returns all the credit above the settled floor, the credit the roll
// carried included (from the roll's token), so the channel pays the floor.
func TestRefundSafetyAfterRollReturnsAllCredit(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.start()
	var n uint64
	r.run(&n, func() bool {
		pi := r.payer.Info()
		if pi.ActiveLeg != 2 || len(pi.Legs) < 2 {
			return false
		}
		return pi.Legs[1].State == "funded" && pi.BestCum > pi.Legs[1].Base && r.payee().Info().ActiveLeg == 2
	})
	qi := r.payee().Info()
	roll := qi.Settlements[0]
	if roll.Cumulative <= qi.Floor {
		t.Fatalf("the roll carried no credit: %+v, floor %d", roll, qi.Floor)
	}
	lock := r.payer.Info().Legs[1].RefundLockTime
	for {
		h, err := r.client.CurrentHeight(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if h+2 >= lock {
			break
		}
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	r.step()
	qi = r.payee().Info()
	st := qi.Settlements[len(qi.Settlements)-1]
	if st.Leg != 2 || st.Reason != "refund_safety" || len(qi.Credits) != 1 {
		t.Fatalf("settlements %+v, credits %+v", qi.Settlements, qi.Credits)
	}
	cr := qi.Credits[0]
	if !cr.Sent || cr.RefundSat != st.Cumulative-qi.Floor || len(cr.Inputs) != 2 || cr.Inputs[1] != roll.Txid {
		t.Fatalf("credit %+v, settled %+v, floor %d", cr, st, qi.Floor)
	}
	pi := r.payer.Info()
	if len(pi.Credits) != 1 || pi.Credits[0].Txid != cr.Txid {
		t.Fatalf("payer credits %+v", pi.Credits)
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.PaidSat != qi.Floor || rep.ReturnedSat != cr.RefundSat {
		t.Fatalf("audit %+v", rep)
	}
	p2, q2 := r.replayed()
	sameMoney(t, "payer", pi, p2)
	sameMoney(t, "payee", qi, q2)
}

// A payer gone right after a roll, before it signed anything on the new
// leg: the refund-safety trigger freezes that leg with nothing settled on
// it, and LEG_SETTLED seq 0 names the credit refund that returns all the
// credit the roll carried above the settled floor, from the roll's token.
func TestRefundSafetyNothingOnLegReturnsRolledCredit(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	r.start()
	zero := func() bool {
		pi := r.payer.Info()
		if pi.ActiveLeg != 2 || len(pi.Legs) < 2 {
			return false
		}
		l := pi.Legs[1]
		return l.State == "funded" && pi.BestCum <= l.Base && r.payee().Info().ActiveLeg == 2
	}
	for n := uint64(1); !zero(); n++ {
		if n > 16 {
			t.Fatalf("no empty leg 2 reached: %+v", r.payer.Info())
		}
		r.period(n, 2_000_000, 10_000)
		if n == 2 {
			r.payer.SetWithhold(r.ctx, true) // the payer signs nothing more
		}
	}
	qi := r.payee().Info()
	roll := qi.Settlements[0]
	base := qi.Legs[1].Base
	if base <= qi.Floor || roll.Cumulative != base {
		t.Fatalf("the roll carried no credit: %+v, leg 2 base %d, floor %d", roll, base, qi.Floor)
	}
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Held == "" {
		t.Fatalf("the roll's token is not held while its credit is owed: %+v", refs)
	}
	lock := r.payer.Info().Legs[1].RefundLockTime
	for {
		h, err := r.client.CurrentHeight(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if h+2 >= lock {
			break
		}
		if _, err := r.client.Mine(r.ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	r.step()
	qi = r.payee().Info()
	if len(qi.Settlements) != 1 || len(qi.Credits) != 1 {
		t.Fatalf("settlements %+v, credits %+v, legs %+v, events %v", qi.Settlements, qi.Credits, qi.Legs, r.payee().Events())
	}
	cr := qi.Credits[0]
	if cr.Leg != 2 || cr.Seq != 0 || !cr.Sent || cr.RefundSat != base-qi.Floor || len(cr.Inputs) != 1 || cr.Inputs[0] != roll.Txid {
		t.Fatalf("credit %+v, leg 2 base %d, floor %d", cr, base, qi.Floor)
	}
	if got := qi.Legs[1].BaseAfter; got != qi.Floor {
		t.Fatalf("payee: leg 2 ends at %d, want the floor %d", got, qi.Floor)
	}
	pi := r.payer.Info()
	if len(pi.Credits) != 1 || pi.Credits[0].Txid != cr.Txid || pi.Credits[0].RefundSat != cr.RefundSat || pi.Legs[1].BaseAfter != qi.Floor {
		t.Fatalf("payer credits %+v, leg 2 %+v", pi.Credits, pi.Legs[1])
	}
	id, _ := chainhash.NewHashFromHex(cr.Txid)
	if st := r.chain.TxStatus(*id); !st.Known || st.Confirmations < 1 {
		t.Fatalf("credit refund %s not mined", cr.Txid)
	}
	r.payerClean()
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.PaidSat != qi.Floor || rep.ReturnedSat != cr.RefundSat {
		t.Fatalf("audit %+v", rep)
	}
	if refs, err = Tokens(r.payeeState()); err != nil {
		t.Fatal(err)
	}
	for _, ref := range refs {
		if ref.Held != "" {
			t.Fatalf("token held past the settlement that returned its credit: %+v", ref)
		}
	}
	p2, q2 := r.replayed()
	sameMoney(t, "payer", pi, p2)
	sameMoney(t, "payee", qi, q2)
	if q2.Legs[1].BaseAfter != qi.Floor || p2.Legs[1].BaseAfter != qi.Floor {
		t.Fatalf("replayed leg 2 ends at %d (payer %d), want %d", q2.Legs[1].BaseAfter, p2.Legs[1].BaseAfter, qi.Floor)
	}
}
