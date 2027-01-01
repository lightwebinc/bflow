package station

import (
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/summary"
)

// reRig is a rig whose payer answers a settle intent with a re-anchor, and
// whose wallet counts what it is asked.
func reRig(t *testing.T) (*rig, *countWallet) {
	t.Helper()
	r := newRig(t, nil)
	r.pcfg.Policy.Reanchor, r.pcfg.Policy.ReanchorCapPct = true, 100
	w := &countWallet{Wallet: r.pcfg.Wallet}
	r.pcfg.Wallet = w
	return r, w
}

// drop loses every message of the given types a station sends, until lifted.
func drop(st *Station, types ...string) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(types) == 0 {
		st.sendDrop = nil
		return
	}
	st.sendDrop = func(typ string) bool {
		for _, t := range types {
			if t == typ {
				return true
			}
		}
		return false
	}
}

// run meters periods from *n on until cond holds.
func (r *rig) run(n *uint64, cond func() bool) {
	r.t.Helper()
	for i := 0; i < 16; i++ {
		if cond() {
			return
		}
		*n++
		r.period(*n, 2_000_000, 10_000)
	}
	r.t.Fatalf("condition not reached after period %d: payer %+v payee %+v", *n, r.payer.Info(), r.payee().Info())
}

func (r *rig) restart() {
	r.t.Helper()
	r.link.Close()
	r.sv.Close()
	var err error
	if r.payer, err = Restore(r.ctx, r.pcfg); err != nil {
		r.t.Fatal(err)
	}
	r.start()
}

func (r *rig) wait(d time.Duration) {
	r.t.Helper()
	r.clock.Set(r.clock.Now().Add(d))
	r.step()
}

func reasons(i Info) []string {
	var out []string
	for _, s := range i.Settlements {
		out = append(out, s.Reason)
	}
	return out
}

// TestReanchorChannel: a channel settles twice by cooperative re-anchor and
// closes. The wallet pays once: legs 2 and 3 ride on the coin of leg 1. Both
// stations restart from their state files between the two re-anchors, a
// verify-only agent follows the payee across them, and the settlements
// conserve the cumulative.
func TestReanchorChannel(t *testing.T) {
	t.Parallel()
	r, w := reRig(t)
	r.start()
	var n uint64
	r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 1 })
	pi, qi := r.payer.Info(), r.payee().Info()
	if got := reasons(qi); len(got) != 1 || got[0] != "reanchor" {
		t.Fatalf("payee settlements %v", got)
	}
	if !pi.Settlements[0].Verified || pi.Settlements[0].Reason != "reanchor" || pi.Settlements[0].Txid != qi.Settlements[0].Txid {
		t.Fatalf("payer settlement %+v, payee %+v", pi.Settlements[0], qi.Settlements[0])
	}
	if pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || pi.Reanchor != "" || qi.Reanchor != "" {
		t.Fatalf("after one re-anchor: payer %+v payee %+v", pi, qi)
	}
	l2 := pi.Legs[1]
	if l2.ReanchorOf != 1 || l2.FundingVout != channel.ReanchorVout || l2.FundingTxid != qi.Settlements[0].Txid || l2.Base != qi.Settlements[0].Cumulative {
		t.Fatalf("leg 2 %+v does not ride on settlement %+v", l2, qi.Settlements[0])
	}
	if want := pi.Legs[0].DepositSat - 300 - qi.Settlements[0].Out0Sat; l2.DepositSat != want {
		t.Fatalf("leg 2 holds %d, want %d", l2.DepositSat, want)
	}
	// the re-anchor pays the settled floor, not the best; the unused
	// credit stays in leg 2's 2-of-2 and the payer's commitments go on
	// above it.
	if st := qi.Settlements[0]; st.Cumulative > qi.Floor || st.Cumulative >= pi.BestCum || pi.BestCum <= l2.Base || len(qi.Credits) != 0 {
		t.Fatalf("re-anchor settled %+v, floor %d, best %d, leg 2 base %d, credits %+v", st, qi.Floor, pi.BestCum, l2.Base, qi.Credits)
	}
	if w.count() != 1 {
		t.Fatalf("the wallet was asked %d times", w.count())
	}

	r.restart()
	r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 2 })
	pi, qi = r.payer.Info(), r.payee().Info()
	if got := reasons(qi); len(got) != 2 || got[1] != "reanchor" || pi.ActiveLeg != 3 || qi.ActiveLeg != 3 {
		t.Fatalf("after two re-anchors: %v, payer %+v payee %+v", got, pi, qi)
	}
	if pi.Legs[2].FundingTxid != qi.Settlements[1].Txid || pi.Legs[2].ReanchorOf != 2 {
		t.Fatalf("leg 3 %+v", pi.Legs[2])
	}
	if w.count() != 1 {
		t.Fatalf("the wallet was asked %d times", w.count())
	}
	if qi.Gate.Action != "funded" || pi.BestCum != qi.BestCum {
		t.Fatalf("payer best %d, payee best %d, gate %+v", pi.BestCum, qi.BestCum, qi.Gate)
	}

	// The verify-only agent, from the tee alone, stands where the payee does.
	q := r.payee()
	ex := summary.ExampleSchedule()
	ref, _ := ex.Ref()
	ag, err := NewAgent(AgentConfig{Payee: keys.LabKey("payee").PubKey(), Channel: q.Channel(), Schedules: map[string]*summary.Schedule{ref: ex},
		Tee: &fakeTee{recs: q.Tee(0, 0).Records}, Now: r.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := ag.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	if ai := ag.Info(); ai.BestCum != qi.BestCum || ai.BestSeq != qi.BestSeq || ai.ActiveLeg != 3 || len(ai.Refused) != 0 {
		t.Fatalf("agent %+v, payee %+v", ai, qi)
	}

	r.period(n+1, 2_000_000, 10_000)
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.step()
	pi, qi = r.payer.Info(), r.payee().Info()
	if !pi.Closed || !qi.Closed || len(pi.Settlements) != 3 || len(qi.Settlements) != 3 {
		t.Fatalf("close: payer %+v payee %+v", pi, qi)
	}
	var sum uint64
	for _, s := range qi.Settlements {
		sum += s.Out0Sat
	}
	if sum != qi.Settlements[2].Cumulative {
		t.Fatalf("settlements pay %d, the close cumulative is %d", sum, qi.Settlements[2].Cumulative)
	}
	// Every refund is spent for good: each leg's coin moved on or was closed.
	for leg := uint32(1); leg <= 3; leg++ {
		if _, err := r.payer.Refund(r.ctx, leg); err == nil {
			t.Fatalf("refund of leg %d accepted after the close", leg)
		}
	}
}

// TestReanchorSilentPeer loses one message of the re-anchor for good, at
// each step in turn. Nothing is stuck and nothing is lost: both sides give
// the re-anchor up, the payee settles the leg with the commitment it holds,
// the payer verifies that settlement and funds leg 2 with new coin, and the
// channel carries on from the settled cumulative.
func TestReanchorSilentPeer(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		payer    bool // the station whose message is lost
		typ      string
		at       string // the payer's re-anchor state when the message is lost
		released bool
	}{
		{"proposal lost", true, channel.TypeReanchorPropose, reProposed, false},
		{"payee signature lost", false, channel.TypeReanchorSigned, reProposed, false},
		{"refund request lost", true, channel.TypeOpen, reSigned, false},
		{"refund counter-signature lost", false, channel.TypeOpenAck, reSigned, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, w := reRig(t)
			r.start()
			if tc.payer {
				drop(r.payer, tc.typ)
			} else {
				drop(r.payee(), tc.typ)
			}
			var n uint64
			r.run(&n, func() bool { return r.payer.Info().Reanchor == tc.at })
			before := r.payer.Info()
			if len(r.payee().Info().Settlements) != 0 {
				t.Fatalf("settled already: %+v", r.payee().Info().Settlements)
			}
			// Nobody answers: both give up after the wait.
			r.wait(31 * time.Second)
			drop(r.payer)
			drop(r.payee())
			r.step()
			r.step()
			pi, qi := r.payer.Info(), r.payee().Info()
			if pi.Reanchor != "" || qi.Reanchor != "" {
				t.Fatalf("re-anchor still open: payer %q payee %q", pi.Reanchor, qi.Reanchor)
			}
			if len(qi.Settlements) != 1 || len(pi.Settlements) != 1 || !pi.Settlements[0].Verified || pi.Settlements[0].Txid != qi.Settlements[0].Txid {
				t.Fatalf("settlements: payer %+v payee %+v", pi.Settlements, qi.Settlements)
			}
			if got := qi.Settlements[0].Reason; got != "reanchor_abandoned" && got != "leg_roll" {
				t.Fatalf("settled by %q", got)
			}
			if tc.released != (countEvents(r.payer, "reanchor", "released to the payee") == 1) {
				t.Fatalf("released: %v", !tc.released)
			}
			// The settlement paid what the payer had signed on leg 1, no more.
			// Once the payee had signed the re-anchor, the leg paid exactly
			// the commitment the re-anchor named, whichever way it settled.
			if s := qi.Settlements[0]; tc.typ != channel.TypeReanchorPropose && (s.Cumulative > before.BestCum || (!tc.released && s.Cumulative != before.BestCum)) {
				t.Fatalf("settled %d, the payer had signed %d", s.Cumulative, before.BestCum)
			}
			if w.count() != 2 {
				t.Fatalf("the wallet was asked %d times, want 2 (leg 1 and the fallback leg)", w.count())
			}
			r.run(&n, func() bool { return r.payer.Info().ActiveLeg == 2 && r.payee().Info().ActiveLeg == 2 })
			r.period(n+1, 2_000_000, 10_000)
			pi, qi = r.payer.Info(), r.payee().Info()
			l2 := pi.Legs[1]
			// The leg was settled by the payee on its own (the re-anchor
			// given up): the credit above the floor went back, and leg 2
			// starts from what the payee kept.
			if l2.ReanchorOf != 0 || l2.Base != qi.Settlements[0].Cumulative-returnedOn(qi, 1) || pi.BestCum != qi.BestCum || qi.Gate.Action != "funded" {
				t.Fatalf("after the fallback: leg 2 %+v, payer best %d, payee best %d, gate %+v", l2, pi.BestCum, qi.BestCum, qi.Gate)
			}
			// Leg 1 was settled on chain: its refund is spent.
			if _, err := r.payer.Refund(r.ctx, 1); err == nil {
				t.Fatal("refund of the settled leg accepted")
			}
		})
	}
}

// TestReanchorRestartAtEachStep stops the re-anchor at each step by losing
// the next message, restarts both stations from their state files, and lets
// it run: the re-anchor completes from what is on file.
func TestReanchorRestartAtEachStep(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		payer bool
		typ   string
		at    string
	}{
		{"after the proposal", false, channel.TypeReanchorSigned, reProposed},
		{"after the settlement is completed and held", false, channel.TypeOpenAck, reSigned},
		{"after the release", true, channel.TypeReanchorComplete, reReleased},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, w := reRig(t)
			r.start()
			if tc.payer {
				drop(r.payer, tc.typ)
			} else {
				drop(r.payee(), tc.typ)
			}
			var n uint64
			r.run(&n, func() bool { return r.payer.Info().Reanchor == tc.at })
			if q := r.payee().Info(); q.Reanchor != reSigned {
				t.Fatalf("payee re-anchor state %q", q.Reanchor)
			}
			r.restart()
			r.wait(time.Second)
			r.step()
			pi, qi := r.payer.Info(), r.payee().Info()
			if got := reasons(qi); len(got) != 1 || got[0] != "reanchor" {
				t.Fatalf("payee settlements %v (payer %+v)", got, pi)
			}
			if len(pi.Settlements) != 1 || !pi.Settlements[0].Verified || pi.ActiveLeg != 2 || qi.ActiveLeg != 2 || pi.Reanchor != "" {
				t.Fatalf("payer %+v payee %+v", pi, qi)
			}
			if w.count() != 1 {
				t.Fatalf("the wallet was asked %d times", w.count())
			}
			// And a second restart replays the whole re-anchor from the journal.
			r.restart()
			r.period(n+1, 2_000_000, 10_000)
			if pi, qi := r.payer.Info(), r.payee().Info(); pi.BestCum != qi.BestCum || pi.ActiveLeg != 2 || qi.Gate.Action != "funded" {
				t.Fatalf("after the replay: payer %+v payee %+v", pi, qi)
			}
		})
	}
}

// TestReanchorBroadcastRetried: a re-anchor the chain does not take at once
// is kept and sent again; the leg it carries serves meanwhile.
func TestReanchorBroadcastRetried(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	flaky := &flakyChain{Chain: r.client}
	r.qcfg.Chain = flaky
	r.start()
	var n uint64
	// Fail the broadcast that follows the payee's signature.
	q := r.payee()
	q.mu.Lock()
	q.sendHook = func(typ string) {
		if typ == channel.TypeReanchorSigned {
			flaky.mu.Lock()
			flaky.n = 1
			flaky.mu.Unlock()
		}
	}
	q.mu.Unlock()
	r.run(&n, func() bool { return r.payer.Info().ActiveLeg == 2 })
	qi := r.payee().Info()
	if qi.ActiveLeg != 2 {
		t.Fatalf("payee %+v", qi)
	}
	r.period(n+1, 2_000_000, 10_000)
	pi, qi := r.payer.Info(), r.payee().Info()
	if len(qi.Settlements) != 1 || qi.Settlements[0].Reason != "reanchor" || qi.Pending || len(pi.Settlements) != 1 || pi.BestCum != qi.BestCum {
		t.Fatalf("payer %+v payee %+v", pi, qi)
	}
	// The payer sends its copy too: when that is mined first, the payee takes
	// the settlement as settled and keeps nothing for retry.
	flaky.mu.Lock()
	defer flaky.mu.Unlock()
	if flaky.n != 0 || countEvents(r.payee(), "error", "kept for retry") > 1 {
		t.Fatal("the broadcast was not refused once")
	}
}

// TestReanchorOnlyWhenAsked: a payee signs no re-anchor it did not ask for
// with SETTLE_INTENT, and none at all when its policy says so; the payer
// then funds its next leg.
func TestReanchorOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	t.Run("not asked", func(t *testing.T) {
		r, _ := reRig(t)
		r.start()
		r.period(1, 2_000_000, 10_000)
		r.payer.mu.Lock()
		r.payer.snap.SettleAsked = 1
		r.payer.settleAskedLocked(r.ctx)
		r.payer.finishLocked()
		r.payer.mu.Unlock()
		r.quiesce()
		if r.payer.Info().Reanchor != reProposed || r.payee().Info().Reanchor != "" {
			t.Fatalf("payer %q payee %q", r.payer.Info().Reanchor, r.payee().Info().Reanchor)
		}
		if countEvents(r.payee(), "reanchor_refused", "no settlement of it was asked for") == 0 {
			t.Fatal("the payee did not refuse")
		}
		r.wait(31 * time.Second)
		if pi := r.payer.Info(); pi.Reanchor != "" || len(pi.Legs) != 2 || pi.Legs[1].ReanchorOf != 0 {
			t.Fatalf("payer after the wait: %+v", pi)
		}
	})
	t.Run("policy", func(t *testing.T) {
		r, w := reRig(t)
		r.qcfg.Policy.RefuseReanchor = true
		r.start()
		var n uint64
		r.run(&n, func() bool { return r.payer.Info().Reanchor == reProposed })
		r.wait(31 * time.Second)
		r.run(&n, func() bool { return r.payer.Info().ActiveLeg == 2 })
		qi := r.payee().Info()
		if got := reasons(qi); len(got) != 1 || got[0] != "leg_roll" || w.count() != 2 {
			t.Fatalf("settlements %v, wallet asked %d times", got, w.count())
		}
	})
	t.Run("late owed returns", func(t *testing.T) {
		// A re-anchor settles at the floor alone; with late owed returns
		// outstanding the payee signs none: the leg rolls.
		r, w := reRig(t)
		r.start()
		q := r.payee()
		q.mu.Lock()
		q.snap.LateSat = 500
		q.mu.Unlock()
		var n uint64
		r.run(&n, func() bool { return r.payer.Info().Reanchor == reProposed })
		r.wait(31 * time.Second)
		r.run(&n, func() bool { return r.payer.Info().ActiveLeg == 2 })
		qi := r.payee().Info()
		if got := reasons(qi); len(got) != 1 || got[0] != "leg_roll" || w.count() != 2 || countEvents(r.payee(), "reanchor_refused", "late owed returns") == 0 {
			t.Fatalf("settlements %v, wallet asked %d times", got, w.count())
		}
	})
}

// TestReanchorNotWorthIt: with too little left to carry on, the payer
// answers the settle intent with a newly funded leg.
func TestReanchorNotWorthIt(t *testing.T) {
	t.Parallel()
	r, w := reRig(t)
	r.pcfg.Policy.RollMarginSat = 99_000
	r.start()
	var n uint64
	r.run(&n, func() bool { return len(r.payee().Info().Settlements) >= 1 })
	if got := reasons(r.payee().Info()); got[0] != "leg_roll" || w.count() != 2 {
		t.Fatalf("settlements %v, wallet asked %d times", got, w.count())
	}
	if strings.Contains(strings.Join(reasons(r.payer.Info()), " "), "reanchor") {
		t.Fatal("a re-anchor was made")
	}
}
