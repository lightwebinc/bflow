package station

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
)

// v5Doc is an agreement document of the tests: 16 random-looking bytes of
// its own, as one not meant to be public carries.
const v5Doc = "Example agreement between the test payer and the test payee.\nnonce 5f0c2a9e41d7b3a8c6e2f1d0b9a87654\n"

// v5Limits are the party limits of the tests' version 5 contracts: every
// one differs from the stations' own defaults, so a test sees which
// governs.
var v5Limits = contract.PartyLimits{
	SafetyBlocks: 2, MinRefundBlocks: 10, ReanchorCapBp: 2_500, RefusalBudget: 5,
	FreshnessSec: 120, DisputeAfterFlags: 2, HeaderStaleSec: 7_200,
}

// v5Rig is a rig on a version 5 contract naming v5Doc, with both stations
// holding it (unless hold is false for one side).
func v5Rig(t *testing.T, payerHolds, payeeHolds bool) *rig {
	t.Helper()
	ref := sha256.Sum256([]byte(v5Doc))
	r := newRig(t, func(c *contract.Contract) {
		c.Version = contract.Version5
		c.Enforcement.StaleWindows = 1
		contract.SetPartyLimits(c, v5Limits)
		c.Terms = &[]contract.Term{{Kind: "agreement", Ref: hex.EncodeToString(ref[:])}}
	})
	held := t.TempDir()
	if err := os.WriteFile(filepath.Join(held, "agreement.txt"), []byte(v5Doc), 0o600); err != nil {
		t.Fatal(err)
	}
	have, err := LoadTerms(held)
	if err != nil || len(have) != 1 {
		t.Fatalf("terms %v: %v", have, err)
	}
	if payerHolds {
		r.pcfg.Terms = have
	}
	if payeeHolds {
		r.qcfg.Terms = have
	}
	// Local settings a version 5 contract overrides: each is looser than
	// the contract's or equal to it, so the payee accepts it.
	r.qcfg.Policy.BanBudget, r.qcfg.Policy.SafetyBlocks, r.qcfg.Policy.ReanchorCapPct = 9, 1, 25
	return r
}

func sawEvent(st *Station, kind, text string) bool {
	for _, e := range st.Events() {
		if e.Kind == kind && strings.Contains(e.Detail, text) {
			return true
		}
	}
	return false
}

// TestVersion5Channel: a version 5 channel runs end to end through both
// stations under the contract's party limits, not the stations' own: the
// payee counter-signs only refunds min_refund_blocks out, refuses
// commitments safety_blocks before the refund, counts refusal_budget
// refusals, raises a dispute after dispute_after_flags flagged periods,
// and checks envelopes under freshness_sec from CHANNEL_OPEN on. It
// resumes from its state files and closes.
func TestVersion5Channel(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.start()
	pi := r.payer.Info()
	if pi.Status != StatusAccepted || pi.ActiveLeg != 1 {
		t.Fatalf("opening: %+v", pi)
	}
	q := r.payee()
	for _, st := range []*Station{r.payer, q} {
		st.mu.Lock()
		p := st.cfg.Policy
		ok := p.SafetyBlocks == 2 && p.MinRefundBlocks == 10 && p.BanBudget == 5 && st.capBp != nil && *st.capBp == 2_500 &&
			st.fresh == 120*time.Second && st.disputeAfter == 2 && st.headerStale == 2*time.Hour &&
			st.freshnessFor(contract.TypePropose) == 0 && st.freshnessFor(channel.TypeCommitment) == 120*time.Second
		st.mu.Unlock()
		if !ok {
			t.Fatalf("%s: policy %+v, cap %v, freshness %s, dispute after %d, header stale %s", st.role, p, st.capBp, st.fresh, st.disputeAfter, st.headerStale)
		}
	}
	for _, st := range []*Station{r.payer, q} {
		st.mu.Lock()
		kept := string(st.snap.AcceptSigned)
		st.mu.Unlock()
		if !strings.Contains(kept, `"type":"CONTRACT_ACCEPT"`) || !strings.Contains(kept, `"sig":`) {
			t.Fatalf("%s keeps no signed CONTRACT_ACCEPT: %q", st.role, kept)
		}
	}
	if q.payee.MinRefundBlocks() != 10 {
		t.Fatalf("payee core min refund blocks %d", q.payee.MinRefundBlocks())
	}
	if !sawEvent(q, "party_limits", "ban budget 9 (the contract's 5)") {
		t.Fatalf("the payee did not say its own ban budget is ignored: %+v", q.Events())
	}
	// Two periods the payer counts 10 percent low: flagged twice, and the
	// contract's dispute_after_flags (2, not the default 3) raises a dispute.
	for n := uint64(1); n <= 2; n++ {
		r.period(n, 2_000_000, 9_000)
	}
	pi, qi := r.payer.Info(), q.Info()
	if qi.Flagged != 2 || qi.Disputes != 1 || pi.Disputes != 1 {
		t.Fatalf("after two flagged periods: payer %+v payee %+v", pi, qi)
	}
	for n := uint64(3); n <= 4; n++ {
		r.period(n, 2_000_000, 9_990)
	}
	pi, qi = r.payer.Info(), q.Info()
	if pi.Reconciled != 4 || qi.Reconciled != 4 || pi.BestCum != qi.BestCum || qi.Gate.Action != enforce.ActionFunded {
		t.Fatalf("after 4 periods: payer %+v payee %+v", pi, qi)
	}
	r.restart()
	r.period(5, 2_000_000, 9_990)
	// The low count is flagged until the cumulatives meet: five flagged
	// periods, a dispute every two.
	if got := r.payer.Info(); got.Reconciled != 5 || got.Flagged != 5 || got.Disputes != 2 {
		t.Fatalf("after resume: %+v", got)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	if !r.payer.Info().Closed || !r.payee().Info().Closed {
		t.Fatal("not closed")
	}
}

// TestVersion5TermsNotHeld: a station that does not hold an agreement
// document the contract names neither proposes nor accepts it.
func TestVersion5TermsNotHeld(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, false, true)
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrTermsNotHeld) {
		t.Fatalf("a payer without the document: %v", err)
	}

	r = v5Rig(t, true, false)
	r.start()
	if pi := r.payer.Info(); pi.Status != StatusRejected || len(r.sv.Stations()) != 0 {
		t.Fatalf("a payee without the document: %+v, %d stations", pi, len(r.sv.Stations()))
	}
	if !sawEvent(r.payer, "contract", "terms_not_held") {
		t.Fatalf("no terms_not_held rejection: %+v", r.payer.Events())
	}
}

// TestVersion5RefundBlocksBelowContract: a payer whose own refund window is
// below the contract's min_refund_blocks could never open a leg the payee
// takes, and is refused at start.
func TestVersion5RefundBlocksBelowContract(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.pcfg.Policy.RefundBlocks = 9
	if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("refund blocks 9 under min_refund_blocks 10: %v", err)
	}
}

// TestVersion5ReanchorRefused: a payer that proposes a re-anchor above the
// contract's reanchor_cap_bp (here one that ignores the cap) is answered
// REANCHOR_REFUSED, reason reanchor_above_cap, and the payee signs
// nothing; the payer settles the leg by funding the next one with new coin
// at once.
func TestVersion5ReanchorRefused(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.pcfg.Policy.Reanchor = true
	w := &countWallet{Wallet: r.pcfg.Wallet}
	r.pcfg.Wallet = w
	r.start()
	all := uint64(10_000)
	r.payer.mu.Lock()
	r.payer.capBp = &all // a payer that does not keep to the contract's cap
	r.payer.mu.Unlock()
	var n uint64
	r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 1 })
	pi, qi := r.payer.Info(), r.payee().Info()
	if !sawEvent(r.payee(), "reanchor_refused", "above the cap") || !sawEvent(r.payer, "reanchor_refused", channel.ReasonReanchorAboveCap) {
		t.Fatalf("no refusal: payer %+v payee %+v", r.payer.Events(), r.payee().Events())
	}
	if got := reasons(qi); len(got) == 0 || got[0] == "reanchor" || pi.Legs[1].ReanchorOf != 0 || w.count() != 2 {
		t.Fatalf("settlements %v, leg 2 %+v, wallet asked %d times", got, pi.Legs[1], w.count())
	}
	if sawEvent(r.payer, "reanchor_abandoned", "no answer") {
		t.Fatal("the payer waited out the refusal instead of taking it")
	}
}

// TestVersion5ReanchorWithinCap: under the cap the payer keeps to, a
// version 5 channel re-anchors as before; its wait for the payee is at
// most one credit window.
func TestVersion5ReanchorWithinCap(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.pcfg.Policy.Reanchor, r.pcfg.Policy.ReanchorWait = true, time.Hour
	r.start()
	r.payer.mu.Lock()
	wait := r.payer.reanchorWaitLocked()
	r.payer.mu.Unlock()
	if wait != time.Minute {
		t.Fatalf("re-anchor wait %s, want one credit window", wait)
	}
}

// TestVersion5HeaderStale: under a version 5 contract a payee whose header
// tip has not moved for header_stale_sec holds every control input stale,
// and throttles a funded channel once the stale hold has passed from the
// moment that began; a tip that moves again lifts it.
func TestVersion5HeaderStale(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.start()
	r.period(1, 2_000_000, 9_990)
	q := r.payee()
	if g := q.Info().Gate; g.Action != enforce.ActionFunded || g.Stale {
		t.Fatalf("before: %+v", g)
	}
	q.mu.Lock()
	moved := q.hdr.movedAt
	q.headerStale = time.Minute // shortened for the test: the hold is one credit window, 60 s
	q.mu.Unlock()
	r.clock.Set(moved.Add(90 * time.Second))
	r.sv.Step(r.ctx)
	if g := q.Info().Gate; !g.Stale || g.Action != enforce.ActionFunded {
		t.Fatalf("headers stale 30 s, inside the hold: %+v", g)
	}
	r.clock.Set(moved.Add(3 * time.Minute))
	r.sv.Step(r.ctx)
	if g := q.Info().Gate; !g.Stale || g.Action != enforce.ActionThrottled || g.Reason != enforce.ReasonControlStale {
		t.Fatalf("headers stale past the hold: %+v", g)
	}
	if _, err := r.chain.Mine(); err != nil {
		t.Fatal(err)
	}
	r.sv.Step(r.ctx)
	if g := q.Info().Gate; g.Stale {
		t.Fatalf("the tip moved: %+v", g)
	}
}

// TestHeaderStaleOnlyVersion5: under versions 3 and 4 no header limit
// applies (the station's own setting, none).
func TestHeaderStaleOnlyVersion5(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	q := r.payee()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.headerStale != 0 || q.capBp != nil || q.fresh != 0 || q.disputeAfter != 0 || q.cfg.Policy.BanBudget != 0 {
		t.Fatalf("version 3: header stale %s, cap %v, freshness %s, dispute after %d, ban budget %d", q.headerStale, q.capBp, q.fresh, q.disputeAfter, q.cfg.Policy.BanBudget)
	}
}

// TestLinkHalvesOneVersion: the two halves of a sovereign link carry one
// contract version, and under version 5 one set of party limits.
func TestLinkHalvesOneVersion(t *testing.T) {
	t.Parallel()
	a := v5Rig(t, true, true).c
	b := *a
	b.Version = contract.Version4
	b.Terms = nil
	contract.SetPartyLimits(&b, contract.PartyLimits{})
	b.Terms, b.Settlement.ReanchorCapBp = nil, nil
	if why := periodTermsDiffer(a, &b); why != "version" {
		t.Fatalf("version 5 and 4 halves: %q", why)
	}
	c := *a
	contract.SetPartyLimits(&c, contract.PartyLimits{SafetyBlocks: 3, MinRefundBlocks: 10, ReanchorCapBp: 2_500, RefusalBudget: 5, FreshnessSec: 120, DisputeAfterFlags: 2, HeaderStaleSec: 7_200})
	if why := periodTermsDiffer(a, &c); why != "the party limits" {
		t.Fatalf("version 5 halves with other limits: %q", why)
	}
	if why := periodTermsDiffer(a, a); why != "" {
		t.Fatalf("the same terms: %q", why)
	}
}

// TestDisputeWindow: a period's dispute window opens when the first
// settlement that pays for it or a later period is on file at depth
// (DepthAt; a payer's record from before it, Verified, at At), else at
// expires_at; a settlement not at depth opens none; a dispute is recorded only until dispute_window_sec after
// that, and records are kept until every period's window has passed.
func TestDisputeWindow(t *testing.T) {
	t.Parallel()
	r := newRig(t, func(c *contract.Contract) { c.Enforcement.DisputeWindowSec = 600 })
	r.start()
	q := r.payee()
	q.mu.Lock()
	defer q.mu.Unlock()
	now := r.clock.Now()
	if at, opened := q.disputeWindowLocked(3, now); opened || !at.Equal(q.c.End()) {
		t.Fatalf("no settlement: window at %s, opened %v", at, opened)
	}
	q.snap.Settlements = append(q.snap.Settlements,
		Settlement{Period: 2, At: fmtTime(now.Add(-2 * time.Hour)), DepthAt: fmtTime(now.Add(-time.Hour)), Verified: true},
		Settlement{Period: 3, At: fmtTime(now.Add(-time.Hour))}, // broadcast, not at depth: no window
		Settlement{Period: 5, At: fmtTime(now.Add(-5 * time.Minute)), Verified: true})
	if q.disputeOpenLocked(2, now) || q.disputeOpenLocked(1, now) {
		t.Fatal("periods 1 and 2: their window opened an hour ago and has passed")
	}
	if !q.disputeOpenLocked(3, now) || !q.disputeOpenLocked(6, now) {
		t.Fatal("periods 3 and 6: open")
	}
	if q.keepDisputeLocked(2, []byte(`{}`)) || len(q.snap.Disputes) != 0 {
		t.Fatal("a dispute of a period past its window was recorded")
	}
	for i := 0; i < maxDisputesKept+4; i++ {
		if !q.keepDisputeLocked(4, []byte(`{}`)) {
			t.Fatal("a dispute inside its window was not recorded")
		}
	}
	if len(q.snap.Disputes) != maxDisputesKept+4 {
		t.Fatalf("%d records kept while windows are open", len(q.snap.Disputes))
	}
	q.snap.Closed = true
	q.pruneDisputesLocked(q.c.End().Add(time.Hour))
	if len(q.snap.Disputes) != maxDisputesKept {
		t.Fatalf("%d records kept once every window has passed", len(q.snap.Disputes))
	}
}
