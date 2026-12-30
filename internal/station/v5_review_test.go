package station

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestLooserLimits: a version 5 contract's party limit is looser than the
// station's own when its safety_blocks or min_refund_blocks is lower, or
// its refusal_budget, freshness_sec, header_stale_sec, dispute_after_flags
// or reanchor_cap_bp is higher; a limit with no local setting is held to
// the recommended value. Stricter or equal limits pass, and versions 3 and
// 4 are never held to it.
func TestLooserLimits(t *testing.T) {
	t.Parallel()
	c := summary.ExampleContractV4("limits", contract.SchemaUsageV1, []string{subject}, []string{contract.DirEgress})
	c.Version = contract.Version5
	contract.SetDefaultPartyLimits(c)
	rec := contract.RecommendedPartyLimits(c.Settlement.ConfirmationDepth)
	if got := looserLimits(Policy{}, 0, c); len(got) != 0 {
		t.Fatalf("the recommended limits against no local setting: %v", got)
	}
	own := Policy{SafetyBlocks: 2, MinRefundBlocks: 20, BanBudget: 2, ReanchorCapPct: 5}
	for _, tc := range []struct {
		name  string
		set   func(l *contract.PartyLimits)
		own   Policy
		fresh time.Duration
		want  string
	}{
		{"safety below own", func(l *contract.PartyLimits) { l.SafetyBlocks = 1 }, own, 0, "safety_blocks 1"},
		{"min refund below own", func(l *contract.PartyLimits) { l.SafetyBlocks, l.MinRefundBlocks = 2, 19 }, own, 0, "min_refund_blocks 19"},
		{"refusal budget above own", func(l *contract.PartyLimits) { l.RefusalBudget = 3 }, own, 0, "refusal_budget 3"},
		{"cap above own", func(l *contract.PartyLimits) { l.ReanchorCapBp = 501 }, own, 0, "reanchor_cap_bp 501"},
		{"cap above recommended", func(l *contract.PartyLimits) { l.ReanchorCapBp = 1_001 }, Policy{}, 0, "reanchor_cap_bp 1001"},
		{"freshness above own", func(l *contract.PartyLimits) { l.FreshnessSec = 61 }, Policy{}, time.Minute, "freshness_sec 61"},
		{"freshness above recommended", func(l *contract.PartyLimits) { l.FreshnessSec = 301 }, Policy{}, 0, "freshness_sec 301"},
		{"header stale above recommended", func(l *contract.PartyLimits) { l.HeaderStaleSec = 10_801 }, Policy{}, 0, "header_stale_sec 10801"},
		{"dispute after above recommended", func(l *contract.PartyLimits) { l.DisputeAfterFlags = 4 }, Policy{}, 0, "dispute_after_flags 4"},
		{"min refund below recommended", func(l *contract.PartyLimits) { l.MinRefundBlocks = rec.MinRefundBlocks - 1 }, Policy{}, 0, "min_refund_blocks"},
	} {
		l := rec
		if tc.own.SafetyBlocks != 0 {
			l.SafetyBlocks, l.MinRefundBlocks, l.RefusalBudget, l.ReanchorCapBp = 2, 20, 2, 500
		}
		tc.set(&l)
		cc := *c
		contract.SetPartyLimits(&cc, l)
		got := looserLimits(tc.own, tc.fresh, &cc)
		if len(got) != 1 || !strings.HasPrefix(got[0], tc.want) {
			t.Errorf("%s: %v, want %q", tc.name, got, tc.want)
		}
	}
	strict := contract.PartyLimits{SafetyBlocks: 3, MinRefundBlocks: 30, ReanchorCapBp: 0, RefusalBudget: 1, FreshnessSec: 30, DisputeAfterFlags: 1, HeaderStaleSec: 7_200}
	cc := *c
	contract.SetPartyLimits(&cc, strict)
	if got := looserLimits(own, time.Minute, &cc); len(got) != 0 {
		t.Fatalf("stricter limits: %v", got)
	}
	v4 := summary.ExampleContractV4("limits v4", contract.SchemaUsageV1, []string{subject}, []string{contract.DirEgress})
	if got := looserLimits(Policy{SafetyBlocks: 100}, time.Second, v4); got != nil {
		t.Fatalf("version 4: %v", got)
	}
}

// TestVersion5PayeeRefusesLooserLimits: a payee refuses a version 5
// contract whose party limits are looser than its own settings, with
// party_limits_not_acceptable; with stricter ones it accepts, and the
// contract's govern (TestVersion5Channel).
func TestVersion5PayeeRefusesLooserLimits(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.qcfg.Policy.SafetyBlocks = 3 // the contract's 2 is looser
	r.start()
	if pi := r.payer.Info(); pi.Status != StatusRejected || rejectReason(r.payer) != RefusePartyLimits || len(r.sv.Stations()) != 0 {
		t.Fatalf("a contract with fewer safety blocks than the payee's own: %+v, %d stations", pi, len(r.sv.Stations()))
	}

	r = v5Rig(t, true, true)
	r.qcfg.Freshness = time.Minute // the contract's 120 s is looser
	r.start()
	if pi := r.payer.Info(); pi.Status != StatusRejected || rejectReason(r.payer) != RefusePartyLimits {
		t.Fatalf("a contract with a wider freshness window than the payee's own: %+v", pi)
	}
}

func rejectReason(st *Station) string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.snap.RejectReason
}

// TestVersion5PayerRefusesLooserCounter: a payer takes no counter-proposal
// that loosens a party limit past both its own setting and its own
// proposal, whatever its counter policy says; a counter that tightens one
// it takes, and one it proposed itself above its own setting it keeps.
func TestVersion5PayerRefusesLooserCounter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		budget uint64
		want   string
	}{
		{"looser", 7, StatusRejected},
		{"stricter", 4, StatusAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := v5Rig(t, true, true)
			// The payer's own budget is 5, as it proposes; the cap it
			// proposes (2,500 bp) is above its own default, and a counter
			// that keeps it is no looser than its proposal.
			r.pcfg.Policy.BanBudget = 5
			r.pcfg.Policy.AcceptCounter = func(_, _ *contract.Contract) bool { return true }
			budget := tc.budget
			r.qcfg.Policy.AcceptContract = func(c *contract.Contract) (string, *contract.Contract) {
				if l, _ := contract.PartyLimitsOf(c); l.RefusalBudget == budget {
					return "", nil
				}
				counter := *c
				l, _ := contract.PartyLimitsOf(c)
				l.RefusalBudget = budget
				contract.SetPartyLimits(&counter, l)
				return "want_other_limits", &counter
			}
			r.start()
			if got := r.payer.Info().Status; got != tc.want {
				t.Fatalf("status %s, want %s: %v", got, tc.want, r.payer.Events())
			}
			if tc.want == StatusRejected && !sawEvent(r.payer, "contract", "counter-proposal refused: "+RefusePartyLimits+": refusal_budget 7") {
				t.Fatalf("no refusal naming the limit: %v", r.payer.Events())
			}
		})
	}
}

// TestHostRefusesLooserLimits: a host's payee server holds a net-settle
// proposal to the same rule: looser than its own settings is refused
// before any other admission check; stricter passes on to them.
func TestHostRefusesLooserLimits(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	s.x.h.Server().cfg.Policy.SafetyBlocks = 3
	d := keys.LabDeriver("star p1")
	for _, tc := range []struct {
		name   string
		safety uint64
		want   string
	}{
		{"looser", 1, RefusePartyLimits},
		{"stricter", 4, RefuseNeighborHasOpen}, // past the limits, p1 already has an open net channel
	} {
		c := summary.ExampleContractV4("host limits "+tc.name, contract.SchemaFlow5V1, []string{"link-limits-" + tc.name}, []string{contract.DirEgress})
		c.Version = contract.Version5
		c.Arrangement.Discipline = contract.DisciplineNetSettle
		l := contract.RecommendedPartyLimits(c.Settlement.ConfirmationDepth)
		l.SafetyBlocks, l.MinRefundBlocks = tc.safety, max(l.MinRefundBlocks, c.Settlement.ConfirmationDepth+tc.safety+2)
		contract.SetPartyLimits(c, l)
		c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(d.IdentityKey()), Role: "station"}
		c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(s.x.d.IdentityKey()), Role: "station"}
		if _, got, why := s.propose(s.x.h, d, c, nil); got != StatusRejected || why != tc.want {
			t.Fatalf("%s: %s %q, want rejected %q", tc.name, got, why, tc.want)
		}
	}
}

// TestVersion5RestoreWithoutTerms: a live version 5 channel restores when
// its terms directory is gone, and when the payer's refund window was
// lowered under the contract's min_refund_blocks: each is said as a
// warning, and the channel runs on.
func TestVersion5RestoreWithoutTerms(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.start()
	r.period(1, 2_000_000, 9_990)
	r.pcfg.Terms, r.qcfg.Terms = nil, nil
	r.pcfg.Policy.RefundBlocks = 9 // under min_refund_blocks 10
	r.restart()
	q := r.payee()
	for _, st := range []*Station{r.payer, q} {
		if !sawEvent(st, "terms_not_held", "warning") {
			t.Fatalf("%s: no warning: %v", st.role, st.Events())
		}
	}
	if !sawEvent(r.payer, "party_limits", "min_refund_blocks 10") {
		t.Fatalf("payer: no refund window warning: %v", r.payer.Events())
	}
	r.period(2, 2_000_000, 9_990)
	if pi, qi := r.payer.Info(), q.Info(); pi.Reconciled != 2 || qi.Reconciled != 2 {
		t.Fatalf("after restore: payer %+v payee %+v", pi, qi)
	}
}

// TestSetContractChangesNothingWhenRefused: a contract setContract refuses
// leaves the party limits in force as they were.
func TestSetContractChangesNothingWhenRefused(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.start()
	p := r.payer
	p.mu.Lock()
	defer p.mu.Unlock()
	before, cap, fresh, hdr := p.cfg.Policy, *p.capBp, p.fresh, p.headerStale
	c := *p.c
	contract.SetPartyLimits(&c, contract.PartyLimits{SafetyBlocks: 5, MinRefundBlocks: 40, ReanchorCapBp: 10, RefusalBudget: 1, FreshnessSec: 30, DisputeAfterFlags: 1, HeaderStaleSec: 9_000})
	p.cfg.Policy.SettleDelay = c.Period() // refused: not under the period
	err := p.setContract(&c)
	p.cfg.Policy.SettleDelay = before.SettleDelay
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("setContract: %v", err)
	}
	if pol := p.cfg.Policy; pol.SafetyBlocks != before.SafetyBlocks || pol.MinRefundBlocks != before.MinRefundBlocks || pol.BanBudget != before.BanBudget || pol.ReanchorCapPct != before.ReanchorCapPct || *p.capBp != cap || p.fresh != fresh || p.headerStale != hdr || p.c == &c {
		t.Fatalf("a refused contract changed the limits: %+v cap %d fresh %s header %s", p.cfg.Policy, *p.capBp, p.fresh, p.headerStale)
	}
}

// TestLoadTermsFollowsLinks: a symbolic link to a document in the terms
// directory counts as the document.
func TestLoadTermsFollowsLinks(t *testing.T) {
	t.Parallel()
	src, dir := t.TempDir(), t.TempDir()
	if err := os.WriteFile(src+"/agreement.txt", []byte(v5Doc), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(src+"/agreement.txt", dir+"/agreement.txt"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(src+"/missing.txt", dir+"/dangling.txt"); err != nil {
		t.Fatal(err)
	}
	ts, err := LoadTerms(dir)
	if err != nil || len(ts) != 1 {
		t.Fatalf("terms %v: %v", ts, err)
	}
}

// TestPreVersion5StateLoads: a state file written before version 5 (no
// accept_signed) restores.
func TestPreVersion5StateLoads(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.link.Close()
	r.sv.Close()
	b, err := os.ReadFile(r.pcfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	var f map[string]json.RawMessage
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	var snap map[string]json.RawMessage
	if err := json.Unmarshal(f["snap"], &snap); err != nil {
		t.Fatal(err)
	}
	if _, ok := snap["accept_signed"]; !ok {
		t.Fatal("the file has no accept_signed to take out")
	}
	delete(snap, "accept_signed")
	if f["snap"], err = json.Marshal(snap); err != nil {
		t.Fatal(err)
	}
	if b, err = json.Marshal(f); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.pcfg.StatePath, b, 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := Restore(r.ctx, r.pcfg)
	if err != nil {
		t.Fatalf("restore without accept_signed: %v", err)
	}
	if in := p.Info(); in.Status != StatusAccepted || in.Reconciled != 1 {
		t.Fatalf("restored: %+v", in)
	}
}

// TestReanchorRefusedNotMatching: a payer ignores a REANCHOR_REFUSED that
// does not name its proposal on file (another leg or seq), or that comes
// once the payee has signed it.
func TestReanchorRefusedNotMatching(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.start()
	p := r.payer
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, tc := range []struct {
		name     string
		state    string
		leg, seq uint32
	}{
		{"another leg", reProposed, 2, 5},
		{"another seq", reProposed, 1, 6},
		{"after signed", reSigned, 1, 5},
	} {
		re := &reanchorRec{Leg: 1, Seq: 5, State: tc.state, At: fmtTime(r.clock.Now())}
		p.snap.Reanchor = re
		b, err := (&channel.ReanchorRefused{Leg: tc.leg, Seq: tc.seq, Reason: channel.ReasonReanchorAboveCap}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		p.onReanchorRefusedLocked(r.ctx, b)
		if p.snap.Reanchor != re || p.snap.ReanchorGivenUp != 0 {
			t.Fatalf("%s: the refusal was taken: %+v given up %d", tc.name, p.snap.Reanchor, p.snap.ReanchorGivenUp)
		}
	}
	p.snap.Reanchor = nil
}

// TestReanchorRefusedOnlyVersion5: under versions 3 and 4 the payee sends
// no REANCHOR_REFUSED: there is no contract cap, and a payer past its own
// cap is signed for.
func TestReanchorRefusedOnlyVersion5(t *testing.T) {
	t.Parallel()
	for _, v4 := range []bool{false, true} {
		r := newRig(t, func(c *contract.Contract) {
			if v4 {
				c.Version, c.Enforcement.StaleWindows = contract.Version4, 1
			}
		})
		r.pcfg.Policy.Reanchor, r.pcfg.Policy.ReanchorCapPct = true, 100
		r.start()
		var n uint64
		r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 1 })
		if got := reasons(r.payee().Info()); len(got) == 0 || got[0] != "reanchor" {
			t.Fatalf("version 4 %v: settlements %v", v4, got)
		}
		for _, st := range []*Station{r.payer, r.payee()} {
			if sawEvent(st, "reanchor_refused", "") {
				t.Fatalf("version 4 %v: %s saw a refusal: %v", v4, st.role, st.Events())
			}
		}
	}
}

// TestVersion5PayerRefusesCounterPastRefundWindow: a counter that raises
// min_refund_blocks above the payer's refund window is refused, whatever
// the payer's counter policy says.
func TestVersion5PayerRefusesCounterPastRefundWindow(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	r.pcfg.Policy.AcceptCounter = func(_, _ *contract.Contract) bool { return true }
	const raised = 50_000
	r.qcfg.Policy.AcceptContract = func(c *contract.Contract) (string, *contract.Contract) {
		l, _ := contract.PartyLimitsOf(c)
		if l.MinRefundBlocks == raised {
			return "", nil
		}
		counter := *c
		l.MinRefundBlocks = raised
		contract.SetPartyLimits(&counter, l)
		return "want_other_limits", &counter
	}
	r.start()
	if got := r.payer.Info().Status; got != StatusRejected {
		t.Fatalf("status %s, want %s: %v", got, StatusRejected, r.payer.Events())
	}
	if !sawEvent(r.payer, "contract", "min_refund_blocks") {
		t.Fatalf("no refusal naming the refund window: %v", r.payer.Events())
	}
}

// TestVersion5RestoreUnansweredProposal: a payer whose proposal is not yet
// accepted sends it again after a restart, so it must still hold the
// agreement documents: the restore is refused without them.
func TestVersion5RestoreUnansweredProposal(t *testing.T) {
	t.Parallel()
	r := v5Rig(t, true, true)
	p, err := NewPayer(r.pcfg)
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	err = p.saveLocked()
	p.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Restore(r.ctx, r.pcfg); err != nil {
		t.Fatalf("restore with the documents held: %v", err)
	}
	cfg := r.pcfg
	cfg.Terms = nil
	if _, err := Restore(r.ctx, cfg); !errors.Is(err, ErrTermsNotHeld) {
		t.Fatalf("restore of an unanswered proposal without its documents: %v", err)
	}
}

// TestHeaderWatch: the last header time known stays the measure until the
// new tip's is read; a source with no header times falls back to tip
// movement; a header dated ahead of the clock does not delay the measure.
func TestHeaderWatch(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	limit := 2 * time.Hour
	var w headerWatch
	w.observe(10, t0)
	w.setTime(10, t0.Add(-3*time.Hour), true, true)
	if w.staleSince(limit, t0).IsZero() {
		t.Fatal("an old header is not stale")
	}
	// The tip moves and its header time cannot be read: still stale.
	w.observe(11, t0)
	if !w.wantTime(11) {
		t.Fatal("the new tip's time is not wanted")
	}
	w.setTime(11, time.Time{}, false, false)
	if w.staleSince(limit, t0).IsZero() {
		t.Fatal("a failed header time read made a stale source fresh")
	}
	// A commitment-path observe with no time read changes nothing either.
	w.observe(12, t0)
	if w.staleSince(limit, t0).IsZero() {
		t.Fatal("a bare observe made a stale source fresh")
	}
	// The new tip's time is read and recent: fresh.
	w.setTime(12, t0, true, true)
	if got := w.staleSince(limit, t0); !got.IsZero() {
		t.Fatalf("a recent header: stale since %s", got)
	}
	// The source says it gives no header times: tip movement measures.
	w.observe(13, t0)
	w.setTime(13, time.Time{}, false, true)
	if got := w.staleSince(limit, t0.Add(limit)); !got.Equal(t0.Add(limit)) {
		t.Fatalf("no header times: stale since %s", got)
	}
	// A header dated ahead of the clock counts from when the tip moved.
	w.observe(14, t0)
	w.setTime(14, t0.Add(5*time.Hour), true, true)
	if got := w.staleSince(limit, t0.Add(limit)); !got.Equal(t0.Add(limit)) {
		t.Fatalf("a header ahead of the clock: stale since %s", got)
	}
}

// TestCounterChangingSettlementNeedsPolicy: a counter that changes only a
// settlement term or a date is refused by a payer with no counter policy,
// and by the schedule counter policy, in every contract version.
func TestCounterChangingSettlementNeedsPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		policy func(p, c *contract.Contract) bool
		change func(c *contract.Contract)
	}{
		{"depth, no policy", nil, func(c *contract.Contract) { c.Settlement.ConfirmationDepth++ }},
		{"expiry, no policy", nil, func(c *contract.Contract) {
			at, _ := canon.ParseTime(c.ExpiresAt)
			c.ExpiresAt = canon.FormatTime(at.Add(time.Hour))
		}},
		{"depth, schedule policy", func(p, c *contract.Contract) bool {
			return AcceptScheduleCounter(p.Pricing.RateScheduleRef)(p, c)
		}, func(c *contract.Contract) { c.Settlement.ConfirmationDepth++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, nil)
			r.pcfg.Policy.AcceptCounter = tc.policy
			var first *contract.Contract
			r.qcfg.Policy.AcceptContract = func(c *contract.Contract) (string, *contract.Contract) {
				if first != nil {
					return "", nil
				}
				first = c
				counter := *c
				tc.change(&counter)
				return "want_other_terms", &counter
			}
			r.start()
			if got := r.payer.Info().Status; got != StatusRejected {
				t.Fatalf("status %s, want %s: %v", got, StatusRejected, r.payer.Events())
			}
		})
	}
}
