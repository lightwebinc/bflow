package station

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/channel"
)

// Version 5 contracts (docs/protocol.md "Contract"): the agreement
// documents a station must hold, and the seven party limits that the
// contract fixes for both parties in place of each station's own settings.

// ErrTermsNotHeld refuses a version 5 contract that names an agreement
// document the station does not hold: proposing or accepting it is assent
// to each document it names.
var ErrTermsNotHeld = errors.New("station: agreement document not held")

// MaxTermBytes bounds one agreement document read by LoadTerms.
const MaxTermBytes = 64 << 20

// TermStore is the agreement documents a station holds: the SHA-256 of
// each document's bytes (lowercase hex) to the file it was read from.
type TermStore map[string]string

// LoadTerms reads every regular file in dir (not its subdirectories; a
// symbolic link to a regular file counts as one) and returns them by the
// SHA-256 of their bytes. A file's name does not
// matter; its bytes do. "" holds none.
func LoadTerms(dir string) (TermStore, error) {
	ts := TermStore{}
	if dir == "" {
		return ts, nil
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("%w: terms directory: %v", ErrConfig, err)
	}
	for _, de := range ents {
		path := filepath.Join(dir, de.Name())
		// A link is followed: os.Stat, not the entry's own type.
		if fi, err := os.Stat(path); err != nil || !fi.Mode().IsRegular() {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("%w: terms: %v", ErrConfig, err)
		}
		h := sha256.New()
		n, err := io.Copy(h, io.LimitReader(f, MaxTermBytes+1))
		_ = f.Close()
		if err != nil {
			return nil, fmt.Errorf("%w: terms: %s: %v", ErrConfig, path, err)
		}
		if n > MaxTermBytes {
			return nil, fmt.Errorf("%w: terms: %s is above %d bytes", ErrConfig, path, MaxTermBytes)
		}
		ts[hex.EncodeToString(h.Sum(nil))] = path
	}
	return ts, nil
}

// Missing returns the agreement documents c names that ts does not hold,
// as "kind ref".
func (ts TermStore) Missing(c *contract.Contract) []string {
	var miss []string
	for _, t := range contract.TermsOf(c) {
		if _, ok := ts[t.Ref]; !ok {
			miss = append(miss, t.Kind+" "+t.Ref)
		}
	}
	return miss
}

// ErrPartyLimits refuses a version 5 contract whose party limits are looser
// than the station's own (CONTRACT_REJECT reason RefusePartyLimits).
var ErrPartyLimits = errors.New("station: party limits not acceptable")

// RefusePartyLimits is CONTRACT_REJECT's reason for a version 5 contract
// whose party limits are looser than the payee's own.
const RefusePartyLimits = "party_limits_not_acceptable"

// checkTerms refuses a contract naming a document the station does not
// hold (ErrTermsNotHeld).
func (cfg *Config) checkTerms(c *contract.Contract) error {
	if miss := cfg.Terms.Missing(c); len(miss) > 0 {
		return fmt.Errorf("%w: the contract names %s; put each document in the terms directory (its file's SHA-256 is its ref) before proposing or accepting", ErrTermsNotHeld, strings.Join(miss, ", "))
	}
	return nil
}

// checkRefundBlocks refuses a version 5 contract to a payer whose refund
// window (refundBlocks, Policy.RefundBlocks with its default) is below the
// contract's min_refund_blocks: the payee would refuse every leg it opens.
func checkRefundBlocks(refundBlocks uint32, c *contract.Contract) error {
	if l, v5 := contract.PartyLimitsOf(c); v5 && uint64(refundBlocks) < l.MinRefundBlocks {
		return fmt.Errorf("%w: refund blocks %d are below the contract's min_refund_blocks %d: the payee would refuse every leg", ErrConfig, refundBlocks, l.MinRefundBlocks)
	}
	return nil
}

// ownLimits is the station's own party limits for a contract of
// confirmation depth depth: own is the policy as configured and fresh the
// lane freshness window (Config.Freshness). A limit with no local setting
// is the value the protocol recommends (contract.RecommendedPartyLimits).
func ownLimits(own Policy, fresh time.Duration, depth uint64) (contract.PartyLimits, time.Duration) {
	mine := contract.RecommendedPartyLimits(depth)
	if own.SafetyBlocks != 0 {
		mine.SafetyBlocks = uint64(own.SafetyBlocks)
	}
	mine.MinRefundBlocks = max(6, depth+mine.SafetyBlocks+2)
	if own.MinRefundBlocks != 0 {
		mine.MinRefundBlocks = uint64(own.MinRefundBlocks)
	}
	if own.BanBudget != 0 {
		mine.RefusalBudget = uint64(own.BanBudget)
	}
	if own.ReanchorCapPct != 0 {
		mine.ReanchorCapBp = min(own.ReanchorCapPct, 100) * 100
	}
	myFresh := time.Duration(mine.FreshnessSec) * time.Second
	if fresh > 0 {
		myFresh = fresh
	}
	return mine, myFresh
}

// looserThan lists, by name, each limit of theirs looser than mine's (with
// myFresh for freshness_sec): a lower safety_blocks or min_refund_blocks,
// or a higher refusal_budget, freshness_sec, header_stale_sec,
// dispute_after_flags or reanchor_cap_bp.
func looserThan(theirs, mine contract.PartyLimits, myFresh time.Duration) map[string]string {
	out := map[string]string{}
	say := func(name string, t, m uint64) {
		out[name] = fmt.Sprintf("%s %d (this station's %d)", name, t, m)
	}
	if theirs.SafetyBlocks < mine.SafetyBlocks {
		say("safety_blocks", theirs.SafetyBlocks, mine.SafetyBlocks)
	}
	if theirs.MinRefundBlocks < mine.MinRefundBlocks {
		say("min_refund_blocks", theirs.MinRefundBlocks, mine.MinRefundBlocks)
	}
	if theirs.RefusalBudget > mine.RefusalBudget {
		say("refusal_budget", theirs.RefusalBudget, mine.RefusalBudget)
	}
	if time.Duration(theirs.FreshnessSec)*time.Second > myFresh {
		out["freshness_sec"] = fmt.Sprintf("freshness_sec %d (this station's %s)", theirs.FreshnessSec, myFresh)
	}
	if theirs.HeaderStaleSec > mine.HeaderStaleSec {
		say("header_stale_sec", theirs.HeaderStaleSec, mine.HeaderStaleSec)
	}
	if theirs.DisputeAfterFlags > mine.DisputeAfterFlags {
		say("dispute_after_flags", theirs.DisputeAfterFlags, mine.DisputeAfterFlags)
	}
	if theirs.ReanchorCapBp > mine.ReanchorCapBp {
		say("reanchor_cap_bp", theirs.ReanchorCapBp, mine.ReanchorCapBp)
	}
	return out
}

// sortedValues is m's values in order.
func sortedValues(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

// looserLimits lists the party limits of a version 5 contract c that are
// looser than the station's own (ownLimits). A stricter limit is fine: the
// contract's governs. Nil under versions 3 and 4.
func looserLimits(own Policy, fresh time.Duration, c *contract.Contract) []string {
	l, v5 := contract.PartyLimitsOf(c)
	if !v5 {
		return nil
	}
	mine, myFresh := ownLimits(own, fresh, c.Settlement.ConfirmationDepth)
	if loose := looserThan(l, mine, myFresh); len(loose) > 0 {
		return sortedValues(loose)
	}
	return nil
}

// looserCounter lists the party limits a counter-proposal c loosens: looser
// than the payer's own (ownLimits) and than its own proposal p, which it
// assented to by proposing. Nil under versions 3 and 4.
func looserCounter(own Policy, fresh time.Duration, p, c *contract.Contract) []string {
	l, v5 := contract.PartyLimitsOf(c)
	if !v5 {
		return nil
	}
	mine, myFresh := ownLimits(own, fresh, c.Settlement.ConfirmationDepth)
	loose := looserThan(l, mine, myFresh)
	if pl, ok := contract.PartyLimitsOf(p); ok {
		vsProposal := looserThan(l, pl, time.Duration(pl.FreshnessSec)*time.Second)
		for k := range loose {
			if _, also := vsProposal[k]; !also {
				delete(loose, k)
			}
		}
	}
	if len(loose) > 0 {
		return sortedValues(loose)
	}
	return nil
}

// checkLimits refuses a version 5 contract whose party limits are looser
// than own's (looserLimits) with ErrPartyLimits.
func (cfg *Config) checkLimits(own Policy, c *contract.Contract) error {
	if loose := looserLimits(own, cfg.Freshness, c); len(loose) > 0 {
		return fmt.Errorf("%w: the contract's %s are looser than this station's own", ErrPartyLimits, strings.Join(loose, ", "))
	}
	return nil
}

// assent is what a station checks before it proposes, accepts or takes a
// counter-proposal of c, and on Restore only while a payer's proposal is
// still unanswered (a live channel must load whatever changed since): it holds every agreement document c names; a
// payer's refund window reaches c's min_refund_blocks; and, with limits,
// c's party limits are no looser than the station's own settings
// (cfg.Policy as configured). A payer's own proposal is not held to its
// settings: under version 5 the contract it wrote governs.
func (cfg *Config) assent(c *contract.Contract, role contract.Role, limits bool) error {
	if err := cfg.checkTerms(c); err != nil {
		return err
	}
	if c.NetSettle() && lastPeriod(c) == 0 {
		// Nothing is ever settled on it, and no close notice can name a
		// final period.
		return fmt.Errorf("%w: the net-settle contract ends before its first period does", ErrConfig)
	}
	if role == contract.RolePayer {
		p := cfg.Policy
		p.defaults(c)
		if err := checkRefundBlocks(p.RefundBlocks, c); err != nil {
			return err
		}
	}
	if limits {
		return cfg.checkLimits(cfg.Policy, c)
	}
	return nil
}

// restoreAssentLocked says at Restore what assent would refuse now (a
// document gone from the terms directory, a refund window lowered under the
// contract's min_refund_blocks) and goes on: the channel is live, and the
// contract on file binds both parties whatever changed here since.
func (s *Station) restoreAssentLocked() {
	if err := s.cfg.checkTerms(s.c); err != nil {
		s.logLocked("terms_not_held", "warning: %v; the channel resumes on the contract on file", err)
	}
	if s.role == contract.RolePayer {
		if err := checkRefundBlocks(s.cfg.Policy.RefundBlocks, s.c); err != nil {
			s.logLocked("party_limits", "warning: %v; the channel resumes, and a new leg needs a refund window of at least min_refund_blocks", err)
		}
	}
}

// appliedLimits are the party limits a station runs a contract under
// (limitsFor), set by applyLimitsLocked.
type appliedLimits struct {
	safety, minRefund, ban uint32
	capPct                 uint64
	capBp                  *uint64
	fresh                  time.Duration
	disputeAfter           int
	headerStale            time.Duration
	ignored                []string // local settings a version 5 contract overrides
}

// limitsFor is the party limits the station runs c under: under a version
// 5 contract each is the contract's, and a local setting that differs is
// ignored (said once by applyLimitsLocked); under versions 3 and 4 each is
// the station's own setting, as configured, with its default. It changes
// nothing.
func (s *Station) limitsFor(c *contract.Contract) appliedLimits {
	own := s.own
	l, v5 := contract.PartyLimitsOf(c)
	if !v5 {
		a := appliedLimits{safety: own.SafetyBlocks, minRefund: own.MinRefundBlocks, ban: own.BanBudget, capPct: own.ReanchorCapPct}
		if a.safety == 0 {
			a.safety = 1
		}
		if a.capPct == 0 {
			a.capPct = DefaultReanchorCapPct
		}
		return a
	}
	var ignored []string
	differs := func(name string, mine, theirs uint64) {
		if mine != 0 && mine != theirs {
			ignored = append(ignored, fmt.Sprintf("%s %d (the contract's %d)", name, mine, theirs))
		}
	}
	differs("safety blocks", uint64(own.SafetyBlocks), l.SafetyBlocks)
	differs("min refund blocks", uint64(own.MinRefundBlocks), l.MinRefundBlocks)
	differs("ban budget", uint64(own.BanBudget), l.RefusalBudget)
	if own.ReanchorCapPct != 0 && own.ReanchorCapPct*100 != l.ReanchorCapBp {
		ignored = append(ignored, fmt.Sprintf("re-anchor cap %d%% (the contract's %d bp)", own.ReanchorCapPct, l.ReanchorCapBp))
	}
	if f := s.cfg.Freshness; f > 0 && f != time.Duration(l.FreshnessSec)*time.Second {
		ignored = append(ignored, fmt.Sprintf("freshness %s (the contract's %ds, from CHANNEL_OPEN on)", f, l.FreshnessSec))
	}
	sort.Strings(ignored)
	bp := l.ReanchorCapBp
	return appliedLimits{
		safety: uint32(l.SafetyBlocks), minRefund: uint32(l.MinRefundBlocks), ban: uint32(l.RefusalBudget),
		capPct: s.cfg.Policy.ReanchorCapPct, capBp: &bp, fresh: time.Duration(l.FreshnessSec) * time.Second,
		disputeAfter: int(l.DisputeAfterFlags), headerStale: time.Duration(l.HeaderStaleSec) * time.Second, ignored: ignored,
	}
}

// applyLimitsLocked puts a (limitsFor) in force.
func (s *Station) applyLimitsLocked(a appliedLimits) {
	p := &s.cfg.Policy
	p.SafetyBlocks, p.MinRefundBlocks, p.BanBudget, p.ReanchorCapPct = a.safety, a.minRefund, a.ban, a.capPct
	s.capBp, s.fresh, s.disputeAfter, s.headerStale = a.capBp, a.fresh, a.disputeAfter, a.headerStale
	if len(a.ignored) > 0 {
		s.logLocked("party_limits", "version 5 contract: its party limits govern; local %s ignored", strings.Join(a.ignored, ", "))
	}
}

// freshnessFor is the freshness window an inbound message of type typ is
// checked under: the contract messages travel before any contract is
// agreed, so under the station's own window; every other message under a
// version 5 contract's freshness_sec (0: the station's own).
func (s *Station) freshnessFor(typ string) time.Duration {
	switch typ {
	case contract.TypePropose, contract.TypeAccept, contract.TypeReject:
		return 0
	}
	return s.fresh
}

// reanchorCapLocked is the most a payer's re-anchor of a leg with deposit
// sat may carry on: a version 5 contract's reanchor_cap_bp of that
// deposit, else the station's own Policy.ReanchorCapPct of its deposit.
func (s *Station) reanchorCapLocked(deposit uint64) uint64 {
	if s.capBp != nil {
		return channel.ReanchorCapSat(deposit, *s.capBp)
	}
	return s.cfg.Policy.ReanchorCapSat()
}

// reanchorCapText describes the cap for a log line.
func (s *Station) reanchorCapText() string {
	if s.capBp != nil {
		return fmt.Sprintf("%d bp of the leg's deposit, the contract's", *s.capBp)
	}
	return fmt.Sprintf("%d%% of the deposit", s.cfg.Policy.ReanchorCapPct)
}

// reanchorWaitLocked is how long a payer waits for the payee's answer to
// a re-anchor step: Policy.ReanchorWait, and under a version 5 contract
// never more than one credit window (then it settles the leg and funds
// the next with new coin).
func (s *Station) reanchorWaitLocked() time.Duration {
	w := s.cfg.Policy.ReanchorWait
	if s.capBp != nil {
		if cw := creditWindow(s.c); cw > 0 && cw < w {
			return cw
		}
	}
	return w
}

// creditWindow is max(lookahead_periods, 1) periods.
func creditWindow(c *contract.Contract) time.Duration {
	return time.Duration(max(c.Settlement.LookaheadPeriods, 1)) * c.Period()
}

// HeaderTimer is a header source that also gives the time a block header
// carries. A station or agent whose chain or tracker implements it measures
// header_stale_sec from the time of its newest header, as the protocol
// does; without it (or while it answers ErrNoHeaderTime) the measure is how
// long the tip has gone without moving, by the station's own clock.
type HeaderTimer interface {
	HeaderTime(ctx context.Context, height uint32) (time.Time, error)
}

// ErrNoHeaderTime is a HeaderTimer that cannot give header times (a source
// that serves no header fields): the tip's movement is measured instead,
// and the source is not asked again for that tip.
var ErrNoHeaderTime = errors.New("station: the header source gives no header times")

// headerTime asks src, when it is a HeaderTimer, for the time of the header
// at height. asked is false when it should be asked again (src is no
// HeaderTimer, or the read failed for a reason other than ErrNoHeaderTime).
func headerTime(ctx context.Context, src any, height uint32) (t time.Time, ok, asked bool) {
	ht, is := src.(HeaderTimer)
	if !is {
		return time.Time{}, false, true
	}
	t, err := ht.HeaderTime(ctx, height)
	switch {
	case err == nil && !t.IsZero():
		return t, true, true
	case errors.Is(err, ErrNoHeaderTime):
		return time.Time{}, false, true
	}
	return time.Time{}, false, false
}

// headerWatch follows a station's header tip: when it last moved, by the
// station's clock, and the time its header carries when the source gives
// it.
type headerWatch struct {
	tip     uint32
	movedAt time.Time
	tipTime time.Time // the tip header's own time (zero: not known)
	asked   bool      // the source was asked for tipTime (once per tip)
}

// observe records tip read at now. The last header time known stays until
// the new tip's is read (setTime): a read that fails must not make a stale
// source look fresh.
func (w *headerWatch) observe(tip uint32, now time.Time) {
	if tip != w.tip || w.movedAt.IsZero() {
		w.tip, w.movedAt, w.asked = tip, now, false
	}
}

// wantTime reports whether the source is still to be asked for the time of
// tip's header.
func (w *headerWatch) wantTime(tip uint32) bool { return tip != w.tip || !w.asked }

// setTime records the answer to that question for tip (headerTime).
func (w *headerWatch) setTime(tip uint32, t time.Time, ok, asked bool) {
	if tip != w.tip {
		return
	}
	w.asked = asked
	switch {
	case ok:
		w.tipTime = t
	case asked:
		// The source gives no header times: measure by tip movement.
		w.tipTime = time.Time{}
	}
}

// staleSince is when the header source became stale under limit: limit
// after the time the tip header carries when that is known, else limit
// after the tip last moved; zero while it is not stale (or no limit or no
// tip is known).
func (w *headerWatch) staleSince(limit time.Duration, now time.Time) time.Time {
	base := w.movedAt
	// A header dated ahead of when this station saw its tip move does not
	// push the measure into the future.
	if !w.tipTime.IsZero() && (base.IsZero() || w.tipTime.Before(base)) {
		base = w.tipTime
	}
	if limit <= 0 || base.IsZero() {
		return time.Time{}
	}
	if at := base.Add(limit); !now.Before(at) {
		return at
	}
	return time.Time{}
}

// describe says what the staleness is measured from, for a log line.
func (w *headerWatch) describe(limit time.Duration) string {
	if !w.tipTime.IsZero() {
		return fmt.Sprintf("the newest header %d carries the time %s, more than %s (header_stale_sec) before this station's clock", w.tip, fmtTime(w.tipTime), limit)
	}
	return fmt.Sprintf("the header tip %d has not moved for %s (header_stale_sec; the header source gives no header times)", w.tip, limit)
}

// observeTipLocked records the header tip read at now: when it moved, and
// under a version 5 contract the time its header carries, from a chain that
// gives it (HeaderTimer). The tip and when it moved are kept in the state,
// so a restart does not reset the measure.
func (s *Station) observeTipLocked(ctx context.Context, tip uint32, now time.Time) {
	s.tipRead = true
	s.hdr.observe(tip, now)
	if s.headerStale > 0 && s.hdr.wantTime(tip) {
		t, ok, asked := headerTime(ctx, s.cfg.Chain, tip)
		s.hdr.setTime(tip, t, ok, asked)
	}
	s.snap.HeaderTip, s.snap.HeaderMovedAt = s.hdr.tip, fmtTime(s.hdr.movedAt)
}

// restoreHeaderWatchLocked takes the header tip and when it moved from the
// state on file.
func (s *Station) restoreHeaderWatchLocked() {
	if s.snap.HeaderMovedAt == "" {
		return
	}
	if at, err := canon.ParseTime(s.snap.HeaderMovedAt); err == nil {
		// A time on file later than the clock (the clock was set back)
		// counts from now.
		if now := s.now(); at.After(now) {
			at = now
		}
		s.hdr = headerWatch{tip: s.snap.HeaderTip, movedAt: at}
	}
}

// headerStaleLocked applies a version 5 contract's header_stale_sec to the
// payee's gate: while this station's header tip has not moved for that
// long, every control input of the channel is stale, and the gate's hold
// counts from the moment that began. It never applies under versions 3
// and 4.
func (s *Station) headerStaleLocked(now time.Time) {
	if s.gate == nil {
		return
	}
	since := s.hdr.staleSince(s.headerStale, now)
	if since.IsZero() != s.gate.HeaderStale().IsZero() {
		if since.IsZero() {
			s.logLocked("header_stale", "the header tip moves again (%d): control inputs are fresh", s.hdr.tip)
		} else {
			s.logLocked("header_stale", "%s: every control input is stale from %s", s.hdr.describe(s.headerStale), fmtTime(since))
		}
	}
	s.gate.SetHeaderStale(since)
}
