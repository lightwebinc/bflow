package station

import (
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

// LoadTerms reads every regular file in dir (not its subdirectories) and
// returns them by the SHA-256 of their bytes. A file's name does not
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
		if !de.Type().IsRegular() {
			continue
		}
		path := filepath.Join(dir, de.Name())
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

// checkTerms refuses a contract naming a document the station does not
// hold (ErrTermsNotHeld).
func (cfg *Config) checkTerms(c *contract.Contract) error {
	if miss := cfg.Terms.Missing(c); len(miss) > 0 {
		return fmt.Errorf("%w: the contract names %s; put each document in the terms directory (its file's SHA-256 is its ref) before proposing or accepting", ErrTermsNotHeld, strings.Join(miss, ", "))
	}
	return nil
}

// partyLimitsLocked applies c's party limits to the station: under a
// version 5 contract each is the contract's, and a local setting that
// differs is ignored (said once); under versions 3 and 4 each is the
// station's own setting, as configured. A payer whose refund window
// (Policy.RefundBlocks) is below the contract's min_refund_blocks could
// never open a leg the payee takes, and is refused.
func (s *Station) partyLimitsLocked(c *contract.Contract) error {
	p, own := &s.cfg.Policy, s.own
	l, v5 := contract.PartyLimitsOf(c)
	if !v5 {
		// The station's own settings, with their defaults (Policy.defaults).
		p.SafetyBlocks, p.MinRefundBlocks, p.BanBudget = own.SafetyBlocks, own.MinRefundBlocks, own.BanBudget
		if p.SafetyBlocks == 0 {
			p.SafetyBlocks = 1
		}
		p.ReanchorCapPct = own.ReanchorCapPct
		if p.ReanchorCapPct == 0 {
			p.ReanchorCapPct = DefaultReanchorCapPct
		}
		s.capBp, s.fresh, s.disputeAfter, s.headerStale = nil, 0, 0, 0
		return nil
	}
	if s.role == contract.RolePayer && uint64(p.RefundBlocks) < l.MinRefundBlocks {
		return fmt.Errorf("%w: refund blocks %d are below the contract's min_refund_blocks %d: the payee would refuse every leg", ErrConfig, p.RefundBlocks, l.MinRefundBlocks)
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
	if len(ignored) > 0 {
		sort.Strings(ignored)
		s.logLocked("party_limits", "version 5 contract: its party limits govern; local %s ignored", strings.Join(ignored, ", "))
	}
	p.SafetyBlocks, p.MinRefundBlocks, p.BanBudget = uint32(l.SafetyBlocks), uint32(l.MinRefundBlocks), uint32(l.RefusalBudget)
	bp := l.ReanchorCapBp
	s.capBp = &bp
	s.fresh = time.Duration(l.FreshnessSec) * time.Second
	s.disputeAfter = int(l.DisputeAfterFlags)
	s.headerStale = time.Duration(l.HeaderStaleSec) * time.Second
	return nil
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

// headerWatch follows a station's header tip: when it last moved, by the
// station's clock.
type headerWatch struct {
	tip     uint32
	movedAt time.Time
}

// observe records tip read at now.
func (w *headerWatch) observe(tip uint32, now time.Time) {
	if tip != w.tip || w.movedAt.IsZero() {
		w.tip, w.movedAt = tip, now
	}
}

// staleSince is when the header source became stale under limit: limit
// after its tip last moved, or zero while it is not stale (or no limit or
// no tip is known).
func (w *headerWatch) staleSince(limit time.Duration, now time.Time) time.Time {
	if limit <= 0 || w.movedAt.IsZero() {
		return time.Time{}
	}
	if at := w.movedAt.Add(limit); !now.Before(at) {
		return at
	}
	return time.Time{}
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
			s.logLocked("header_stale", "the header tip %d has not moved for %s (header_stale_sec): every control input is stale from %s", s.hdr.tip, s.headerStale, fmtTime(since))
		}
	}
	s.gate.SetHeaderStale(since)
}
