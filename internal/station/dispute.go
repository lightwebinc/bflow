package station

import (
	"time"

	"github.com/lightwebinc/bflow/core/canon"
)

// Dispute windows (docs/protocol.md "Disputes and what each party keeps").
// enforcement.dispute_window_sec bounds how long a period stays open to
// dispute and how long its evidence is kept, under every contract version.
// A period's window opens when the first channel transaction mined after
// the period's end reaches the confirmation depth; when none ever is, at
// expires_at. Like a flag, a dispute moves no payment and no gate.
//
// bflow takes the first settlement on file (snapshot.Settlements, recorded
// once it is at depth) that pays for the period or a later one: it was
// built after the period ended, so it opens the window no earlier than the
// protocol does, and evidence is never dropped too soon. The signed
// METER_SUMMARY envelopes of every period stay in the station's journal;
// the dispute records (snapshot.Disputes) are kept until every period's
// window has passed.

// maxDisputesKept bounds the dispute records once every window has passed,
// and maxDisputesHeld while any is open (a backstop on the state's size;
// the evidence itself stays in the journal).
const (
	maxDisputesKept = 16
	maxDisputesHeld = 1024
)

// disputeWindowLocked is when period n's dispute window opens, and whether
// it has opened by now.
func (s *Station) disputeWindowLocked(n uint64, now time.Time) (time.Time, bool) {
	var first time.Time
	for _, st := range s.snap.Settlements {
		if st.Period < n {
			continue
		}
		at, err := canon.ParseTime(st.At)
		if err != nil {
			continue
		}
		if first.IsZero() || at.Before(first) {
			first = at
		}
	}
	if first.IsZero() {
		first = s.c.End()
	}
	return first, !now.Before(first)
}

// disputeOpenLocked reports whether a dispute of period n may still be
// recorded: its window has not opened, or opened less than
// dispute_window_sec ago.
func (s *Station) disputeOpenLocked(n uint64, now time.Time) bool {
	at, opened := s.disputeWindowLocked(n, now)
	if !opened {
		return true
	}
	return now.Before(at.Add(time.Duration(s.c.Enforcement.DisputeWindowSec) * time.Second))
}

// windowsPassedLocked reports whether every period's dispute window has
// passed: the last period (the latest reconciled) is past its window, and
// no later period can come (the channel is closed or expired).
func (s *Station) windowsPassedLocked(now time.Time) bool {
	if !s.snap.Closed && now.Before(s.c.End()) {
		return false
	}
	return !s.disputeOpenLocked(s.rec.Last(), now)
}

// keepDisputeLocked records a dispute of period n (canonical bytes b),
// unless its window has passed: then the period stands as settled between
// the parties. Older records are dropped only once every period's window
// has passed.
func (s *Station) keepDisputeLocked(n uint64, b []byte) bool {
	now := s.now()
	if !s.disputeOpenLocked(n, now) {
		s.logLocked("dispute", "period %d: its dispute window (dispute_window_sec %d) has passed; the period stands as settled and no dispute is recorded", n, s.c.Enforcement.DisputeWindowSec)
		return false
	}
	s.snap.Disputes = append(s.snap.Disputes, b)
	s.pruneDisputesLocked(now)
	return true
}

// pruneDisputesLocked drops the oldest dispute records above
// maxDisputesKept once every window has passed, and above maxDisputesHeld
// always.
func (s *Station) pruneDisputesLocked(now time.Time) {
	limit := maxDisputesHeld
	if s.windowsPassedLocked(now) {
		limit = maxDisputesKept
	}
	if over := len(s.snap.Disputes) - limit; over > 0 {
		s.snap.Disputes = s.snap.Disputes[over:]
	}
}
