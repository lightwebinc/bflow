package station

import (
	"fmt"
	"strings"

	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/summary"
)

// This file is what a net-settle close leaves behind: periods recorded and
// not paid, periods the peer recorded past the final one, and a peer that is
// gone for good.

// NetUnpaid is a set of recorded periods not paid yet.
type NetUnpaid struct {
	Periods int    `json:"periods"`
	Sat     uint64 `json:"sat"`
	First   uint64 `json:"first"`
	Last    uint64 `json:"last"`
}

func (u *NetUnpaid) add(r *netRec) {
	if u.Periods == 0 || r.Period < u.First {
		u.First = r.Period
	}
	u.Last = max(u.Last, r.Period)
	u.Periods++
	u.Sat = satAdd(u.Sat, r.Sat)
}

func (u NetUnpaid) String() string {
	if u.Periods == 1 {
		return fmt.Sprintf("%d sat in period %d", u.Sat, u.First)
	}
	return fmt.Sprintf("%d sat in %d periods, %d to %d", u.Sat, u.Periods, u.First, u.Last)
}

// netUnpaidLocked is what the ledger (paying half) holds unpaid: owed by the
// peer with no proof of payment here, and owing by this station with no
// mined payment, one it gave up included.
func (s *Station) netUnpaidLocked() (owed, owing NetUnpaid) {
	for _, r := range s.snap.Net {
		switch r.State {
		case netAwait:
			owed.add(r)
		case netOwe, netSent, netUnsettled:
			owing.add(r)
		}
	}
	for _, r := range s.snap.NetDone {
		if r.State == netUnsettled {
			owing.add(r)
		}
	}
	return owed, owing
}

// netUnpaidTextLocked says it, "" for nothing.
func (s *Station) netUnpaidTextLocked() string {
	return unpaidText(s.netUnpaidLocked())
}

// Unpaid says what a paying half's ledger holds unpaid, "" for nothing.
func (in Info) Unpaid() string { return unpaidText(in.NetOwed, in.NetOwing) }

func unpaidText(owed, owing NetUnpaid) string {
	var parts []string
	if owed.Periods > 0 {
		parts = append(parts, fmt.Sprintf("the peer has not paid %s", owed))
	}
	if owing.Periods > 0 {
		parts = append(parts, fmt.Sprintf("this station's payment of %s is not mined", owing))
	}
	return strings.Join(parts, "; ")
}

// sayUnpaid logs what a closed paying half holds unpaid each time it
// changes, until nothing is.
func (s *Station) sayUnpaid() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.snap.Closed {
		return
	}
	now := s.netUnpaidTextLocked()
	if now == s.snap.NetUnpaidSaid {
		return
	}
	s.snap.NetUnpaidSaid = now
	if now == "" {
		s.logLocked("net_unpaid", "every period recorded before the close is paid now")
	} else {
		s.logLocked("net_unpaid", "closed, and not all paid: %s", now)
	}
	s.finishLocked()
}

// lateFinal moves the final period of a completed close up to the last
// period both halves reconciled, when the peer recorded past it: it was told
// of the close too late, and its notice names a later period still. The
// periods in between were metered by both before this station closed, so
// they are recorded and paid as any other, whichever station owes them. The
// halves stay closed: no later period is metered.
//
// It is not done once credit was returned on the final period (a later
// payment may use that credit again) or the final period moved
// maxCloseMoves times.
func (sv Sovereign) lateFinal() {
	q := sv.Paid
	q.mu.Lock()
	heard, notice := q.closeHeard, uint64(0)
	if n := q.snap.NetCloseNotice; n != nil {
		notice = n.Period
	}
	q.mu.Unlock()
	s := sv.Pays
	s.mu.Lock()
	cl := s.snap.NetClose
	if !s.snap.Closed || cl == nil || notice <= cl.Period || notice > lastPeriod(s.c) {
		s.mu.Unlock()
		return
	}
	from := cl.Period
	s.mu.Unlock()
	h, to := sv.halves(), from
	for to < notice {
		_, _, _, ok1 := h.aToB.reconciledAt(to + 1)
		_, _, _, ok2 := h.bToA.reconciledAt(to + 1)
		if !ok1 || !ok2 {
			break
		}
		to++
	}
	if to == from {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cl = s.snap.NetClose
	switch next, _, _ := s.netNextLocked(); {
	case next <= cl.Period:
		return // the final period is not recorded itself
	case len(s.snap.NetReturns) > 0 || cl.Moves >= maxCloseMoves || (s.netRecAtLocked(from) == nil):
		s.logOnceLocked("net close late", "net_close_refused", "the peer recorded periods past this station's final period %d: %d to %d are not recorded here, and are not paid. Credit was returned, or the final period can change no more", from, from+1, to)
		return
	case !cl.after(heard, 1, enforce.TermsOf(s.c).CreditWindow()):
		return // it may not have this station's notice yet
	}
	s.logLocked("net_close", "the peer recorded past this station's final period %d: periods %d to %d, which both reconciled before the close, are recorded and paid too", from, from+1, to)
	s.carryAgainLocked(from)
	cl.move(to, s.now())
	s.finishLocked()
}

// closeGone ends a close whose final period can never be reconciled, the
// peer being gone: at the contract's end, or closeGiveWindows credit windows
// after the final period's end if that is later, this station closes
// through the last period it recorded. A peer that comes back later is
// still paid, and may still pay (lateFinal).
func (sv Sovereign) closeGone() {
	s := sv.Pays
	s.mu.Lock()
	cl := s.snap.NetClose
	if cl == nil || cl.Gone || s.snap.Closed {
		s.mu.Unlock()
		return
	}
	next, _, _ := s.netNextLocked()
	_, end, err := summary.PeriodBounds(s.c, cl.Period)
	due := err == nil && next <= cl.Period && !s.now().Before(s.c.End()) &&
		s.now().After(end.Add(closeGiveWindows*enforce.TermsOf(s.c).CreditWindow()))
	s.mu.Unlock()
	if !due {
		return
	}
	h := sv.halves()
	_, _, _, ok1 := h.aToB.reconciledAt(next)
	_, _, _, ok2 := h.bToA.reconciledAt(next)
	if ok1 && ok2 {
		return // it is recorded in this step or a later one
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logLocked("net_close", "period %d was never reconciled with the peer and the contract has ended: this station closes with what it recorded, through period %d, and not the final period %d", next, next-1, cl.Period)
	cl.Gone = true
	if next > 1 {
		cl.move(next-1, s.now())
		s.writeOffCarryLocked()
	}
	s.finishLocked()
}
