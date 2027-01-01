package station

import (
	"fmt"
	"strings"

	"github.com/lightwebinc/bflow/core/canon"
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
	owed, owing := s.netUnpaidLocked()
	return unpaidText(owed, owing, s.netOpenLocked())
}

// Unpaid says what a paying half holds unpaid, "" for nothing.
func (in Info) Unpaid() string { return unpaidText(in.NetOwed, in.NetOwing, in.NetOpen) }

func unpaidText(owed, owing, open NetUnpaid) string {
	var parts []string
	if open.Periods == 1 {
		parts = append(parts, fmt.Sprintf("period %d is not recorded: what it is worth is not settled with the peer", open.First))
	} else if open.Periods > 1 {
		parts = append(parts, fmt.Sprintf("%d periods, %d to %d, are not recorded: what they are worth is not settled with the peer", open.Periods, open.First, open.Last))
	}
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
//
// That nothing is waits while the peer names a later final period and this
// station metered past its own: lateFinal may move it there, a few periods
// at a time.
func (sv Sovereign) sayUnpaid() {
	notice := uint64(0)
	sv.Paid.mu.Lock()
	if n := sv.Paid.snap.NetCloseNotice; n != nil {
		notice = n.Period
	}
	sv.Paid.mu.Unlock()
	s := sv.Pays
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.snap.Closed {
		return
	}
	now := s.netUnpaidTextLocked()
	if now == s.snap.NetUnpaidSaid {
		return
	}
	if cl := s.snap.NetClose; now == "" && cl != nil && min(notice, s.m.Closed(), lastPeriod(s.c)) > cl.Period {
		return
	}
	s.snap.NetUnpaidSaid = now
	if now == "" {
		s.logLocked("net_unpaid", "every period metered before the close is recorded and paid now")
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
		cl.Missed = to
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

// closeGone ends a close whose periods were not all reconciled, the peer
// being away: at the contract's end, or closeGiveWindows credit windows
// after the final period's end, or after a close that began past the
// contract's end, if that is later. The final period stays as
// it was asked for, and the notice goes on naming it: a peer that comes back
// sends the summaries missing, and every period through it is then
// reconciled, recorded and paid as any other (record runs on for closed
// halves). Until then those periods are said to be open (netOpenLocked).
//
// Both halves first close every ended period on their meters, as nothing is
// metered once they are closed: many are due after the station was down, and
// a step closes a bounded number. That ends by itself. A period that cannot
// be closed (an error), or a half that takes no step, holds the close
// closeGiveWindows credit windows more at most.
func (sv Sovereign) closeGone() {
	s := sv.Pays
	s.mu.Lock()
	cl := s.snap.NetClose
	if cl == nil || cl.Gone || s.snap.Closed {
		s.mu.Unlock()
		return
	}
	next, _, _ := s.netNextLocked()
	final, give := cl.Period, closeGiveWindows*enforce.TermsOf(s.c).CreditWindow()
	_, end, err := summary.PeriodBounds(s.c, final)
	now, metered, left := s.now(), s.m.Closed(), s.dueLeft
	due := end.Add(give)
	if e := s.c.End(); due.Before(e) {
		due = e
	}
	// A close that began after the contract's end: the peer may just be back.
	if at, err := canon.ParseTime(cl.At); err == nil && !at.Before(s.c.End()) && due.Before(at.Add(give)) {
		due = at.Add(give)
	}
	s.mu.Unlock()
	if err != nil || next > final || now.Before(due) {
		return
	}
	sv.Paid.mu.Lock()
	metered, left = min(metered, sv.Paid.m.Closed()), max(left, sv.Paid.dueLeft)
	sv.Paid.mu.Unlock()
	if left >= dueLater || (metered < final && now.Before(due.Add(give))) {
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
	s.logLocked("net_close", "period %d is not reconciled with the peer and the contract has ended: this station closes now. Periods through %d are recorded and paid still if the peer comes back", next, final)
	cl.Gone = true
	s.finishLocked()
}

// netOpenLocked is the ended periods this closed link has not put on its
// ledger: never reconciled with a peer that was away (closeGone), or
// reconciled past a final period that could not move any more (lateFinal).
// Their worth is not agreed, so Sat is 0.
func (s *Station) netOpenLocked() NetUnpaid {
	cl := s.snap.NetClose
	if !s.snap.Closed || cl == nil {
		return NetUnpaid{}
	}
	next, _, _ := s.netNextLocked()
	last := max(cl.Period, cl.Missed)
	if !cl.Gone { // closed through cl.Period: nothing else is open
		last = min(last, s.m.Closed())
	}
	if last < next {
		return NetUnpaid{}
	}
	return NetUnpaid{Periods: int(last - next + 1), First: next, Last: last} //nolint:gosec // periods of one contract
}
