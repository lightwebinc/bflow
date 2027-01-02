package station

import (
	"fmt"

	"github.com/lightwebinc/bflow/internal/settle"
)

// signedRec is one commitment this payer signed: its cumulative, the settled
// floor and the reconciled period of the summary it was signed over.
type signedRec struct{ cum, floor, period uint64 }

// signedAtLocked finds the commitment signed at seq (the last close for
// settle.SeqClose) in the journal. The journal holds every commitment of the
// channel, seqs counted from 1 in the order they were signed; the snapshot's
// Signed and SeqPeriod hold only the last maxSigned, and a payee may settle
// by an older one.
func (s *Station) signedAtLocked(seq uint32) (rec signedRec, ok bool) {
	n, period := uint32(0), s.ckptThroughLocked()
	for i := range s.ops {
		o := &s.ops[i]
		switch o.K {
		case opReconcile:
			period = o.N
			continue
		case opCommit:
			if n++; n != seq {
				continue
			}
		case opCloseCommit:
			if seq != settle.SeqClose {
				continue
			}
		default:
			continue
		}
		rec, ok = signedRec{cum: o.Cum, period: period}, true
		if o.S != nil {
			rec.floor = o.S.Floor
		}
		if o.K == opCommit {
			return rec, ok
		}
	}
	return rec, ok
}

// repairBasesLocked puts a payer's leg records right where they differ from
// the channel core, which the journal has just rebuilt. Releases up to
// v0.12.0 recorded a settlement by a seq older than the last maxSigned as 0:
// the next leg then started at 0 here, could not hold the best commitment,
// and nothing was signed on it or on any leg after it.
func (s *Station) repairBasesLocked() {
	var was string
	note := func(leg uint32, what string, old, now uint64) {
		if was == "" && old != now {
			was = fmt.Sprintf("leg %d's %s was %d, it is %d", leg, what, old, now)
		}
	}
	for _, l := range s.sortedLegs() {
		base, started := s.payer.Base(l.Index)
		if prev := s.snap.Legs[l.Index-1]; !started && prev != nil && prev.SettledSeq != settle.SeqClose {
			if _, ok := s.payer.BaseAfter(prev.Index); ok {
				base, started = prev.BaseAfter, true
			}
		}
		if started {
			note(l.Index, "base", l.Base, base)
			l.Base = base
		}
		if after, ok := s.payer.BaseAfter(l.Index); ok && l.State == "settled" && l.SettledSeq != settle.SeqClose {
			note(l.Index, "end", l.BaseAfter, after)
			l.BaseAfter = after
		}
	}
	if was == "" {
		return
	}
	for i := range s.snap.Settlements {
		st := &s.snap.Settlements[i]
		li := s.snap.Legs[st.Leg]
		if li == nil {
			continue
		}
		if rec, ok := s.signedAtLocked(st.Seq); ok && st.Cumulative == 0 {
			st.Cumulative, st.Period = rec.cum, rec.period
			li.FloorSat = max(li.FloorSat, rec.floor)
		}
		st.Out0Sat = st.Cumulative - min(li.Base, st.Cumulative)
	}
	s.logLocked("base_repaired", "the state file had a leg at another base than the channel: %s. It is put right from the journal. The deposits of legs opened meanwhile come back at their refund lock times", was)
}

// openHeldLocked is why no further leg is opened ("" when one may be): the
// payer could pay nothing on it, as it pays nothing on the ones it has. It
// is asked anew each time, so legs are opened again once the cause is gone.
func (s *Station) openHeldLocked() string {
	if s.snap.Closed || s.snap.Status != StatusAccepted || s.netSettleLocked() {
		return ""
	}
	ls := s.sortedLegs()
	if len(ls) == 0 {
		return ""
	}
	last := ls[len(ls)-1]
	switch last.State {
	case "opened", "acked", "broadcast":
		return "" // in flight
	}
	// The next leg starts where this one ends. One that cannot hold the best
	// commitment signed can hold none: none below the best is ever signed.
	base := last.Base
	if last.State == "settled" {
		base = last.BaseAfter
	}
	if seq, best := s.payer.Best(); seq != settle.SeqClose && (last.State == "settled" || !s.payer.SignedOn(last.Index)) {
		if need := satAdd(best-min(base, best), s.cfg.Policy.SettleFeeSat); s.cfg.Policy.DepositSat < need {
			return fmt.Sprintf("leg %d ends at %d sat, and the best commitment signed is at %d: a deposit of %d sat cannot hold it. Start again with a deposit of at least %d sat per leg (-deposit)", last.Index, base, best, s.cfg.Policy.DepositSat, need)
		}
	}
	if len(ls) > 1 {
		if prev := ls[len(ls)-2]; prev.unpaid() && last.unpaid() {
			return fmt.Sprintf("the payee took no commitment on legs %d and %d: the next leg waits until it takes one, or the deposit of leg %d is back (refund lock time %d)", prev.Index, last.Index, prev.Index, prev.RefundLockTime)
		}
	}
	return ""
}

// unpaid reports whether a payer's leg holds its deposit and the payee has
// taken no commitment on it.
func (l *legInfo) unpaid() bool {
	return !l.Taken && l.SettledSeq == 0 && l.depositOut()
}
