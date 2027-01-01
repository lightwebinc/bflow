package station

import (
	"github.com/lightwebinc/bflow/internal/enforce"
)

// SetNoMeter says why the channel's configured meter cannot serve it ("":
// it can). Use nobody counts is not sold: while it is set a payee's gate is
// closed (dropped, enforce.ReasonNoMeter), it counter-signs no refund of a
// new leg, signs no re-anchor, and leaves a commitment over a period closed
// without the meter unanswered, which the payer sends again. What was
// signed before goes on: the funding of a leg counter-signed already, every
// settlement, credit return and net payment, and the payer's close. A payer
// half has no gate; it only reports it (Info.NoMeter).
func (s *Station) SetNoMeter(why string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.noMeter == why {
		return
	}
	defer s.finishLocked()
	s.setNoMeterLocked(why)
}

func (s *Station) setNoMeterLocked(why string) {
	s.noMeter = why
	if why == "" {
		s.snap.NoMeterFrom = 0
		if s.gate != nil {
			s.gate.SetStop("")
		}
		s.forgetLocked("commitment unmetered")
		s.forgetLocked("reanchor unmetered")
		s.logLocked("meter", "the configured meter serves this channel again")
		return
	}
	if s.snap.NoMeterFrom == 0 {
		s.snap.NoMeterFrom = s.m.Closed() + 1
	}
	if s.gate == nil {
		s.logLocked("no_meter", "the configured meter cannot serve this channel: %s. Nothing it carries is counted here", why)
		return
	}
	s.gate.SetStop(enforce.ReasonNoMeter)
	s.logLocked("no_meter", "the configured meter cannot serve this channel: %s. Its gate is closed, and no new leg is counter-signed, until it can; what was signed before is settled", why)
}

// unmeteredLocked reports whether period n closed, or is to close, with no
// meter.
func (s *Station) unmeteredLocked(n uint64) bool {
	return s.noMeter != "" && n >= s.snap.NoMeterFrom
}
