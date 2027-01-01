package station

import (
	"context"
	"errors"

	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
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

// errNoAnswer: a poll of the meter is out and not answered.
var errNoAnswer = errors.New("no answer yet")

// FeedStation is Feed into st, and tells st whether its meter answered. A
// daemon calls it before every step of the channel.
func (p *Poller) FeedStation(ctx context.Context, st *Station) error {
	if p == nil || p.a == nil || ctx.Err() != nil {
		return nil
	}
	p.read = false
	_, err := p.Feed(ctx, func(r meter.Reading) error { _, err := st.Ingest(r); return err })
	if ctx.Err() != nil {
		return err // stopping: it says nothing about the meter
	}
	said := err
	if err == nil && !p.read {
		said = errNoAnswer
	}
	st.MeterAnswered(said)
	return err
}

// MeterAnswered tells the station how the poll of its meter before this step
// went: nil for an answer, with new readings or none, else why there is
// none. A meter that is built and does not answer is a stale control input:
// what is owed stands still meanwhile, so use goes on that nobody counts. It
// is held for stale_windows credit windows since the last answer
// (Terms.StaleHold), then a payee's gate shows no better than throttled,
// until the meter answers. It never drops: the predicate goes on underneath
// on what was counted before. A process counts from its first poll, as it
// did not ask before; a silence already past the hold goes on.
func (s *Station) MeterAnswered(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if err == nil {
		s.meterSeen = now
		if s.snap.MeterSilent == "" {
			return
		}
		s.logLocked("meter", "the configured meter answers again (last at %s)", s.snap.MeterSilent)
		s.snap.MeterSilent = ""
		if s.gate != nil {
			s.gate.SetHold(now, "") // the next evaluation decides
		}
		s.finishLocked()
		return
	}
	if s.meterSeen.IsZero() {
		s.meterSeen = now
	}
	if s.snap.MeterSilent != "" || s.snap.Closed || now.Sub(s.meterSeen) <= enforce.TermsOf(s.c).StaleHold() {
		return
	}
	s.snap.MeterSilent = fmtTime(s.meterSeen)
	s.holdSilentLocked()
	if s.gate == nil {
		s.logLocked("meter_silent", "the configured meter has not answered since %s: %v. Nothing used since then is counted here", s.snap.MeterSilent, err)
	} else {
		s.logLocked("meter_silent", "the configured meter has not answered since %s: %v. The gate is throttled until it does", s.snap.MeterSilent, err)
	}
	s.finishLocked()
}

// holdSilentLocked holds the gate for a meter that is silent for too long.
func (s *Station) holdSilentLocked() {
	if s.gate != nil && s.snap.MeterSilent != "" && !s.snap.Closed {
		s.gate.SetHold(s.now(), enforce.ReasonMeterSilent)
	}
}
