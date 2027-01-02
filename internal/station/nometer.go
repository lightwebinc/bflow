package station

import (
	"context"
	"errors"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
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

// Why a meter is silent (Info.MeterSilentCause).
const (
	SilentNoAnswer = "no_answer"       // it cannot be read
	SilentRefused  = "records_refused" // it is read, and this channel's records cannot be used
)

// SilentCauses lists them.
var SilentCauses = []string{SilentNoAnswer, SilentRefused}

// SilentCause is the cause of err, a poll with no usable answer.
func SilentCause(err error) string {
	if errors.Is(err, meter.ErrTeePeriod) || errors.Is(err, meter.ErrTeeChannelTotals) || errors.Is(err, meter.ErrTeeRecord) {
		return SilentRefused
	}
	return SilentNoAnswer
}

// minSilentHold is above what one poll may take before it fails (a usage
// tee's two reads).
const minSilentHold = 3 * meter.DefaultTapTimeout

// SilentHold is how long c's meter may give no usable answer before it is
// silent: the stale hold (Terms.StaleHold), and with short periods no less
// than minSilentHold and two periods.
func SilentHold(c *contract.Contract) time.Duration {
	return max(enforce.TermsOf(c).StaleHold(), 2*c.Period(), minSilentHold)
}

// Silence is how long polls of a meter have gone with no usable answer. It
// adds up the time from one failed poll to the next, at most a quarter of
// the hold each, so time in which nobody asked (a suspended host, a clock
// set forward) does not pass for silence. The zero value is ready.
type Silence struct {
	Since time.Time // the last usable answer, or the first poll
	asked time.Time
	quiet time.Duration
}

// Poll counts a poll at now, answered (err nil) or not, and reports whether
// the meter has been silent for longer than hold.
func (q *Silence) Poll(now time.Time, err error, hold time.Duration) bool {
	gap := now.Sub(q.asked)
	if err == nil || q.asked.IsZero() {
		q.Since, q.quiet, gap = now, 0, 0
	}
	q.asked = now
	q.quiet += min(max(gap, 0), hold/4)
	return q.quiet > hold
}

// Covers reports whether the meter has answered at t or later, so that what
// it metered before t is counted: a period is not closed on a meter that was
// not asked since it ended, its use would count in a later one. True before
// the first poll.
func (q *Silence) Covers(t time.Time) bool { return q.asked.IsZero() || !q.Since.Before(t) }

// errNoAnswer: a poll of the meter is out and not answered.
var errNoAnswer = errors.New("no answer yet")

// metered is a party that a Poller feeds: a Station or an Agent.
type metered interface {
	now() time.Time
	// takes reports whether it takes r now, take takes it.
	takes(r meter.Reading) bool
	take(r meter.Reading) error
	// meterRead tells it how a poll of a meter that knows its position went,
	// MeterAnswered how the polls before its next step did.
	meterRead(answered bool, asked time.Time, pos meter.Position)
	MeterAnswered(err error)
}

func (s *Station) take(r meter.Reading) error { _, err := s.Ingest(r); return err }

// FeedStation is Feed into st, and tells st whether its meter answered. A
// daemon calls it before every step of the channel, with no meter too
// (MeterNone).
func (p *Poller) FeedStation(ctx context.Context, st *Station) error {
	if ctx.Err() != nil {
		return nil
	}
	if p == nil || p.a == nil {
		st.MeterNone()
		return nil
	}
	return p.feedTo(ctx, st)
}

// FeedAgent is FeedStation for a verify-only agent that has read its
// contract.
func (p *Poller) FeedAgent(ctx context.Context, a *Agent) error {
	if p == nil || p.a == nil || ctx.Err() != nil || a.Contract() == nil {
		return nil
	}
	return p.feedTo(ctx, a)
}

// Held is the alarm that stood after the last answer FeedStation or FeedAgent
// took.
func (p *Poller) Held() error { return p.stood }

func (p *Poller) feedTo(ctx context.Context, st metered) error {
	p.now = st.now
	read, good, held := false, false, error(nil)
	// A station behind reads on, page after page, for about as long as it
	// waits for one answer.
	for until, more := time.Now().Add(meterWait), true; more; {
		if len(p.rest) > 0 {
			for len(p.rest) > 0 && st.takes(p.rest[0]) {
				_ = st.take(p.rest[0])
				p.rest = p.rest[1:]
			}
			if p.can {
				st.meterRead(true, p.answered, p.at())
			}
			if len(p.rest) > 0 {
				break // these first, once the periods before them are closed
			}
		}
		p.read, p.held = false, nil
		_, err := p.Feed(ctx, func(r meter.Reading) error {
			if len(p.rest) > 0 || !st.takes(r) {
				p.rest = append(p.rest, r)
				return nil
			}
			return st.take(r)
		})
		if ctx.Err() != nil {
			return err // stopping: it says nothing about the meter
		}
		if p.read {
			read, held, good = true, p.held, good || err == nil
			p.stood = held
		}
		if p.can {
			st.meterRead(p.read && err == nil, p.answered, p.at())
		}
		if err != nil {
			if good {
				st.MeterAnswered(held) // the pages before this one
			}
			st.MeterAnswered(err)
			return err
		}
		more = p.can && p.read && !p.pos.All && time.Now().Before(until)
	}
	said := held // it answers, and this channel's records may be refused
	if !read && len(p.rest) == 0 {
		said = errNoAnswer
	}
	p.read = read
	st.MeterAnswered(said)
	return nil
}

// at is the position of what the station has taken.
func (p *Poller) at() meter.Position {
	if len(p.rest) > 0 {
		return meter.Position{Through: p.rest[0].PeriodStart}
	}
	return p.pos
}

// MeterAnswered tells the station how the poll of its meter before this step
// went: nil for a usable answer, with new readings or none, else why there is
// none: no answer, or records of this channel that the adapter refuses, which
// it says until it reads good ones. Such a meter is a stale control input:
// what is owed stands still meanwhile, so use goes on that nobody counts. It
// is held for SilentHold of failed polls (Silence), then a payee's gate shows
// no better than throttled, until the meter answers. It never drops: the
// predicate goes on underneath on what was counted before. A process counts
// from its first poll, as it did not ask before; a silence already past the
// hold goes on. There is no hold once refused records cover too much use
// (meter.ErrTeeSpent).
func (s *Station) MeterAnswered(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	past := s.silence.Poll(s.now(), err, SilentHold(s.c)) || errors.Is(err, meter.ErrTeeSpent)
	if err == nil {
		s.endSilentLocked("the configured meter answers again")
		return
	}
	cause := SilentCause(err)
	if s.snap.Closed || s.snap.MeterSilentCause == cause || (s.snap.MeterSilent == "" && !past) {
		return
	}
	if s.snap.MeterSilent == "" {
		s.snap.MeterSilent = fmtTime(s.silence.Since)
	}
	s.snap.MeterSilentCause = cause
	s.holdSilentLocked()
	then := "The gate is throttled until it does"
	if s.gate == nil {
		then = "Nothing used since then is counted here"
	}
	s.logLocked("meter_silent", "the configured meter has given no usable answer since %s (%s): %v. %s", s.snap.MeterSilent, cause, err, then)
	s.finishLocked()
}

// MeterNone tells the station that its channel has no meter configured: a
// silence on file is that of a meter that was taken out, and ends.
func (s *Station) MeterNone() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.silence, s.meterAt, s.snap.MeterWait = Silence{}, meterAt{}, nil
	s.endSilentLocked("no meter is configured any more")
}

// endSilentLocked ends a silence, if there is one: the next evaluation of
// the gate decides.
func (s *Station) endSilentLocked(why string) {
	if s.snap.MeterSilent == "" {
		return
	}
	s.logLocked("meter", "%s (last answer at %s)", why, s.snap.MeterSilent)
	s.snap.MeterSilent, s.snap.MeterSilentCause = "", ""
	if s.gate != nil {
		s.gate.SetHold(s.now(), "")
	}
	s.finishLocked()
}

// holdSilentLocked holds the gate for a meter that is silent for too long.
func (s *Station) holdSilentLocked() {
	if s.gate != nil && s.snap.MeterSilent != "" && !s.snap.Closed {
		s.gate.SetHold(s.now(), enforce.ReasonMeterSilent)
	}
}
