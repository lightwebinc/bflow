package station

import (
	"context"
	"time"

	"github.com/lightwebinc/bflow/internal/meter"
)

// meterWait is how long a Poller's caller waits for a meter that answers.
const meterWait = 250 * time.Millisecond

// Poller reads a meter without making a daemon's loop wait for it: one poll
// at most is out, on its own, and a meter that takes longer than meterWait
// has its answer taken by a later Feed, which starts the next poll at once,
// so that a slow meter too is read at every Feed. Once one was slow, nobody
// waits for it until it has answered in time again. Nothing read is lost:
// the next poll starts only once the answer of the one before was taken.
type Poller struct {
	a    meter.Adapter
	can  bool        // a knows its position; asked once, as a poll may be out
	out  chan polled // the poll out; nil for none
	slow bool
	read bool // the last Feed took an answer
	// held: the alarm that stood after that answer (meter.UsageTee.Held).
	held error
	// stood is held after the last answer, until the next one.
	stood error
	// asked: when the poll out, and the one answered last, was made.
	asked, answered time.Time
	pos             meter.Position // after that answer
	now             func() time.Time
	// rest: readings the station does not take yet (Station.takes).
	rest []meter.Reading
}

type polled struct {
	rs   []meter.Reading
	err  error
	held error // after this poll
	took time.Duration
	pos  meter.Position
}

// NewPoller is a Poller over a (nil for no meter). One goroutine uses it,
// and nothing else polls a.
func NewPoller(a meter.Adapter) *Poller { return &Poller{a: a, can: positioned(a), now: time.Now} }

// Feed is the function Feed over the meter's answer, if it is there; no
// answer yet is no error. ctx is the daemon's: it ends the poll.
func (p *Poller) Feed(ctx context.Context, ingest func(meter.Reading) error) (int, error) {
	if p == nil || p.a == nil || ctx.Err() != nil {
		return 0, nil
	}
	if p.out == nil {
		p.poll(ctx)
	}
	var r polled
	if p.slow {
		select {
		case r = <-p.out:
		default:
			return 0, nil
		}
	} else {
		t := time.NewTimer(meterWait)
		defer t.Stop()
		select {
		case r = <-p.out:
		case <-t.C:
			p.slow = true
			return 0, nil
		}
	}
	p.answered, p.pos = p.asked, r.pos
	p.out, p.slow = nil, r.took > meterWait
	if p.slow {
		p.poll(ctx)
	}
	p.read, p.held = true, r.held
	return Feed(ctx, answered(r), ingest)
}

// poll starts a poll.
func (p *Poller) poll(ctx context.Context) {
	p.out, p.asked = make(chan polled, 1), p.now()
	go func(a meter.Adapter, out chan<- polled) {
		from := time.Now()
		rs, err := a.Poll(ctx)
		took := time.Since(from)
		var held error
		if h, ok := a.(interface{ Held() error }); ok {
			held = h.Held()
		}
		var pos meter.Position
		if at, ok := a.(meter.Positioned); ok {
			pos, _ = at.Position()
		}
		out <- polled{rs, err, held, took, pos}
	}(p.a, p.out)
}

// answered is an adapter that has been polled.
type answered polled

func (r answered) Poll(context.Context) ([]meter.Reading, error) { return r.rs, r.err }
