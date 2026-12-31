package realchain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/station"
)

// Paced is a Chain that never keeps its caller waiting: a station calls it
// under its own lock, in one loop with every other channel's step, its
// meters and its lanes, so a service that takes a call and never answers
// would stop them all.
//
// Each call runs on its own, bounded by callTimeout. The caller waits for
// it at most callWait and is then told ErrNoAnswer, which a station takes
// as any failed read: it asks again at its next step. The answer is kept
// when it comes, and that next call takes it. A service that made one
// caller wait callWait is slow until a call of it ends within that time:
// nobody waits for it meanwhile. All callers together wait for one service
// at most callWait in every waitEvery, so many calls that are each quick
// enough do not hold a step either.
//
// A service that is slow and does answer is followed from its latest
// answers: a call not answered yet gets the last one to the same question,
// at most answerKeep old. A service that answers in time is never answered
// for, and what a broadcaster said against a transaction is told once: it
// never stands in for the answer to sending it again. A tip read this way can
// be answerKeep behind, no more: past it the call fails, and the gate follows
// its rule for a header source that cannot be read. When the station's steps
// are far apart, an answer is kept for answerPasses steps (Pass) instead.
type Paced struct {
	c    *Chain
	life context.Context // the daemon's: no caller's context ends a call

	mu   sync.Mutex
	svcs [services]service
	asks map[string]*ask
	pass uint64 // the station's steps so far (Pass)
}

// Bounds of a Paced chain.
const (
	// callWait is how long a caller waits for a service that answers.
	callWait = 250 * time.Millisecond
	// waitEvery is the time in which callers wait callWait at most for one
	// service, all calls together.
	waitEvery = 2 * time.Second
	// callTimeout ends a call (a Chain bounds most of its own sooner).
	callTimeout = 30 * time.Second
	// answerKeep is how old an answer may be when it is used, unless it
	// came in one of the last answerPasses steps.
	answerKeep = time.Minute
	// answerPasses is how many steps after the one it came in an answer may
	// be used, whatever its age. A question asked at every step of a slow
	// service is asked in step n, and its answer is taken in n+1; in n+2 it
	// is asked again, and the old answer stands in until the new one is
	// there. A call outlasts one step at most when steps are more than
	// callTimeout/2 apart (closer ones are covered by answerKeep), so the
	// answer comes in n or n+1, and the next one one step later still: three
	// steps, and a question once answered always has an answer. That is
	// what lets a chain of questions, each asked only once the one before
	// is answered, get to its end whatever its length: the longest here is
	// four, a proof (AtomicBEEF), its root, the tip and the blocks on top
	// (ProveDepth).
	answerPasses = 3
	// maxCalls is the most calls out to one service at a time.
	maxCalls = 64
	// maxAnswers bounds the answers kept.
	maxAnswers = 4096
)

// ErrNoAnswer is a service that has not answered yet. Ask again.
var ErrNoAnswer = fmt.Errorf("realchain: %w", station.ErrNotAnswered)

// ErrAgain is a broadcaster that did not take the transaction, was asked
// again and has not answered yet.
var ErrAgain = fmt.Errorf("realchain: %w", station.ErrAskedAgain)

const (
	headerSource = iota
	broadcaster
	chainView
	services
)

var serviceName = [services]string{"the header source", "the broadcaster", "the chain view"}

type service struct {
	slow   bool // no caller waits for it
	out    int  // calls out
	since  time.Time
	waited time.Duration // by its callers since then
}

// waitLocked is how long a caller may wait for s now.
func (s *service) waitLocked() time.Duration {
	if s.slow {
		return 0
	}
	if time.Since(s.since) >= waitEvery {
		s.since, s.waited = time.Now(), 0
	}
	return callWait - s.waited
}

// ask is one question: the call out for it, if any, and its last answer.
type ask struct {
	out chan struct{} // closed when the call out has ended; nil for none
	at  time.Time     // when the last answer came; zero for none
	in  uint64        // the step it came in
	new bool          // no caller has had it
	val any
	err error
}

// Pace is c for a station that must not wait; its calls end with life.
func Pace(life context.Context, c *Chain) *Paced {
	return &Paced{c: c, life: life, asks: map[string]*ask{}}
}

// Pass implements station.Passer: a step of the station begins.
func (p *Paced) Pass() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pass++
}

// usableLocked reports whether a's last answer may be used: it is at most
// answerKeep old, or it came in one of the last answerPasses steps.
func (p *Paced) usableLocked(a *ask) bool {
	return !a.at.IsZero() && (time.Since(a.at) <= answerKeep || (a.in > 0 && a.in+answerPasses >= p.pass))
}

// call asks service svc the question key names, by running f.
func (p *Paced) call(ctx context.Context, svc int, key string, f func(context.Context) (any, error)) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err // nothing is started for a caller that is stopping
	}
	p.mu.Lock()
	a := p.asks[key]
	if a == nil {
		a = &ask{}
		p.dropLocked()
		p.asks[key] = a
	}
	if a.new && p.usableLocked(a) {
		defer p.mu.Unlock()
		a.new = false
		return a.val, a.err
	}
	s := &p.svcs[svc]
	if a.out == nil && s.out < maxCalls {
		a.out = make(chan struct{})
		s.out++
		go p.run(svc, a, a.out, f)
	}
	out, wait := a.out, s.waitLocked()
	p.mu.Unlock()
	from := time.Now()
	if out != nil && wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-out:
		case <-t.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if out != nil {
		waited := time.Since(from)
		s.waited += waited
		select {
		case <-out:
			a.new = false
			return a.val, a.err
		default:
			s.slow = s.slow || waited >= callWait
		}
	}
	if p.usableLocked(a) {
		if svc == broadcaster && a.err != nil && !errors.Is(a.err, ErrNoAnswer) {
			// Asked again: what it said before may be over (it takes a
			// transaction it refused, or its error was its own).
			return nil, fmt.Errorf("%w: %s", ErrAgain, serviceName[svc])
		}
		return a.val, a.err
	}
	return nil, fmt.Errorf("%w: %s", ErrNoAnswer, serviceName[svc])
}

// run is one call, on its own.
func (p *Paced) run(svc int, a *ask, out chan struct{}, f func(context.Context) (any, error)) {
	ctx, cancel := context.WithTimeout(p.life, callTimeout)
	defer cancel()
	from := time.Now()
	val, err := f(ctx)
	if err != nil && ctx.Err() != nil {
		err = fmt.Errorf("%w: %s: %w", ErrNoAnswer, serviceName[svc], err) // cut off, not refused
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	s := &p.svcs[svc]
	s.out--
	if time.Since(from) <= callWait {
		s.slow = false
	}
	a.val, a.err, a.at, a.in, a.new, a.out = val, err, time.Now(), p.pass, true, nil
	close(out)
}

// dropLocked keeps the answers bounded: those too old to use go, and past
// maxAnswers any that no call is out for.
func (p *Paced) dropLocked() {
	if len(p.asks) < maxAnswers {
		return
	}
	for k, a := range p.asks {
		if a.out == nil && !p.usableLocked(a) {
			delete(p.asks, k)
		}
	}
	for k, a := range p.asks {
		if len(p.asks) < maxAnswers {
			return
		}
		if a.out == nil {
			delete(p.asks, k)
		}
	}
}

// CurrentHeight implements chaintracker.ChainTracker.
func (p *Paced) CurrentHeight(ctx context.Context) (uint32, error) {
	v, err := p.call(ctx, headerSource, "tip", func(ctx context.Context) (any, error) { return p.c.CurrentHeight(ctx) })
	h, _ := v.(uint32)
	return h, err
}

// IsValidRootForHeight implements chaintracker.ChainTracker.
func (p *Paced) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if root == nil {
		return false, nil
	}
	r := *root
	v, err := p.call(ctx, headerSource, "root "+at(height)+r.String(), func(ctx context.Context) (any, error) {
		return p.c.IsValidRootForHeight(ctx, &r, height)
	})
	ok, _ := v.(bool)
	return ok, err
}

// ProveDepth implements settle.DepthProver.
func (p *Paced) ProveDepth(ctx context.Context, height, depth uint32, root chainhash.Hash) error {
	_, err := p.call(ctx, headerSource, "depth "+at(height)+at(depth)+root.String(), func(ctx context.Context) (any, error) {
		return nil, p.c.ProveDepth(ctx, height, depth, root)
	})
	return err
}

// HeaderTime implements station.HeaderTimer.
func (p *Paced) HeaderTime(ctx context.Context, height uint32) (time.Time, error) {
	v, err := p.call(ctx, headerSource, "time "+at(height), func(ctx context.Context) (any, error) { return p.c.HeaderTime(ctx, height) })
	t, _ := v.(time.Time)
	return t, err
}

// Submit implements station.Chain. The same transaction may be sent again
// (Chain.Submit), so an answer that came late loses nothing.
func (p *Paced) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	id := chainhash.DoubleHashH(raw)
	raw = bytes.Clone(raw)
	v, err := p.call(ctx, broadcaster, "submit "+id.String(), func(ctx context.Context) (any, error) { return p.c.Submit(ctx, raw) })
	if h, ok := v.(chainhash.Hash); ok {
		return h, err
	}
	return id, err
}

// AtomicBEEF implements station.Chain.
func (p *Paced) AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	v, err := p.call(ctx, chainView, "beef "+txid.String(), func(ctx context.Context) (any, error) { return p.c.AtomicBEEF(ctx, txid) })
	b, _ := v.([]byte)
	return bytes.Clone(b), err
}

// SpentBy implements station.SpendView.
func (p *Paced) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	v, err := p.call(ctx, chainView, "spent "+op.Txid.String()+"."+at(op.Index), func(ctx context.Context) (any, error) { return p.c.SpentBy(ctx, op) })
	tx, _ := v.(*transaction.Transaction)
	if tx != nil {
		tx = tx.ShallowClone() // each caller its own
	}
	return tx, err
}

// Mine refuses, as Chain does.
func (p *Paced) Mine(ctx context.Context, n int) (uint32, error) { return p.c.Mine(ctx, n) }

// Remember implements station.Rememberer.
func (p *Paced) Remember(tx *transaction.Transaction) { p.c.Remember(tx) }

func at(n uint32) string { return strconv.FormatUint(uint64(n), 10) + " " }

var (
	_ station.Chain       = (*Paced)(nil)
	_ station.HeaderTimer = (*Paced)(nil)
	_ station.SpendView   = (*Paced)(nil)
	_ station.Rememberer  = (*Paced)(nil)
	_ station.Passer      = (*Paced)(nil)
)
