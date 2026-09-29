package lane

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bflow/internal/labchain"
)

// Per-connection defaults (PoC parameters, not frozen).
const (
	DefaultIdle      = 10 * time.Minute
	DefaultOutbox    = 256
	DefaultBadBudget = 16
	DefaultMaxConns  = 64
	writeTimeout     = 30 * time.Second
)

// Connection errors, testable with errors.Is.
var (
	ErrNotLoopback = labchain.ErrNotLoopback
	ErrClosed      = errors.New("lane: connection closed")
	ErrOutboxFull  = errors.New("lane: outbox full")
	ErrBudget      = errors.New("lane: connection bad-message budget exhausted")
	ErrTooMany     = errors.New("lane: too many connections")
)

// Limits are one connection's bounds.
type Limits struct {
	MaxFrame  int           // frame bound, default DefaultMaxFrame
	Idle      time.Duration // read deadline between frames, default DefaultIdle
	Outbox    int           // queued outgoing frames, default DefaultOutbox
	BadBudget int           // refusals not attributable to a channel before the connection closes, default DefaultBadBudget
}

func (l Limits) withDefaults() Limits {
	if l.MaxFrame <= 0 {
		l.MaxFrame = DefaultMaxFrame
	}
	if l.MaxFrame < MinFrame {
		l.MaxFrame = MinFrame
	}
	if l.Idle <= 0 {
		l.Idle = DefaultIdle
	}
	if l.Outbox <= 0 {
		l.Outbox = DefaultOutbox
	}
	if l.BadBudget <= 0 {
		l.BadBudget = DefaultBadBudget
	}
	return l
}

// Session is the seam BRC-103/104 fills (package doc): a mutually
// authenticated session carries the same envelopes as general messages.
// Conn is the PoC's loopback implementation.
type Session interface {
	Send(e *Envelope) error
	Recv() (*Envelope, []byte, error)
	Fault() error
	Close() error
}

// Conn is one lane connection: framed envelopes both ways, a bounded outbox
// drained by its own writer (so a handler that sends while holding its
// station's lock never blocks on the peer), an idle read deadline, and a
// bad-message budget. Safe for concurrent use.
type Conn struct {
	c      net.Conn
	lim    Limits
	out    chan []byte
	done   chan struct{}
	once   sync.Once
	bad    atomic.Int64
	werr   atomic.Value
	closed atomic.Bool

	queued, written, handled atomic.Uint64
}

// Stats counts a connection's frames: queued by Send, written by the writer,
// and handled (MarkHandled by the reader's owner, or a frame Recv refused).
// Two connected ends are quiescent when each end's Written equals the
// other's Handled and nothing is queued unwritten.
type Stats struct {
	Queued, Written, Handled uint64
}

// Stats returns the connection's counters.
func (c *Conn) Stats() Stats {
	return Stats{Queued: c.queued.Load(), Written: c.written.Load(), Handled: c.handled.Load()}
}

// MarkHandled records that a received envelope has been fully processed.
func (c *Conn) MarkHandled() { c.handled.Add(1) }

// NewConn wraps an established connection.
func NewConn(c net.Conn, lim Limits) *Conn {
	lim = lim.withDefaults()
	cn := &Conn{c: c, lim: lim, out: make(chan []byte, lim.Outbox), done: make(chan struct{})}
	go cn.writer()
	return cn
}

func (c *Conn) writer() {
	for {
		select {
		case <-c.done:
			return
		case b := <-c.out:
			_ = c.c.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := WriteFrame(c.c, b, c.lim.MaxFrame); err != nil {
				c.werr.Store(err)
				_ = c.Close()
				return
			}
			c.written.Add(1)
		}
	}
}

// Send queues a signed envelope. It never blocks: a full outbox is an error.
func (c *Conn) Send(e *Envelope) error {
	if c.closed.Load() {
		return ErrClosed
	}
	b, err := e.Encode()
	if err != nil {
		return err
	}
	if len(b) > c.lim.MaxFrame {
		return fmt.Errorf("%w: %d bytes", ErrFrameTooLarge, len(b))
	}
	c.queued.Add(1)
	select {
	case c.out <- b:
		return nil
	case <-c.done:
		c.queued.Add(^uint64(0))
		return ErrClosed
	default:
		c.queued.Add(^uint64(0))
		return ErrOutboxFull
	}
}

// Recv reads and decodes the next envelope (frame bound before allocation,
// then Decode). It returns the envelope and its frame bytes (the canonical
// signed envelope, kept as evidence). A frame that does not decode counts
// against the bad-message budget and is returned as an error; the caller
// decides whether to continue.
func (c *Conn) Recv() (*Envelope, []byte, error) {
	if c.closed.Load() {
		return nil, nil, ErrClosed
	}
	_ = c.c.SetReadDeadline(time.Now().Add(c.lim.Idle))
	b, err := ReadFrame(c.c, c.lim.MaxFrame)
	if err != nil {
		_ = c.Close()
		return nil, nil, err
	}
	e, err := Decode(b, c.lim.MaxFrame)
	if err != nil {
		c.handled.Add(1)
		if ferr := c.Fault(); ferr != nil {
			return nil, nil, ferr
		}
		return nil, nil, err
	}
	return e, b, nil
}

// Fault counts one refusal against the connection (design 3.4: a refusal
// whose envelope does not verify is not the payer's, so it counts here,
// never against the channel). It closes the connection and returns
// ErrBudget once the budget is spent.
func (c *Conn) Fault() error {
	if c.bad.Add(1) >= int64(c.lim.BadBudget) {
		_ = c.Close()
		return ErrBudget
	}
	return nil
}

// Close closes the connection; queued frames are dropped.
func (c *Conn) Close() error {
	var err error
	c.once.Do(func() {
		c.closed.Store(true)
		close(c.done)
		err = c.c.Close()
	})
	return err
}

// Done is closed when the connection is.
func (c *Conn) Done() <-chan struct{} { return c.done }

// RemoteAddr is the peer's address.
func (c *Conn) RemoteAddr() net.Addr { return c.c.RemoteAddr() }

// Listener is a loopback-only lane listener with a connection bound.
type Listener struct {
	ln    net.Listener
	lim   Limits
	max   int64
	count atomic.Int64
}

// Listen opens a lane listener. Anything but a loopback IP literal is
// refused: the PoC lane never leaves the host (design 1.6).
func Listen(addr string, lim Limits, maxConns int) (*Listener, error) {
	ln, err := labchain.Listen(addr)
	if err != nil {
		return nil, err
	}
	if maxConns <= 0 {
		maxConns = DefaultMaxConns
	}
	return &Listener{ln: ln, lim: lim, max: int64(maxConns)}, nil
}

// Addr is the bound address.
func (l *Listener) Addr() net.Addr { return l.ln.Addr() }

// Accept waits for the next connection within the connection bound; a
// connection above it is closed at once and Accept keeps waiting.
func (l *Listener) Accept() (*Conn, error) {
	for {
		c, err := l.ln.Accept()
		if err != nil {
			return nil, err
		}
		if l.count.Add(1) > l.max {
			l.count.Add(-1)
			_ = c.Close()
			continue
		}
		cn := NewConn(c, l.lim)
		go func() {
			<-cn.Done()
			l.count.Add(-1)
		}()
		return cn, nil
	}
}

// Close stops listening.
func (l *Listener) Close() error { return l.ln.Close() }

// Dial connects to a loopback lane listener.
func Dial(ctx context.Context, addr string, lim Limits) (*Conn, error) {
	if err := labchain.CheckLoopback(addr); err != nil {
		return nil, err
	}
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return NewConn(c, lim), nil
}
