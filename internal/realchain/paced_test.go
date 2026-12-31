package realchain

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/station"
)

// TestPaced: a service that answers is followed at once; one that hangs
// holds a caller once and briefly, its last answer is used for a short
// time, its late answer is taken by the next call, and it is waited for
// again once it answers in time.
func TestPaced(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	defer stop()
	n := newNetwork(t, 57)
	hs := &lagging{t: n.c.Tracker()}
	p := Pace(life, chainOver(n, hs))
	mine := func() uint32 { _, _ = n.c.Mine(); return n.c.Height() }
	h := mine()
	for i := 0; i < 3; i++ {
		if got, err := p.CurrentHeight(life); err != nil || got != h {
			t.Fatalf("tip %d, want %d: %v", got, h, err)
		}
		h = mine()
	}
	if got, err := p.CurrentHeight(life); err != nil || got != h {
		t.Fatalf("tip %d, want %d: %v", got, h, err)
	}
	// It hangs: many calls, one short wait; the last answer stands in.
	hang := make(chan struct{})
	hs.set(func() { hs.hang = hang })
	next := mine()
	from := time.Now()
	for i := 0; i < 1000; i++ {
		if got, err := p.CurrentHeight(life); err != nil || got != h {
			t.Fatalf("tip while it hangs %d, want the last answer %d: %v", got, h, err)
		}
	}
	if took := time.Since(from); took > 5*callWait {
		t.Fatalf("1000 calls to a hung service took %s", took)
	}
	if p.svcs[headerSource].out != 1 {
		t.Fatalf("%d calls out for one question", p.svcs[headerSource].out)
	}
	// An answer too old is not used: the source cannot be read.
	p.mu.Lock()
	p.asks["tip"].at = time.Now().Add(-answerKeep - time.Second)
	p.mu.Unlock()
	if _, err := p.CurrentHeight(life); !errors.Is(err, ErrNoAnswer) {
		t.Fatalf("a tip older than %s: %v", answerKeep, err)
	}
	// The other services go on.
	if _, err := p.SpentBy(life, transaction.Outpoint{}); errors.Is(err, ErrNoAnswer) {
		t.Fatalf("the chain view: %v", err)
	}
	// Many questions at once are bounded.
	for i := uint32(0); i < 3*maxCalls; i++ {
		_, _ = p.HeaderTime(life, i)
	}
	p.mu.Lock()
	out := p.svcs[headerSource].out
	p.mu.Unlock()
	if out > maxCalls {
		t.Fatalf("%d calls out", out)
	}
	close(hang)
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		if got, err := p.CurrentHeight(life); err == nil && got == next {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the source answers again and is not followed")
		}
	}
	// A caller that is stopping starts nothing.
	dead, end := context.WithCancel(life)
	end()
	if _, err := p.CurrentHeight(dead); !errors.Is(err, context.Canceled) {
		t.Fatalf("a stopped caller: %v", err)
	}
}

// TestPacedLongCall: a caller's own context does not end a call, the
// daemon's does.
func TestPacedLongCall(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	n := newNetwork(t, 58)
	n.set(func() { n.hangSubmit = make(chan struct{}) })
	p := Pace(life, chainOver(n, &lagging{t: n.c.Tracker()}))
	tx, _ := spendOf(t, n, "long call")
	p.Remember(tx)
	req, done := context.WithTimeout(life, 20*time.Millisecond)
	defer done()
	if _, err := p.Submit(req, tx.Bytes()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a short request: %v", err)
	}
	out := func() int { p.mu.Lock(); defer p.mu.Unlock(); return p.svcs[broadcaster].out }
	if out() != 1 {
		t.Fatal("the call ended with its caller")
	}
	stop()
	for end := time.Now().Add(10 * time.Second); out() != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the call outlives the daemon")
		}
	}
}

// TestPacedKeepsAnswersBounded: what the chain was asked does not pile up.
func TestPacedKeepsAnswersBounded(t *testing.T) {
	n := newNetwork(t, 59)
	p := Pace(context.Background(), chainOver(n, &lagging{t: n.c.Tracker()}))
	for i := uint32(0); i < maxAnswers+500; i++ {
		_, _ = p.HeaderTime(context.Background(), i)
	}
	if len(p.asks) > maxAnswers {
		t.Fatalf("%d answers kept", len(p.asks))
	}
}

var _ station.Chain = (*Paced)(nil)
