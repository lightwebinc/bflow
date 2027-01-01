package realchain

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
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

// slowAnswer is longer than any caller waits.
const slowAnswer = callWait + 50*time.Millisecond

// age makes every answer p holds d older, as d between two steps does.
func age(p *Paced, d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range p.asks {
		if !a.at.IsZero() {
			a.at = a.at.Add(-d)
		}
	}
}

// TestPacedLongSteps: a service slower than a caller waits is read by the
// step after the one that asked, however far apart the steps are, also
// when one step asks many questions or each question needs the answer to
// the one before; an answer more than answerPasses steps and answerKeep old
// is not used.
func TestPacedLongSteps(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	defer stop()
	n := newNetwork(t, 91)
	_, _ = n.c.Mine()
	hs := &lagging{t: n.c.Tracker(), slow: slowAnswer}
	p := Pace(life, chainOver(n, hs))
	const questions = 40
	step := func() (tip bool, got int) {
		p.Pass()
		_, err := p.CurrentHeight(life)
		for i := uint32(0); i < questions; i++ {
			if _, err := p.IsValidRootForHeight(life, &chainhash.Hash{byte(i)}, 1); err == nil {
				got++
			}
		}
		return err == nil, got
	}
	settled := func() {
		t.Helper()
		for end := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			p.mu.Lock()
			out := p.svcs[headerSource].out
			p.mu.Unlock()
			if out == 0 {
				return
			}
			if time.Now().After(end) {
				t.Fatal("the calls do not end")
			}
		}
	}
	if tip, got := step(); tip || got != 0 {
		t.Fatalf("answered at once: %v, %d", tip, got)
	}
	// One step asks, the next takes the answers.
	for i := 0; i < 2; i++ {
		settled()
		age(p, answerKeep+time.Second)
		if tip, got := step(); !tip || got != questions {
			t.Fatalf("the step after: tip read %v, %d of %d questions answered", tip, got, questions)
		}
		age(p, answerKeep+time.Second)
		step()
	}
	settled()
	age(p, answerKeep+time.Second)
	for i := 0; i < answerPasses; i++ {
		p.Pass() // steps that asked nothing
	}
	if tip, got := step(); tip || got != 0 {
		t.Fatalf("answers of an older step are used: %v, %d", tip, got)
	}
	// A chain of questions as long as the longest there is, each asked only
	// when the one before is answered: every step gets one link further, and
	// from the end of the chain on every step has all of it.
	for _, apart := range []time.Duration{10 * time.Second, 30 * time.Second, 31 * time.Second, 35 * time.Second, 40 * time.Second, answerKeep + time.Second} {
		const links = 4
		for i := 0; i < 3*links; i++ {
			settled()
			age(p, apart)
			p.Pass()
			got := 0
			for got < links {
				if _, err := p.HeaderTime(life, uint32(apart/time.Second)*links+uint32(got)); errors.Is(err, ErrNoAnswer) {
					break
				}
				got++
			}
			if got < min(i, links) {
				t.Fatalf("steps %s apart: step %d gets %d of %d links", apart, i, got, links)
			}
		}
	}
}

var _ station.Chain = (*Paced)(nil)

// askedAgain reports whether err says the broadcaster was asked again and had
// answered last before.
func askedAgain(err, last error) bool {
	e := station.ErrAskedAgain{}
	return errors.As(err, &e) && errors.Is(e.Last, last)
}

// TestPacedRefusalToldOnce: what the broadcaster said against a transaction
// is told once. Sent again, the transaction has no verdict until the
// broadcaster answers, and then the new answer counts.
func TestPacedRefusalToldOnce(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	defer stop()
	p := Pace(life, chainOver(newNetwork(t, 60), &lagging{}))
	refused := errors.New("refused")
	answer := func(err error) func(context.Context) (any, error) {
		return func(context.Context) (any, error) { return nil, err }
	}
	hang := make(chan struct{})
	slow := func(context.Context) (any, error) { <-hang; return nil, nil }
	if _, err := p.call(life, broadcaster, "k", answer(refused)); !errors.Is(err, refused) {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := p.call(life, broadcaster, "k", slow); !askedAgain(err, refused) || !errors.Is(err, station.ErrNotAnswered) || errors.Is(err, refused) {
			t.Fatalf("asked again: %v", err)
		}
	}
	close(hang)
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		_, err := p.call(life, broadcaster, "k", answer(nil))
		if err == nil {
			break
		}
		if errors.Is(err, refused) || time.Now().After(end) {
			t.Fatalf("after it was taken: %v", err)
		}
	}
}

// TestPacedRefusalsInOneStep: two transactions refused at every ask by a
// broadcaster slower than a step waits, first asked in different steps: from
// then on every step shows the last answer of both.
func TestPacedRefusalsInOneStep(t *testing.T) {
	p := Pace(t.Context(), chainOver(newNetwork(t, 61), &lagging{}))
	refused := errors.New("refused")
	slow := func(context.Context) (any, error) { time.Sleep(slowAnswer); return nil, refused }
	ask := func(k string) bool {
		_, err := p.call(t.Context(), broadcaster, k, slow)
		return errors.Is(err, refused) || askedAgain(err, refused)
	}
	_ = ask("warm") // slow from here
	time.Sleep(2 * callWait)
	for i := 0; i < 8; i++ {
		p.Pass()
		if a, b := ask("try 1"), i > 0 && ask("try 2"); i > 1 && (!a || !b) {
			t.Fatalf("step %d: try 1 refused %v, try 2 refused %v", i, a, b)
		}
		time.Sleep(2 * callWait)
	}
}
