package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/station"
)

// fakeChannel is a channel whose first close is dropped.
type fakeChannel struct {
	in    station.Info
	err   error
	asked int
}

func (f *fakeChannel) Info() station.Info { return f.in }

func (f *fakeChannel) Close(context.Context, string) error {
	f.asked++
	if f.err == nil {
		f.in.Closing = true
	}
	return f.err
}

// TestCloseAskedUntilClosed: -close-after asks for the close again while the
// channel is open and no close is under way, whatever it was told before.
func TestCloseAskedUntilClosed(t *testing.T) {
	c, ch := &closer{}, &fakeChannel{err: errors.New("lane: connection closed")}
	ask := func(want int) {
		t.Helper()
		c.ask(t.Context(), ch)
		if ch.asked != want {
			t.Fatalf("asked %d times, want %d", ch.asked, want)
		}
	}
	ask(1)
	ch.err = station.ErrNotYet
	ask(2)
	ch.err = nil
	ask(3)
	ask(3) // under way
	ch.in.Closing = false
	ask(4) // the station dropped it
	ch.in.Closing, ch.in.Closed = false, true
	ask(4)
}

// TestCreditWait: a closed channel ends the payer at once when nothing is
// due; with credit due it runs on until the credit is back, or for
// -credit-wait, and then says so with a status of its own.
func TestCreditWait(t *testing.T) {
	t0 := time.Unix(1_800_000_000, 0)
	due, none := station.Info{Closed: true, CreditDueSat: 4056}, station.Info{Closed: true}
	w := &creditWaiter{limit: time.Hour}
	if line, code, done := w.closed(none, t0); !done || code != 0 || line == "" {
		t.Fatalf("nothing due: %q %d %v", line, code, done)
	}
	if line, _, done := w.closed(due, t0); done || !strings.Contains(line, "4056 sat") || !strings.Contains(line, "-credit-wait") {
		t.Fatalf("first: %q %v", line, done)
	}
	if line, _, done := w.closed(due, t0.Add(time.Hour-1)); done || line != "" {
		t.Fatalf("waiting: %q %v", line, done)
	}
	if line, code, done := w.closed(due, t0.Add(time.Hour)); !done || code != exitCreditDue || !strings.Contains(line, "4056 sat") || !strings.Contains(line, "written it off") {
		t.Fatalf("over: %q %d %v", line, code, done)
	}
	if line, code, done := w.closed(none, t0.Add(2*time.Hour)); !done || code != 0 || line == "" {
		t.Fatalf("back after all: %q %d %v", line, code, done)
	}
	if _, code, done := (&creditWaiter{}).closed(due, t0); !done || code != exitCreditDue {
		t.Fatalf("-credit-wait 0: %d %v", code, done)
	}
}
