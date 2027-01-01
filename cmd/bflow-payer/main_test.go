package main

import (
	"context"
	"errors"
	"testing"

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
