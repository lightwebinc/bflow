package station

import (
	"errors"
	"strings"
	"testing"
)

// TestRefuseClosedState: the state file of an open channel is not refused;
// once the channel has closed it is, naming the file and the channel and
// pointing to a new -state path.
func TestRefuseClosedState(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	path := r.pcfg.StatePath
	if err := RefuseClosedState(path); err != nil {
		t.Fatalf("open channel: %v", err)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.step()
	if !r.payer.Info().Closed {
		t.Fatalf("payer not closed: %+v", r.payer.Info())
	}
	err := RefuseClosedState(path)
	if !errors.Is(err, ErrChannelClosed) {
		t.Fatalf("closed channel: %v", err)
	}
	for _, want := range []string{path, r.payer.Channel().String(), "closed", "new -state path"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("message %q does not say %q", err, want)
		}
	}
	if err := RefuseClosedState(path + ".missing"); err == nil || errors.Is(err, ErrChannelClosed) {
		t.Fatalf("missing file: %v", err)
	}
}
