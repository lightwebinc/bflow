package station

import "testing"

// sizeTest marks a test of sizes (many flows, many periods): it runs the
// same few goroutines as the others, only for longer, so it is left out under
// the race detector. CI runs it in the job without -race.
func sizeTest(t *testing.T) {
	t.Helper()
	if raceOn {
		t.Skip("a test of sizes: run without -race")
	}
}
