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

// alikeTest marks a case that differs from the others of its table in values
// only, and runs the same code in the same goroutines: the race detector gets
// the others. CI runs every case in the job without -race.
func alikeTest(t *testing.T) {
	t.Helper()
	if raceOn {
		t.Skip("a case like the others: run without -race")
	}
}
