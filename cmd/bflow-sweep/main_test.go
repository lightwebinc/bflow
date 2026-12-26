package main

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// TestSweepFlags: no -state, a bad -to and two keys are bad flags (2); a
// state file that cannot be read is 1. The sweep itself is
// internal/sweep's TestSweep.
func TestSweepFlags(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "none.json")
	for _, c := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"-lab-key", "x"}, 2, "-state is required"},
		{[]string{"-lab-key", "x", "-state", missing, "-to", "zz"}, 2, "-to"},
		{[]string{"-lab-key", "x", "-key-file", "k", "-state", missing}, 2, "not both"},
		{[]string{"-lab-key", "x", "-state", missing}, 1, "none.json"},
	} {
		var out, log bytes.Buffer
		if code := run(context.Background(), c.args, &out, &log); code != c.code || !strings.Contains(log.String(), c.want) {
			t.Fatalf("%v: exit %d: %s", c.args, code, log.String())
		}
	}
}
