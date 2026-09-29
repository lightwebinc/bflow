package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/sigbackend"
)

// TestSimulation runs the whole end-to-end scenario and requires every
// invariant to hold.
func TestSimulation(t *testing.T) {
	if testing.Short() {
		t.Skip("the end-to-end run takes seconds")
	}
	sigbackend.InstallDefault()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	rep, err := Run(ctx, Options{Periods: 14, Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	rep.Print(&out)
	if len(rep.Failures) > 0 {
		t.Fatalf("invariants failed:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "RESULT: PASS") || len(rep.Checks) < 25 {
		t.Fatalf("report:\n%s", out.String())
	}
}
