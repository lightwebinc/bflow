package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/internal/sweep"
)

// TestSweepLog: the sweep log is made 0600 and appended one synced JSON
// line per sweep; a log readable by others is refused.
func TestSweepLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sweep.log")
	for i := 0; i < 2; i++ {
		if err := appendLog(path, sweep.Result{Txid: "t", KeyID: "k", InSat: 10, OutSat: 9, FeeSat: 1}); err != nil {
			t.Fatal(err)
		}
	}
	b, _ := os.ReadFile(path)
	fi, _ := os.Stat(path)
	if strings.Count(string(b), "\n") != 2 || !strings.Contains(string(b), `"key_id":"k"`) || fi.Mode().Perm() != 0o600 {
		t.Fatalf("log %v: %s", fi.Mode(), b)
	}
	_ = os.Chmod(path, 0o644)
	if err := appendLog(path, sweep.Result{}); err == nil {
		t.Fatal("a log readable by others taken")
	}
}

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
		{[]string{"-lab-key", "x", "-state", missing, "-fee-per-kb", "0"}, 2, "1 to 100000"},
		{[]string{"-lab-key", "x", "-state", missing, "-fee-per-kb", "100001"}, 2, "1 to 100000"},
		{[]string{"-lab-key", "x", "-state", missing, "-fee-per-kb", "18446744073709551615"}, 2, "1 to 100000"},
		{[]string{"-lab-key", "x", "-state", missing, "-min-conf", "0"}, 2, "-min-conf"},
		{[]string{"-lab-key", "x", "-state", missing, "-state", missing, "-periods", "1-2"}, 2, "one -state"},
		{[]string{"-lab-key", "x", "-state", missing, "-periods", "3-2"}, 2, "-periods"},
		{[]string{"-lab-key", "x", "-state", missing, "-txid", "ab"}, 2, "-txid needs -periods"},
		{[]string{"-lab-key", "x", "-state", missing}, 1, "none.json"},
	} {
		var out, log bytes.Buffer
		if code := run(context.Background(), c.args, &out, &log); code != c.code || !strings.Contains(log.String(), c.want) {
			t.Fatalf("%v: exit %d: %s", c.args, code, log.String())
		}
	}
}
