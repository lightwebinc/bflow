package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lightwebinc/bflow/internal/station"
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
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"hash":"%064x","height":900,"known":true}`, 7)
	}))
	defer hs.Close()
	services := []string{"-settle", "arcade:http://127.0.0.1:1", "-chain-view", "asset:http://127.0.0.1:1", "-header-source"}
	real := append(slices.Clone(services), hs.URL)
	down := append(slices.Clone(services), "http://127.0.0.1:1")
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
		{[]string{"-lab-key", "x", "-state", missing, "-every", "-1m"}, 2, "-every"},
		{[]string{"-lab-key", "x", "-state", missing, "-state", missing, "-periods", "1-2"}, 2, "one -state"},
		{[]string{"-lab-key", "x", "-state", missing, "-periods", "3-2"}, 2, "-periods"},
		{[]string{"-lab-key", "x", "-state", missing, "-txid", "ab"}, 2, "-txid needs -periods"},
		{[]string{"-lab-key", "x", "-state", missing}, 1, "none.json"},
		// A real chain, with the rules of the other commands.
		{[]string{"-key-file", "k", "-state", missing, "-settle", "arcade:http://127.0.0.1:1"}, 2, "-settle needs -header-source"},
		{[]string{"-key-file", "k", "-state", missing, "-header-source", hs.URL}, 2, "-header-source needs -settle and -chain-view"},
		{[]string{"-key-file", "k", "-state", missing, "-header-source", hs.URL, "-chain", "127.0.0.1:1"}, 2, "not both"},
		{[]string{"-key-file", "k", "-state", missing, "-header-source", hs.URL, "-lab-mine"}, 2, "not mined on demand"},
		{append([]string{"-lab-key", "x", "-state", missing}, real...), 2, "allowed only with -regtest"},
		{append([]string{"-lab-key", "x", "-state", missing, "-regtest"}, real...), 1, "none.json"},
		{append([]string{"-lab-key", "x", "-state", missing, "-regtest"}, down...), 2, "header source"},
	} {
		var out, log bytes.Buffer
		if code := run(context.Background(), c.args, &out, &log); code != c.code || !strings.Contains(log.String(), c.want) {
			t.Fatalf("%v: exit %d: %s", c.args, code, log.String())
		}
	}
}

// TestRepeatAfterTheLast: the next sweep starts the interval after the last
// one ended, also when that one took longer than the interval, and none
// starts once it is stopped.
func TestRepeatAfterTheLast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		var starts []time.Duration
		from := time.Now()
		repeat(ctx, 10*time.Minute, func() {
			starts = append(starts, time.Since(from))
			if len(starts) == 3 {
				stop()
				return
			}
			time.Sleep(25 * time.Minute)
		})
		if want := []time.Duration{0, 35 * time.Minute, 70 * time.Minute}; !slices.Equal(starts, want) {
			t.Fatalf("sweeps at %v, want %v", starts, want)
		}
	})
}

// paidFile is the state file of a net-settle payer half with periods the peer
// paid, as v0.11.0 wrote it.
func paidFile(t *testing.T) string {
	t.Helper()
	f, err := os.Open("../../internal/station/testdata/v0.11.0-net.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Files map[string]string `json:"files"`
	}
	if err := json.NewDecoder(z).Decode(&fixture); err != nil {
		t.Fatal(err)
	}
	// v0.11.0 left net_paid, the channel the tokens were paid on, to the next
	// start of the station.
	body := strings.Replace(fixture.Files["b-a-payer.json"], `"snap":{`, `"snap":{"net_paid":"`+strings.Repeat("ab", 32)+`",`, 1)
	path := filepath.Join(t.TempDir(), "half.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if refs, err := station.Tokens(path); err != nil || len(refs) == 0 {
		t.Fatalf("%d tokens: %v", len(refs), err)
	}
	return path
}

// TestSweepNoAnswer: with a chain that gives no answer the sweep does not
// pass for one with nothing to do: status 3. A chain that answers and does
// not have the tokens is status 0.
func TestSweepNoAnswer(t *testing.T) {
	state := paidFile(t)
	var down atomic.Bool
	chain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if down.Load() {
			http.Error(w, "down", http.StatusBadGateway)
			return
		}
		_, _ = io.WriteString(w, `{"known":false}`)
	}))
	defer chain.Close()
	for _, d := range []bool{false, true} {
		down.Store(d)
		want := map[bool]int{false: 0, true: 3}[d]
		var out, log bytes.Buffer
		code := run(t.Context(), []string{"-lab-key", "x", "-state", state, "-chain", strings.TrimPrefix(chain.URL, "http://")}, &out, &log)
		if code != want || strings.Contains(log.String(), "could not be checked") != d || strings.Contains(out.String(), `"unchecked"`) != d {
			t.Fatalf("down %v: exit %d, want %d: %s", d, code, want, log.String())
		}
	}
}
