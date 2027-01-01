package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestMeterCannotServeAChannel: a payee with a usage tee and a state
// directory that holds a flow5-v1 channel, taken with another meter, starts
// and runs on, its usage-v1 channel metered; a new flow5-v1 proposal is
// refused, and a usage-v1 one is taken.
func TestMeterCannotServeAChannel(t *testing.T) {
	chain, err := labchain.New(labchain.Options{Seed: 9})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(station.LabChainHandler(chain))
	defer ts.Close()
	chainAddr := strings.TrimPrefix(ts.URL, "http://")
	cl, err := labchain.NewClient(chainAddr)
	if err != nil {
		t.Fatal(err)
	}
	sch, err := station.LoadSchedules(nil)
	if err != nil {
		t.Fatal(err)
	}
	var polls atomic.Int32
	tee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		polls.Add(1)
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer tee.Close()
	payee := keys.LabDeriver("payee")
	// propose proposes as a payer of its own (a payer has few unfunded
	// contracts at once) and returns the answer, a refusal with its reason.
	propose := func(label, schema, addr string) string {
		t.Helper()
		payer := keys.LabDeriver("payer " + label)
		c := summary.ExampleContractV4(label, schema, []string{label}, []string{contract.DirEgress})
		from := time.Now().UTC().Truncate(time.Minute)
		c.EffectiveFrom, c.ExpiresAt = from.Format(time.RFC3339), from.Add(24*time.Hour).Format(time.RFC3339)
		c.Parties.Payer.IdentityKey, c.Parties.Payee.IdentityKey = keys.PubKeyHex(payer.IdentityKey()), keys.PubKeyHex(payee.IdentityKey())
		faucet, err := station.NewFaucetClient(chainAddr)
		if err != nil {
			t.Fatal(err)
		}
		st, err := station.NewPayer(station.Config{Role: contract.RolePayer, Deriver: payer, Schedules: sch, Chain: cl, Contract: c,
			Wallet: &station.LabWallet{D: payer, F: faucet}, Policy: station.Policy{DepositSat: 100_000, RefundBlocks: 144}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		link, err := st.Connect(ctx, addr)
		if err != nil {
			t.Fatal(err)
		}
		defer link.Close()
		if err := st.WaitFor(ctx, func(in station.Info) bool {
			return in.Status != "" && in.Status != station.StatusProposed
		}); err != nil {
			t.Fatal(err)
		}
		for _, e := range st.Events() {
			if strings.Contains(e.Detail, station.RefuseNoMeter) {
				return station.RefuseNoMeter
			}
		}
		return st.Info().Status
	}

	dir := filepath.Join(t.TempDir(), "payee")
	var skew atomic.Int64
	clock := func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
	sv, err := station.NewServer(t.Context(), station.Config{Role: contract.RolePayee, Deriver: payee, Schedules: sch, Chain: cl, Now: clock}, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := sv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	for label, schema := range map[string]string{"link-1": contract.SchemaFlow5V1, "cu_1": contract.SchemaUsageV1} {
		if got := propose(label, schema, sv.Addr()); got != station.StatusAccepted {
			t.Fatalf("%s: %s", schema, got)
		}
	}
	// A meter silent past the hold shows on /metrics until it answers.
	silent := func(n int) {
		t.Helper()
		w := httptest.NewRecorder()
		metrics(sv).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if got := w.Body.String(); strings.Count(got, "bflow_payee_meter_silent{channel=") != 4 || strings.Count(got, "} 1\n") != n {
			t.Fatalf("want %d silent meters: %s", n, got)
		}
	}
	st := sv.Stations()[0]
	st.MeterAnswered(errors.New("refused"))
	silent(0)
	skew.Store(int64(24 * time.Hour))
	st.MeterAnswered(errors.New("refused"))
	silent(1)
	st.MeterAnswered(meter.ErrTeePeriod)
	silent(1)
	if in := st.Info(); in.MeterSilentCause != station.SilentRefused {
		t.Fatalf("cause %q", in.MeterSilentCause)
	}
	st.MeterAnswered(nil)
	silent(0)
	// Silent again when the payee stops: started with no meter it is not.
	st.MeterAnswered(errors.New("refused"))
	skew.Add(int64(24 * time.Hour))
	st.MeterAnswered(errors.New("refused"))
	silent(1)
	sv.Close()

	free := func() string {
		t.Helper()
		ln, err := labchain.Listen("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ln.Close() }()
		return ln.Addr().String()
	}
	addr, web := free(), free()
	// gauges waits until /metrics has n channels without a meter.
	gauges := func(n int) {
		t.Helper()
		got := ""
		for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			resp, err := http.Get("http://" + web + "/metrics")
			if err != nil {
				continue // not listening yet
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if got = string(b); strings.Count(got, "} 1\n") == n && strings.Contains(got, "bflow_payee_no_meter{channel=") {
				return
			}
		}
		t.Fatalf("want %d channels with no meter: %s", n, got)
	}
	done := make(chan int, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		done <- run(ctx, []string{"-lab-key", "payee", "-chain", chainAddr, "-listen", addr, "-http", web, "-state-dir", dir,
			"-tick", "10ms", "-meter", "none"})
	}()
	gauges(0)
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d", code)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	go func() {
		done <- run(ctx, []string{"-lab-key", "payee", "-chain", chainAddr, "-listen", addr, "-http", web, "-state-dir", dir,
			"-tick", "10ms", "-meter", "usage-tee:" + tee.URL + "/v1/usage/tee"})
	}()
	for end := time.Now().Add(time.Minute); polls.Load() < 3; time.Sleep(5 * time.Millisecond) {
		select {
		case code := <-done:
			t.Fatalf("exit %d", code)
		default:
		}
		if time.Now().After(end) {
			t.Fatal("the usage-v1 channel is not metered")
		}
	}
	gauges(1)
	if got := propose("link-2", contract.SchemaFlow5V1, addr); got != station.RefuseNoMeter {
		t.Fatalf("a contract the meter cannot serve: %s", got)
	}
	if got := propose("cu_2", contract.SchemaUsageV1, addr); got != station.StatusAccepted {
		t.Fatalf("a contract the meter serves: %s", got)
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d", code)
	}

	// A meter whose file is not there yet is tried again every step.
	file := filepath.Join(t.TempDir(), "usage.jsonl")
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	go func() {
		done <- run(ctx, []string{"-lab-key", "payee", "-chain", chainAddr, "-listen", addr, "-http", web, "-state-dir", dir,
			"-tick", "10ms", "-meter", "usagerecord:" + file})
	}()
	gauges(3)
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	gauges(1)
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d", code)
	}
}
