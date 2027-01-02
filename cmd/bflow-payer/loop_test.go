package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// rig is a local test chain and a payer's state file with leg 1 funded, made
// by the daemon itself against a payee that is gone since.
type rig struct {
	t     *testing.T
	chain *labchain.Chain
	addr  string // the chain's
	dir   string
	state string
}

// refundBlocks is the daemon's -refund-blocks in these tests.
const refundBlocks = "60"

func newRig(t *testing.T) *rig {
	t.Helper()
	chain, err := labchain.New(labchain.Options{Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(station.LabChainHandler(chain))
	t.Cleanup(ts.Close)
	r := &rig{t: t, chain: chain, addr: strings.TrimPrefix(ts.URL, "http://"), dir: t.TempDir()}
	r.state = filepath.Join(r.dir, "payer.json")

	payer, payee := keys.LabDeriver("payer"), keys.LabDeriver("payee")
	c := summary.ExampleContractV4("bflow-payer test", contract.SchemaUsageV1, []string{"cu_1"}, []string{contract.DirEgress, contract.DirIngress})
	from := time.Now().UTC().Truncate(time.Minute)
	c.EffectiveFrom, c.ExpiresAt = from.Format(time.RFC3339), from.Add(24*time.Hour).Format(time.RFC3339)
	c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(payer.IdentityKey()), Role: c.Parties.Payer.Role}
	c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(payee.IdentityKey()), Role: c.Parties.Payee.Role}
	cb, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	cpath := filepath.Join(r.dir, "contract.json")
	if err := os.WriteFile(cpath, cb, 0o600); err != nil {
		t.Fatal(err)
	}
	cl, err := labchain.NewClient(r.addr)
	if err != nil {
		t.Fatal(err)
	}
	sch, err := station.LoadSchedules(nil)
	if err != nil {
		t.Fatal(err)
	}
	sv, err := station.NewServer(t.Context(), station.Config{Role: contract.RolePayee, Deriver: payee, Schedules: sch, Chain: cl,
		Policy: station.Policy{MineOnBroadcast: true}}, filepath.Join(r.dir, "payee"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	stop := r.start("-contract", cpath, "-payee", sv.Addr())
	r.until("leg 1 funded", func(l map[string]any) bool { return l["state"] == "funded" })
	stop()
	sv.Close()
	return r
}

// start runs the daemon on the rig's state file, its payee unreachable
// unless args name one. The function returned stops it and wants exit 0.
func (r *rig) start(args ...string) func() {
	ctx, cancel := context.WithCancel(r.t.Context())
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, append([]string{"-lab-key", "payer", "-chain", r.addr, "-state", r.state, "-tick", "10ms",
			"-refund-blocks", refundBlocks, "-payee", "127.0.0.1:1"}, args...))
	}()
	r.t.Cleanup(cancel)
	return func() {
		r.t.Helper()
		cancel()
		if code := <-done; code != 0 {
			r.t.Fatalf("exit %d", code)
		}
	}
}

// snap is the snapshot in the state file, nil before there is one.
func (r *rig) snap() (file, snap map[string]any) {
	b, err := os.ReadFile(r.state)
	if err != nil || json.Unmarshal(b, &file) != nil {
		return nil, nil
	}
	snap, _ = file["snap"].(map[string]any)
	return file, snap
}

// until waits for leg 1 of the state file to be as cond wants.
func (r *rig) until(what string, cond func(leg map[string]any) bool) {
	r.t.Helper()
	for end := time.Now().Add(2 * time.Minute); ; time.Sleep(5 * time.Millisecond) {
		_, sn := r.snap()
		legs, _ := sn["legs"].(map[string]any)
		l, _ := legs["1"].(map[string]any)
		if l != nil && cond(l) {
			return
		}
		if time.Now().After(end) {
			r.t.Fatalf("not %s: %v", what, l)
		}
	}
}

func refunded(l map[string]any) bool { return l["state"] == "refunded" && l["refund_deep"] == true }

// mature mines until leg 1's refund can be mined.
func (r *rig) mature() {
	r.t.Helper()
	if err := r.chain.MineEmpty(80); err != nil {
		r.t.Fatal(err)
	}
}

// TestRefundWhilePayeeAway: the payee is gone, which is what the refund is
// for: the daemon takes the deposit back without ever reaching it.
func TestRefundWhilePayeeAway(t *testing.T) {
	r := newRig(t)
	stop := r.start()
	r.mature()
	r.until("refunded to depth", refunded)
	stop()
}

// TestRefundWhileCounterDown: nor does it wait for the payer's receive
// counter, and no period is closed on a counter that was never read.
func TestRefundWhileCounterDown(t *testing.T) {
	r := newRig(t)
	_, before := r.snap()
	tee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer tee.Close()
	stop := r.start("-meter", "usage-tee:"+tee.URL+"/v1/usage/tee")
	r.mature()
	r.until("refunded to depth", refunded)
	stop()
	if _, sn := r.snap(); len(asMap(sn["own"])) != len(asMap(before["own"])) {
		t.Fatalf("periods closed with the counter down: %v", sn["own"])
	}
}

func asMap(v any) map[string]any { m, _ := v.(map[string]any); return m }

// TestClosedChannelKeepsItsDeposit: a channel closed while a leg still holds
// its deposit is not done: the daemon runs on, also when it is started on the
// closed file before the refund's lock time, sends the refund and exits 0
// once it is at depth.
func TestClosedChannelKeepsItsDeposit(t *testing.T) {
	r := newRig(t)
	file, sn := r.snap()
	sn["closed"], sn["status"] = true, station.StatusClosed
	b, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.state, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := station.RefuseClosedState(r.state); err != nil {
		t.Fatalf("a closed file with a deposit out is refused: %v", err)
	}
	done := make(chan int, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		done <- run(ctx, []string{"-lab-key", "payer", "-chain", r.addr, "-state", r.state, "-tick", "10ms", "-payee", "127.0.0.1:1"})
	}()
	select {
	case code := <-done:
		t.Fatalf("exit %d with the deposit still out", code)
	case <-time.After(500 * time.Millisecond):
	}
	r.mature()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit %d", code)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("still running")
	}
	r.until("refunded to depth", refunded)
	if err := station.RefuseClosedState(r.state); err == nil {
		t.Fatal("a closed channel with nothing out takes a new contract")
	}
}

// TestClosedChannelLostRefund: a deposit another transaction took, proven on
// chain, is not waited for: the daemon exits 0 on the closed file.
func TestClosedChannelLostRefund(t *testing.T) {
	r := newRig(t)
	file, sn := r.snap()
	sn["closed"], sn["status"] = true, station.StatusClosed
	asMap(asMap(sn["legs"])["1"])["refund_lost"] = strings.Repeat("ab", 32)
	b, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.state, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if code := run(t.Context(), []string{"-lab-key", "payer", "-chain", r.addr, "-state", r.state, "-tick", "10ms", "-payee", "127.0.0.1:1"}); code != 0 {
		t.Fatalf("exit %d", code)
	}
}

// TestExitCancelsDial: an exit does not wait for a dial to an address that
// answers nothing: closing the uplink cancels it, though the daemon's own
// context goes on (an exit on a closed channel).
func TestExitCancelsDial(t *testing.T) {
	r := newRig(t)
	cl, err := labchain.NewClient(r.addr)
	if err != nil {
		t.Fatal(err)
	}
	sch, err := station.LoadSchedules(nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := station.Restore(t.Context(), station.Config{Role: contract.RolePayer, Deriver: keys.LabDeriver("payer"), Schedules: sch, Chain: cl,
		StatePath: r.state, Policy: station.Policy{RefundBlocks: 60}})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	gone := make(chan struct{})
	up := &uplink{st: st, addr: ln.Addr().String()}
	up.keep(t.Context()) // the connection waits in the backlog, never answered
	if up.dial == nil {
		t.Fatal("no dial is out")
	}
	go func() { up.close(); close(gone) }()
	select {
	case <-gone:
	case <-time.After(15 * time.Second): // the dial's own limit is 30 s
		t.Fatal("the exit waits for the dial")
	}
}

// TestSmallestDeposit: a deposit below the limit stops a new channel, before
// anything is on file, and the smallest accepted one does not. On the state
// file of an open channel it is a warning: the daemon runs on and takes the
// deposit back.
func TestSmallestDeposit(t *testing.T) {
	r := newRig(t)
	errOut := func(f func()) string {
		t.Helper()
		out, err := os.CreateTemp(t.TempDir(), "stderr")
		if err != nil {
			t.Fatal(err)
		}
		was := os.Stderr
		os.Stderr = out
		defer func() { os.Stderr = was }()
		f()
		b, err := os.ReadFile(out.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	const want = "The smallest accepted is 30300 sat"
	fresh := filepath.Join(r.dir, "fresh.json")
	args := []string{"-lab-key", "payer", "-chain", r.addr, "-state", fresh, "-contract", filepath.Join(r.dir, "contract.json"), "-tick", "10ms", "-payee", "127.0.0.1:1"}
	code := 0
	if log := errOut(func() { code = run(t.Context(), append(args, "-deposit", "30299")) }); code != 2 || !strings.Contains(log, want) {
		t.Fatalf("exit %d: %s", code, log)
	}
	if _, err := os.Stat(fresh); err == nil {
		t.Fatal("the refused channel is on file")
	}
	if log := errOut(func() {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		code = run(ctx, append(args, "-deposit", "30300"))
	}); code != 0 || strings.Contains(log, want) {
		t.Fatalf("exit %d: %s", code, log)
	}
	r.mature()
	if log := errOut(func() {
		stop := r.start("-deposit", "20000")
		r.until("refunded", func(l map[string]any) bool { return l["state"] == "refunded" })
		stop()
	}); !strings.Contains(log, "WARNING") || !strings.Contains(log, want) {
		t.Fatalf("no warning: %s", log)
	}
}
