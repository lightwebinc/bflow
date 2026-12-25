package seam

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Labeled examples for the router run (not commercial terms).
const (
	bgwTopic       = "tm_bgw_lab"
	bgwPeriod      = 2 * time.Second
	bgwThrottleBps = 2_000 // the feed's throttle: a trickle of the offered load
	bgwThrottlePps = 2
	bgwRatePps     = 32 // bgw-pub's offered packets per second: 4 batches, 4 stamps
	bgwBatch       = 8  // packets a batch
	bgwPacketSize  = 512
)

// bgwBinaries finds bgw-router and bgw-pub built from the bgateway checkout
// (the directory BGW_SEAM_BIN names), or skips.
func bgwBinaries(t *testing.T) (router, pub string) {
	t.Helper()
	dir := os.Getenv("BGW_SEAM_BIN")
	if dir == "" {
		t.Skip("BGW_SEAM_BIN is not set: build bgateway's cmd/bgw-router and cmd/bgw-pub into a directory and name it")
	}
	router, pub = filepath.Join(dir, "bgw-router"), filepath.Join(dir, "bgw-pub")
	for _, p := range []string{router, pub} {
		if st, err := os.Stat(p); err != nil || st.IsDir() {
			t.Skipf("no binary at %s", p)
		}
	}
	return router, pub
}

// bgwHome is the bgw-pub home BGW_SEAM_HOME names (bgw-pub chain init,
// fund, mint: a home with a proven sheet, on any test chain; the router
// runs -trust-any-root, so its chain's headers are not needed), and the
// home's identity key: the publisher key of every batch bgw-pub writes, so
// the payer key of a gateway-v1 channel that pays for them. The run spends the
// home's stamps (about four a second), or skips when it is not set.
func bgwHome(t *testing.T) (string, *ec.PrivateKey) {
	t.Helper()
	dir := os.Getenv("BGW_SEAM_HOME")
	if dir == "" {
		t.Skip("BGW_SEAM_HOME is not set: name a bgw-pub home with a proven sheet (bgw-pub chain init, fund, mint)")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "identity.json")) // bcommon bwallet: {"wif": "..."}
	if err != nil {
		t.Skipf("BGW_SEAM_HOME: %v", err)
	}
	var id struct {
		WIF string `json:"wif"`
	}
	if err := json.Unmarshal(raw, &id); err != nil || id.WIF == "" {
		t.Fatalf("BGW_SEAM_HOME: identity.json holds no wif (%v)", err)
	}
	priv, err := ec.PrivateKeyFromWif(id.WIF)
	if err != nil {
		t.Fatalf("BGW_SEAM_HOME: identity.json: %v", err)
	}
	return dir, priv
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// proc runs a binary until the test ends, keeping its output for failures.
type proc struct {
	name string
	cmd  *exec.Cmd
	mu   sync.Mutex
	out  bytes.Buffer
}

func (p *proc) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.out.Len() < 1<<20 {
		p.out.Write(b)
	}
	return len(b), nil
}

func start(t *testing.T, ctx context.Context, name, bin string, args ...string) *proc {
	t.Helper()
	p := &proc{name: name, cmd: exec.CommandContext(ctx, bin, args...)}
	p.cmd.Stdout, p.cmd.Stderr = p, p
	// An interrupt first: bgw-pub then gives back the stamps it reserved
	// and did not spend, and leaves its home for the next run.
	p.cmd.Cancel = func() error { return p.cmd.Process.Signal(os.Interrupt) }
	p.cmd.WaitDelay = 5 * time.Second
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = p.cmd.Process.Signal(os.Interrupt)
		_ = p.cmd.Wait()
		if t.Failed() {
			p.mu.Lock()
			t.Logf("%s output:\n%s", p.name, p.out.String())
			p.mu.Unlock()
		}
	})
	return p
}

// metrics scrapes the router's Prometheus text and returns name{labels} to
// value.
func metrics(addr string) (map[string]float64, error) {
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out := map[string]float64{}
	sc := bufio.NewScanner(io.LimitReader(resp.Body, 8<<20))
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			continue
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err == nil {
			out[line[:i]] = v
		}
	}
	return out, sc.Err()
}

// feedState asks a funded-state feed for one subject's state.
func feedState(feedURL, subject string) enforce.Action {
	resp, err := http.Get(feedURL + "?subject=" + subject)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var e enforce.Entry
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&e) != nil {
		return ""
	}
	return e.State
}

// channelState reads one channel's entry from the feed document, as the
// router's door reads it: its state, when its payer is payer and its schema
// gateway-v1, else "" (the door refuses it).
func channelState(feedURL, channel, payer string) enforce.Action {
	resp, err := http.Get(feedURL)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil || resp.StatusCode != http.StatusOK {
		return ""
	}
	f, err := enforce.DecodeFeed(raw)
	if err != nil {
		return ""
	}
	e, ok := f.Channels[channel]
	if !ok || e.Payer != payer || e.Schema != contract.SchemaBgwV1 {
		return ""
	}
	return e.State
}

// TestBgatewayRouterSeam runs bgateway's router binary against bflow over
// loopback, the publisher judged by the feed's publishers member (the
// funded rule registers no channel). See runBgwSeam.
func TestBgatewayRouterSeam(t *testing.T) { runBgwSeam(t, false) }

// TestBgatewayChannelSeam is the same run with the publisher's channel
// registered in the router's funded rule (funded.channels): the router's
// door (bcommon door, proof kind 2, the channel id) judges each of its
// batches on the feed's channels member, the registered channel's own
// state, payer and schema (bgateway docs/bflow-seam.md "Channel senders:
// the door"). The router's channel decisions must move funded, slow,
// stopped, funded.
func TestBgatewayChannelSeam(t *testing.T) { runBgwSeam(t, true) }

// runBgwSeam runs bgateway's router and publisher binaries against bflow
// over loopback. The router's usage tap feeds the payee station and a
// verify-only agent (bflow meter.BgwTap, GET /v1/bflow/usage); the agent's
// funded-state feed (GET /v1/funded) gates the router through its "funded"
// policy rule. bgw-pub, publishing from its home (BGW_SEAM_HOME) under the
// home's identity key, which is the channel's payer key, sends
// continuously: forwarded while the channel is funded, throttled (slowed)
// once the payer withholds commitments (lapse), dropped (stopped) once the
// lapse lasts max_unsettled_periods (delinquent: the example contract's
// delinquency action "suspend"), and forwarded again once the payer
// resumes. The channel runs on the synthetic lab chain in this process;
// the home's sheet is a real test-chain sheet, taken by the router under
// -trust-any-root.
//
// PoC simplification: the payer meters by the same router tap (in
// production it is the publisher gateway's own count, bgateway design 1.2);
// the run is two-sided in protocol, one-sided in measurement.
func runBgwSeam(t *testing.T, byChannel bool) {
	routerBin, pubBin := bgwBinaries(t)
	home, pubKey := bgwHome(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()

	pubHex := keys.PubKeyHex(pubKey.PubKey())
	if _, err := keys.ParsePubKeyHex(pubHex); err != nil { // the strict gate
		t.Fatal(err)
	}
	payer, err := keys.NewLocalDeriver(pubKey)
	if err != nil {
		t.Fatal(err)
	}

	// The contract: gateway-v1, bound mode (a key holder and an edge agent),
	// the publisher pays for itself. Periods align with the router's.
	now := time.Now
	c := summary.ExampleContract("seam bgw", contract.SchemaBgwV1, []string{pubHex}, []string{contract.DirEgress})
	ch, err := keys.NewChannelID()
	if err != nil {
		t.Fatal(err)
	}
	c.ChannelID = ch.String()
	c.Arrangement.Mode = contract.ModeBound
	c.Parties.Payer.IdentityKey = pubHex
	c.Parties.Payer.Role = "publisher"
	c.Parties.Payee.Role = "router"
	c.Settlement.IntervalSec = uint64(bgwPeriod / time.Second)
	c.Settlement.MaxUnsettledPeriods = 2
	c.EffectiveFrom = now().UTC().Truncate(bgwPeriod).Format("2006-01-02T15:04:05Z")
	c.ExpiresAt = now().UTC().Add(time.Hour).Format("2006-01-02T15:04:05Z")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	grace := time.Second
	th := enforce.Throttle{BytesPerSecond: bgwThrottleBps, PacketsPerSecond: bgwThrottlePps}
	// The opening commitment is pure headroom sized from InitialSpendSat:
	// sized near one period's example spend here, so a lapse shows within
	// a few periods of the payer withholding.
	r := newRig(t, ctx, now, c, payer, grace, th, func(p *station.Policy) { p.InitialSpendSat = 100 })

	// The verify-only agent: the payee's tee, its own meter, its own board.
	agentBoard := enforce.NewBoard(th, now)
	feedURL := "http://" + serve(t, agentBoard.Handler()) + "/v1/funded"
	tee, err := station.NewTeeClient(r.tee)
	if err != nil {
		t.Fatal(err)
	}
	agent, err := station.NewAgent(station.AgentConfig{
		Payee: pinnedPayee(t), Channel: ch, Schedules: r.sched, Tee: tee, Board: agentBoard,
		Escalator: &enforce.RecordEscalator{}, Grace: grace, Tracker: r.client, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}

	// The router: policy with the funded rule (registering the channel when
	// byChannel), the tap on its own loopback listener, the agent's feed, a
	// fresh record of the stamps used.
	listen, usage, metricsAddr := freePort(t), freePort(t), freePort(t)
	funded := `{"unknown": "dropped"}`
	if byChannel {
		funded = fmt.Sprintf(`{"unknown": "dropped", "channels": {%q: %q}}`, pubHex, ch.String())
	}
	pol := fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8::/64"}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]},
  "funded": %s
}`, pubHex, bgwTopic, funded)
	polPath := filepath.Join(dir, "router.json")
	if err := os.WriteFile(polPath, []byte(pol), 0o600); err != nil {
		t.Fatal(err)
	}
	start(t, ctx, "bgw-router", routerBin, "-policy", polPath, "-trust-any-root", "-listen", listen,
		"-stamps-log", filepath.Join(dir, "stamps.log"),
		"-metrics", metricsAddr, "-usage-listen", usage, "-usage-period", bgwPeriod.String(),
		"-funded-feed", feedURL, "-funded-poll", "100ms", "-emit", "discard")
	waitFor(t, 10*time.Second, "the router's metrics", func() bool { _, err := metrics(metricsAddr); return err == nil })

	// Three readers of the router's tap, each with its own cursor.
	tap := func() *meter.BgwTap {
		a, err := meter.NewBgwTapHTTP(meter.BgwTapConfig{Contract: c, URL: "http://" + usage})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	payeeTap, payerTap, agentTap := tap(), tap(), tap()

	// The pump: every 100 ms each side reads the tap, then the stations
	// and the agent step.
	var pumpErr error
	var pumpMu sync.Mutex
	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			if st := r.payeeStation(); st != nil {
				_, _ = station.Feed(ctx, payeeTap, func(rd meter.Reading) error { _, err := st.Ingest(rd); return err })
			}
			_, _ = station.Feed(ctx, payerTap, func(rd meter.Reading) error { _, err := r.payer.Ingest(rd); return err })
			_, _ = station.Feed(ctx, agentTap, agent.Ingest)
			r.payee.Step(ctx)
			r.payer.Step(ctx)
			if err := agent.Follow(ctx); err != nil {
				pumpMu.Lock()
				pumpErr = err
				pumpMu.Unlock()
			}
		}
	}()
	defer func() { cancel(); <-pumpDone }()

	// state is what the router judges the publisher by: the registered
	// channel's own entry, or the publisher's.
	state := func() enforce.Action { return feedState(feedURL, pubHex) }
	if byChannel {
		state = func() enforce.Action { return channelState(feedURL, ch.String(), pubHex) }
	}
	waitFor(t, 30*time.Second, "the agent's feed to list the publisher funded", func() bool { return state() == enforce.ActionFunded })

	// The publisher sends continuously from its home, as delivery records
	// straight to the router (bgw-pub -deliver: no plane, lab only).
	start(t, ctx, "bgw-pub", pubBin, "-chain-home", home, "-addr", listen, "-deliver", "-topic", bgwTopic,
		"-rate", strconv.Itoa(bgwRatePps), "-packet-size", strconv.Itoa(bgwPacketSize), "-batch-packets", strconv.Itoa(bgwBatch),
		"-batch-wait", "100ms", "-count", "0", "-log", filepath.Join(dir, "send.log"))

	m := func() map[string]float64 {
		mm, err := metrics(metricsAddr)
		if err != nil {
			t.Fatal(err)
		}
		return mm
	}
	const (
		emitted  = "bgw_router_emitted_packets_total"
		unfunded = `bgw_router_policy_dropped_packets_total{reason="unfunded"}`
		throttle = `bgw_router_policy_dropped_packets_total{reason="unfunded_throttle"}`
	)
	decision := func(result string) string {
		return fmt.Sprintf("bgw_router_channel_decisions_total{result=%q}", result)
	}
	// delta measures a counter over d.
	delta := func(name string, d time.Duration) float64 {
		a := m()[name]
		time.Sleep(d)
		return m()[name] - a
	}
	// decided checks, in channel mode, that the door gave result to the
	// publisher's batches in this phase (the count rose past before).
	decided := func(phase, result string, before map[string]float64) {
		t.Helper()
		if !byChannel {
			return
		}
		waitFor(t, 5*time.Second, phase+": door decisions "+result, func() bool { return m()[decision(result)] > before[decision(result)] })
	}

	// 1. Funded: the router forwards, and its tap feeds both sides and the
	// agent through reconciled periods.
	m0 := m()
	if byChannel && m0["bgw_router_channel_publishers"] != 1 {
		t.Fatalf("router registers %v channel publishers, want 1", m0["bgw_router_channel_publishers"])
	}
	waitFor(t, 20*time.Second, "forwarding", func() bool { return m()[emitted] > 2*bgwBatch })
	decided("funded", "funded", m0)
	waitFor(t, 30*time.Second, "two periods with traffic reconciled on both sides and at the agent", func() bool {
		qi := r.payeeStation().Info()
		ai := agent.Info()
		if qi.Reconciled < 2 || ai.Reconciled < qi.Reconciled {
			return false
		}
		qh, _ := r.payeeStation().Reconciled(qi.Reconciled)
		ah, _ := agent.Reconciled(qi.Reconciled)
		return qh == ah && qi.Owed > 0
	})
	if d := delta(emitted, 2*time.Second); d < 0.5*2*bgwRatePps {
		t.Fatalf("funded: %v packets forwarded in 2 s, offered %d", d, 2*bgwRatePps)
	}
	st := payeeTap.Stats()
	t.Logf("funded: payee owed %d sat, best %d, reconciled %d; tap reads %d records %d refused %d",
		r.payeeStation().Info().Owed, r.payeeStation().Info().BestCum, r.payeeStation().Info().Reconciled, st.Reads, st.Records, st.LeavesRefused)
	if st.LeavesRefused != 0 {
		t.Fatalf("bflow refused %d of the router's leaves", st.LeavesRefused)
	}

	// 2. The publisher stops paying: lapse, throttled (slowed) at the router.
	m1 := m()
	r.payer.SetWithhold(ctx, true)
	waitFor(t, 40*time.Second, "the lapse to reach the feed", func() bool { return state() == enforce.ActionThrottled })
	waitFor(t, 5*time.Second, "the router to throttle", func() bool { return m()[throttle] > m1[throttle] })
	decided("slowed", "slow", m1)
	// The feed's bucket: about bgwThrottlePps packets per second (plus its
	// burst of as many), and never more than the bytes allow. The check
	// always runs: a sample counts only when the feed reads throttled at
	// both ends of it, and the test fails if the lapse moves on to
	// delinquent before one clean sample is taken.
	const sample = time.Second
	var after map[string]float64
	for clean := false; !clean; {
		if s := state(); s != enforce.ActionThrottled {
			t.Fatalf("throttled: the feed moved to %s before one clean %v sample of the throttle", s, sample)
		}
		before := m()
		time.Sleep(sample)
		after = m()
		if state() != enforce.ActionThrottled {
			continue // the sample spans a state change: take the next one
		}
		clean = true
		fwd, refused := after[emitted]-before[emitted], after[throttle]-before[throttle]
		if fwd > 2*bgwThrottlePps+bgwBatch || refused < bgwRatePps/2 {
			t.Fatalf("throttled: %v forwarded and %v refused in %v", fwd, refused, sample)
		}
	}
	t.Logf("throttled: gate %s, %v refused unfunded_throttle so far", r.payeeStation().Info().Gate.State, after[throttle])

	// 3. The lapse lasts: delinquent, the durable path's "suspend" drops
	// (stops). The drop is stable once the publisher's prepaid credit is
	// spent (owed above its best commitment). Before that, a delinquent gate
	// can return to funded without a new commitment: with no traffic the
	// payee's expected spend decays (enforce Spend keeps DefaultSpendPeriods
	// periods), the lookahead with it, and best >= owed + lookahead holds
	// again on the residual credit, which the publisher then spends. The
	// test waits through that and counts it.
	m2 := m()
	var readmitted int
	var prev enforce.Action
	waitFor(t, 60*time.Second, "the publisher's credit to be spent with the feed dropped", func() bool {
		s := state()
		if prev == enforce.ActionDropped && s == enforce.ActionFunded {
			readmitted++
		}
		prev = s
		g := agent.Info().Gate
		return s == enforce.ActionDropped && g != nil && g.State == enforce.StateDelinquent && g.Inputs.OwedSat > g.Inputs.BestSat
	})
	waitFor(t, 5*time.Second, "the router to drop", func() bool { return m()[unfunded] > m2[unfunded] })
	decided("stopped", "stopped", m2)
	time.Sleep(300 * time.Millisecond)
	if d := delta(emitted, 1500*time.Millisecond); d != 0 {
		t.Fatalf("dropped: %v packets forwarded", d)
	}
	if d := delta(unfunded, time.Second); d < 0.5*bgwRatePps {
		t.Fatalf("dropped: only %v refused unfunded in 1 s", d)
	}
	if g := agent.Info().Gate; g == nil || g.State != enforce.StateDelinquent || state() != enforce.ActionDropped {
		t.Fatalf("agent gate %+v", g)
	}
	g := agent.Info().Gate
	t.Logf("dropped: delinquent, owed %d over best %d sat; re-admitted on residual credit %d time(s) before the credit was spent",
		g.Inputs.OwedSat, g.Inputs.BestSat, readmitted)

	// 4. The publisher pays again: funded at once, forwarding resumes.
	m3 := m()
	r.payer.SetWithhold(ctx, false)
	waitFor(t, 30*time.Second, "the top-up to reach the feed", func() bool { return state() == enforce.ActionFunded })
	waitFor(t, 5*time.Second, "forwarding to resume", func() bool { return delta(emitted, 500*time.Millisecond) >= bgwBatch })
	decided("resumed", "funded", m3)
	// Full rate is checked over a window after the resume, not at once:
	// the payer's headroom is HeadroomPeriods times its recent spend, and
	// the throttled and dropped periods lowered that estimate (enforce
	// Spend keeps DefaultSpendPeriods periods), so a period after a resume
	// can lapse again until the estimate rebuilds; the samples not funded
	// are counted. How a payer sizes headroom after an enforcement episode
	// is the HeadroomPolicy seam (docs/seams.md).
	resumed := time.Now()
	var relapses int
	waitFor(t, 60*time.Second, "full-rate forwarding with the feed funded", func() bool {
		d := delta(emitted, 2*time.Second)
		if s := state(); s != enforce.ActionFunded {
			relapses++
			return false
		}
		return d >= 0.5*2*bgwRatePps
	})
	t.Logf("resumed: full rate after %v (%d samples not funded while the headroom estimate rebuilt)", time.Since(resumed).Truncate(time.Second), relapses)

	fm := m()
	if fm[`bgw_router_funded_feed_polls_total{result="ok"}`] == 0 || fm["bgw_router_usage_records_total"] == 0 || fm["bgw_router_funded_feed_stale"] != 0 {
		t.Fatalf("router seam metrics: polls ok %v, usage records %v, stale %v",
			fm[`bgw_router_funded_feed_polls_total{result="ok"}`], fm["bgw_router_usage_records_total"], fm["bgw_router_funded_feed_stale"])
	}
	if byChannel {
		if fm[decision("stale")] != 0 {
			t.Fatalf("door decisions stale %v with a fresh feed", fm[decision("stale")])
		}
		t.Logf("door decisions: funded %v, slow %v, stopped %v, stale %v",
			fm[decision("funded")], fm[decision("slow")], fm[decision("stopped")], fm[decision("stale")])
	}

	pumpMu.Lock()
	perr := pumpErr
	pumpMu.Unlock()
	ai, qi := agent.Info(), r.payeeStation().Info()
	refusedEnv := uint64(0)
	for _, v := range ai.Refused {
		refusedEnv += v
	}
	if refusedEnv != 0 || ai.HoldsKey {
		t.Fatalf("agent refused %d records (%v), follow error %v", refusedEnv, ai.Refused, perr)
	}
	t.Logf("resumed: payee reconciled %d, best seq %d cumulative %d sat, %d settlements, flagged %v, disputes %d; agent reconciled %d gate %s",
		qi.Reconciled, qi.BestSeq, qi.BestCum, len(qi.Settlements), qi.FlaggedN, qi.Disputes, ai.Reconciled, ai.Gate.Action)
}
