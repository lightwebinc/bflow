package seam

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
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
	"github.com/decred/dcrd/dcrec/secp256k1/v4"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Labelled examples for the router run (not commercial terms).
const (
	bgwTopic       = "tm_bgw_lab"
	bgwIdentity    = "bflow seam publisher"
	bgwPeriod      = 2 * time.Second
	bgwThrottleBps = 2_000 // the feed's throttle: a trickle of the offered load
	bgwThrottlePps = 2
	bgwRatePps     = 100 // bgw-pub's offered packets per second
	bgwPacketSize  = 512
)

// bgwLabKey is bgateway's internal/lab Key(label): SHA-256 of the label and a
// big-endian counter, the first value that is a valid scalar. bgw-pub derives
// its publisher identity this way from -identity, and a bgw-v1 channel's
// payer is that publisher key.
func bgwLabKey(t *testing.T, label string) *ec.PrivateKey {
	t.Helper()
	for ctr := uint32(0); ctr < 16; ctr++ {
		h := sha256.New()
		h.Write([]byte(label))
		var c [4]byte
		binary.BigEndian.PutUint32(c[:], ctr)
		h.Write(c[:])
		d := h.Sum(nil)
		var s secp256k1.ModNScalar
		if overflow := s.SetByteSlice(d); overflow || s.IsZero() {
			continue
		}
		priv, _ := ec.PrivateKeyFromBytes(d)
		return priv
	}
	t.Fatal("no lab key")
	return nil
}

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
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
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

// TestBgatewayRouterSeam runs bgateway's router binary against bflow over
// loopback. The router's usage tap feeds the payee station and a
// verify-only agent (bflow meter.BgwTap, GET /v1/bflow/usage); the agent's
// funded-state feed (GET /v1/funded) gates the router through its "funded"
// policy rule. bgw-pub, publishing as the channel's payer, sends
// continuously: forwarded while the channel is funded, throttled once the
// payer withholds commitments (lapse), dropped once the lapse lasts
// max_unsettled_periods (delinquent: the example contract's delinquency
// action "suspend"), and forwarded again once the payer resumes.
//
// PoC simplification: the payer meters by the same router tap (in
// production it is the publisher gateway's own count, bgateway design 1.2);
// the run is two-sided in protocol, one-sided in measurement.
func TestBgatewayRouterSeam(t *testing.T) {
	routerBin, pubBin := bgwBinaries(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir := t.TempDir()

	pubKey := bgwLabKey(t, bgwIdentity)
	pubHex := keys.PubKeyHex(pubKey.PubKey())
	if _, err := keys.ParsePubKeyHex(pubHex); err != nil { // the strict gate
		t.Fatal(err)
	}
	payer, err := keys.NewLocalDeriver(pubKey)
	if err != nil {
		t.Fatal(err)
	}

	// The contract: bgw-v1, bound mode (a key holder and an edge agent),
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

	// The router: policy with the funded rule, the tap on its own loopback
	// listener, the agent's feed.
	listen, usage, metricsAddr := freePort(t), freePort(t), freePort(t)
	pol := fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8::/64"}],
  "inner_dst": {"prefixes": ["2001:db8::/64"]},
  "funded": {"unknown": "dropped"}
}`, pubHex, bgwTopic)
	polPath := filepath.Join(dir, "router.json")
	if err := os.WriteFile(polPath, []byte(pol), 0o600); err != nil {
		t.Fatal(err)
	}
	router := start(t, ctx, "bgw-router", routerBin, "-policy", polPath, "-trust-any-root", "-listen", listen,
		"-metrics", metricsAddr, "-usage-listen", usage, "-usage-period", bgwPeriod.String(),
		"-funded-feed", feedURL, "-funded-poll", "100ms", "-emit", "discard")
	_ = router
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

	state := func() enforce.Action { return feedState(feedURL, pubHex) }
	waitFor(t, 30*time.Second, "the agent's feed to list the publisher funded", func() bool { return state() == enforce.ActionFunded })

	// The publisher sends continuously, as delivery records straight to the
	// router (bgw-pub -deliver: no plane, lab only).
	start(t, ctx, "bgw-pub", pubBin, "-addr", listen, "-deliver", "-topic", bgwTopic, "-identity", bgwIdentity,
		"-rate", strconv.Itoa(bgwRatePps), "-packet-size", strconv.Itoa(bgwPacketSize), "-batch-packets", "4",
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
	// delta measures a counter over d.
	delta := func(name string, d time.Duration) float64 {
		a := m()[name]
		time.Sleep(d)
		return m()[name] - a
	}

	// 1. Funded: the router forwards, and its tap feeds both sides and the
	// agent through reconciled periods.
	waitFor(t, 20*time.Second, "forwarding", func() bool { return m()[emitted] > 50 })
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

	// 2. The publisher stops paying: lapse, throttled at the router.
	r.payer.SetWithhold(ctx, true)
	waitFor(t, 40*time.Second, "the lapse to reach the feed", func() bool { return state() == enforce.ActionThrottled })
	waitFor(t, 5*time.Second, "the router to throttle", func() bool { return m()[throttle] > 0 })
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
		if fwd > 2*bgwThrottlePps+4 || refused < bgwRatePps/2 {
			t.Fatalf("throttled: %v forwarded and %v refused in %v", fwd, refused, sample)
		}
	}
	t.Logf("throttled: gate %s, %v refused unfunded_throttle so far", r.payeeStation().Info().Gate.State, after[throttle])

	// 3. The lapse lasts: delinquent, the durable path's "suspend" drops.
	// The drop is stable once the publisher's prepaid credit is spent
	// (owed above its best commitment). Before that, a delinquent gate can
	// return to funded without a new commitment: with no traffic the
	// payee's expected spend decays (enforce Spend keeps DefaultSpendPeriods
	// periods), the lookahead with it, and best >= owed + lookahead holds
	// again on the residual credit, which the publisher then spends. The
	// test waits through that and counts it.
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
	waitFor(t, 5*time.Second, "the router to drop", func() bool { return m()[unfunded] > 0 })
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
	r.payer.SetWithhold(ctx, false)
	waitFor(t, 30*time.Second, "the top-up to reach the feed", func() bool { return state() == enforce.ActionFunded })
	waitFor(t, 5*time.Second, "forwarding to resume", func() bool { return delta(emitted, 500*time.Millisecond) > 20 })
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
