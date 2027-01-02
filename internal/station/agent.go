package station

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/reconcile"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// ErrTeeGap: the payee's tee lacks records this agent has not read, or no
// longer holds records it has (its log was lost or replaced). The tee is
// complete by design, so this is a fault on the payee's host, not a
// state of the channel: the agent verifies nothing further, binds nothing it
// had not bound, and its gate, if it has one, holds (stale, then throttled;
// never funded, never dropped) until the agent is restarted against a whole
// tee.
var ErrTeeGap = errors.New("station: the payee's tee is missing records")

// ErrTeeUnknown: the payee's tee does not know the channel (404): no
// proposal yet, expired unfunded, or a wrong id. The agent lists nothing for
// it (the edge refuses its consumer) and keeps asking.
var ErrTeeUnknown = errors.New("station: the payee's tee does not know this channel")

// TeeSource is where a verify-only agent reads the payee's tee.
type TeeSource interface {
	Tee(ctx context.Context, channel string, since uint64) (*TeeResponse, error)
}

// TeeClient reads a payee's tee: over plain HTTP on loopback, or over
// HTTPS to any host. Every tee record is signed by the payer or the payee,
// so the transport carries no integrity; HTTPS carries access control and
// confidentiality.
type TeeClient struct {
	base  string // the endpoint, ending /v1/tee
	token string // bearer token, "" for none
	hc    *http.Client
}

// ErrTeeAddr marks a tee address or tee TLS setting the agent refuses.
var ErrTeeAddr = errors.New("station: tee address")

// teeTimeout bounds one tee request, TLS handshake included.
const teeTimeout = 10 * time.Second

// TeeClientConfig says where a payee's tee is and how to reach it.
type TeeClientConfig struct {
	// Addr is a loopback host:port or http URL (plain http), or an https
	// URL to any host, optionally with a path prefix (a reverse proxy's).
	Addr string
	// Token, when set, is sent as a bearer token.
	Token string
	// TLS is the client's TLS for an https Addr: RootCAs (required) verify
	// the server; Certificates, when set, authenticate the client (mutual
	// TLS). TLS 1.3 is required whatever MinVersion says. Refused on plain
	// http.
	TLS *tls.Config
}

// NewTeeClient refuses anything but a loopback IP literal.
func NewTeeClient(hostport string) (*TeeClient, error) {
	if err := labchain.CheckLoopback(hostport); err != nil {
		return nil, err
	}
	return NewTeeClientConfig(TeeClientConfig{Addr: hostport})
}

// NewTeeClientConfig refuses plain http to anything but a loopback IP
// literal, and https without a CA to verify the server or without a client
// certificate or token to authenticate the agent.
func NewTeeClientConfig(cfg TeeClientConfig) (*TeeClient, error) {
	t := &TeeClient{token: cfg.Token}
	hc := &http.Client{
		Timeout:       teeTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.hc = hc
	if !strings.Contains(cfg.Addr, "://") {
		if err := labchain.CheckLoopback(cfg.Addr); err != nil {
			return nil, err
		}
		if cfg.TLS != nil {
			return nil, fmt.Errorf("%w: TLS settings need an https tee", ErrTeeAddr)
		}
		t.base = "http://" + cfg.Addr + "/v1/tee"
		return t, nil
	}
	u, err := url.Parse(cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTeeAddr, err)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Host == "" {
		return nil, fmt.Errorf("%w: %q carries credentials, a query or a fragment, or has no host", ErrTeeAddr, cfg.Addr)
	}
	base := strings.TrimSuffix(u.EscapedPath(), "/") + "/v1/tee"
	switch u.Scheme {
	case "http":
		if err := labchain.CheckLoopback(u.Host); err != nil {
			return nil, fmt.Errorf("%w (plain http is loopback only; use https)", err)
		}
		if cfg.TLS != nil {
			return nil, fmt.Errorf("%w: TLS settings need an https tee", ErrTeeAddr)
		}
		t.base = "http://" + u.Host + base
		return t, nil
	case "https":
		if cfg.TLS == nil || cfg.TLS.RootCAs == nil {
			return nil, fmt.Errorf("%w: an https tee needs a CA to verify it", ErrTeeAddr)
		}
		if len(cfg.TLS.Certificates) == 0 && cfg.TLS.GetClientCertificate == nil && cfg.Token == "" {
			return nil, fmt.Errorf("%w: an https tee needs a client certificate or a token", ErrTeeAddr)
		}
		tc := cfg.TLS.Clone()
		tc.MinVersion, tc.MaxVersion, tc.InsecureSkipVerify = tls.VersionTLS13, 0, false
		hc.Transport = &http.Transport{
			TLSClientConfig:     tc,
			ForceAttemptHTTP2:   true,
			TLSHandshakeTimeout: teeTimeout,
			IdleConnTimeout:     90 * time.Second,
			MaxIdleConns:        4,
		}
		t.base = "https://" + u.Host + base
		return t, nil
	}
	return nil, fmt.Errorf("%w: %q is not http or https", ErrTeeAddr, cfg.Addr)
}

var teeLimits = canon.Limits{MaxBytes: MaxTeeBytes, MaxDepth: 16, MaxMembers: 1 << 20}

// Tee implements TeeSource: the response is bounded before it is read and
// parsed under bounds before it is decoded.
func (t *TeeClient) Tee(ctx context.Context, channel string, since uint64) (*TeeResponse, error) {
	q := url.Values{"channel": {channel}, "since": {strconv.FormatUint(since, 10)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.base+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if t.token != "" {
		req.Header.Set("Authorization", "Bearer "+t.token)
	}
	resp, err := t.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, MaxTeeBytes+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %.128s", ErrTeeUnknown, bytes.TrimSpace(b))
	}
	if resp.StatusCode != http.StatusOK || len(b) > MaxTeeBytes {
		return nil, fmt.Errorf("station: tee: %d %.128s", resp.StatusCode, bytes.TrimSpace(b))
	}
	if _, err := canon.ParseLoose(b, teeLimits); err != nil {
		return nil, fmt.Errorf("station: tee: %w", err)
	}
	var out TeeResponse
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AgentConfig configures a verify-only agent.
type AgentConfig struct {
	// Payee is the operator's pinned payee identity (through the strict
	// gate). The agent refuses a contract with another payee and any
	// descriptor it did not sign.
	Payee     *ec.PublicKey
	Channel   keys.ChannelID
	Schedules map[string]*summary.Schedule
	Tee       TeeSource
	Board     *enforce.Board
	Escalator enforce.Escalator
	// StaleAfter: the tee may be silent this long before the gate holds
	// (default one period); after stale_windows more credit windows a funded payer is
	// throttled.
	StaleAfter time.Duration
	Grace      time.Duration // period close grace (default 2s)
	// CatchUpPeriods: at most this many periods are closed in one Follow
	// (default DefaultCatchUpPeriods), or StepInterval's periods plus one
	// when that is more, so the backlog always shrinks (as the station's
	// Policy.CatchUpPeriods). The rest close in later calls.
	CatchUpPeriods int
	// Metered: the caller polls a meter and reports each poll
	// (MeterAnswered). The agent closes no period before the first answer,
	// so that the history a meter hands over counts in its own periods.
	Metered bool
	// StepInterval is how often the caller runs Follow (0: unknown, the
	// bound is CatchUpPeriods alone).
	StepInterval time.Duration
	// Tracker is the agent's header source (the BRC-135 header lane in
	// bound mode); its tip keeps the verify-only payee's refund window
	// current. Optional.
	Tracker chaintracker.ChainTracker
	Now     func() time.Time
	Log     func(e Event)
}

// Agent is bound mode's verify-only edge agent (docs/protocol.md "Bound
// mode"): it reads its own meter, follows the channel through the payee's
// tee, verifies every envelope and commitment with public keys only (the
// payer's identity from the contract, the pinned payee identity, and the leg
// and settlement keys the payee pushed in signed descriptors), reconciles the
// two signed METER_SUMMARY streams itself, and runs its own gate. It holds no
// private key: its channel.Payee is verify-only (no signer), and nothing in
// it can sign.
type Agent struct {
	mu        sync.Mutex
	cfg       AgentConfig
	c         *contract.Contract
	hash      [32]byte
	payer     *ec.PublicKey
	accepted  bool
	desc      *lane.DescVerifier
	keys      map[uint32]*ec.PublicKey
	keysMax   uint32
	closeKey  *ec.PublicKey // from the payee's signed key windows
	payee     *channel.Payee
	m         *meter.Meter
	rec       *reconcile.Reconciler
	gate      *enforce.Gate
	spend     spentBy
	forgiven  forgiveness
	sched     map[string]*summary.Schedule
	verifier  lane.Verifier
	lastSeq   map[string]uint64
	own, peer map[uint64]json.RawMessage
	// ownPages, peerPages: each side's pages of periods not all in yet.
	ownPages, peerPages pageCollector
	results             map[uint64]*reconcile.Result
	since               uint64
	waiting             readingHold // readings the meter cannot take yet
	refused             map[string]uint64
	events              []Event
	keyGap              bool
	gap                 bool // the tee is missing records (ErrTeeGap)
	// liveTip: the tracker's tip read at the start of a Follow that reads
	// history; a record's tip above it is taken as this.
	liveTip uint32
	// hdr follows the tracker's tip, read at every Follow; headerStale is a
	// version 5 contract's header_stale_sec (0 otherwise): while the newest
	// header's time (HeaderTimer), or else the tip's last move, is that far
	// behind the clock every control input of the channel is stale.
	hdr         headerWatch
	headerStale time.Duration
	caughtUp    bool   // a Follow has read the tee to its end
	unknown     bool   // the last Follow found the channel unknown to the tee
	hold        string // the caller's hold reason (SetHold)
	// returned: the owed credit returns (CREDIT_RETURNED txids) mirrored.
	returned map[chainhash.Hash]bool
	// told: the last LEG_SETTLED of each leg, which a later one of the same
	// leg may replace.
	told map[uint32]channel.LegSettled
	// late: the late owed returns the payee named; its core admits
	// commitments that much higher above the floor, and its gate counts
	// them as owed, as the payee's does.
	late uint64
	// settledAt is the settled floor (with late) when the last leg was
	// settled: with no leg active, what the payee keeps above it is on its
	// way back to the payer and pays for no service.
	settledAt uint64
	held      string // the hold last applied to the gate
	// ckptHead and ckptParts: the tee checkpoint being read (its signed
	// head and the parts so far).
	ckptHead  string
	ckptParts [][]byte
	// gone: the tee read so far has collected records (teeGone) whose
	// checkpoint has not come yet. A commitment over one of their summaries
	// cannot be verified: skipped holds its cumulative, per leg and seq,
	// until the payee's LEG_SETTLED of the leg names one.
	gone    bool
	skipped map[uint32]map[uint32]uint64
	// use is the use of the periods the payee reported, per rating
	// dimension, while they are not reconciled; reported is the last one.
	use      map[uint64]map[string]uint64
	reported uint64
	agentMeter
}

// Settled reports whether the agent's channel no longer needs to hold its
// process's feed: it has read the tee to its end, or the tee does not know
// the channel (listed nowhere, so refused), or the tee is missing records
// (its gate, if any, held). Every case keeps following.
func (a *Agent) Settled() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.caughtUp || a.unknown || a.gap
}

// SetHold pins the channel's gate at no better than throttled with reason
// (enforce.ReasonNoMeter when its meter could not be built); "" lifts it.
func (a *Agent) SetHold(reason string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.hold = reason
	a.holdLocked(a.cfg.Now())
}

// holdLocked puts the hold in force on the gate: the caller's, else that of a
// silent meter (MeterAnswered).
func (a *Agent) holdLocked(now time.Time) {
	want := a.hold
	if want == "" && a.silent != "" {
		want = enforce.ReasonMeterSilent
	}
	if a.gate != nil && want != a.held {
		a.gate.SetHold(now, want)
		a.held = want
	}
}

// CaughtUp reports whether a Follow has read the tee to its end without an
// error: until then the agent's board holds less than the payee knows, and
// a process holds its feed (enforce.Board.Hold) rather than serve it.
func (a *Agent) CaughtUp() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.caughtUp
}

// NewAgent returns an agent for one channel.
func NewAgent(cfg AgentConfig) (*Agent, error) {
	switch {
	case cfg.Payee == nil:
		return nil, fmt.Errorf("%w: no pinned payee identity", ErrConfig)
	case cfg.Tee == nil:
		return nil, fmt.Errorf("%w: no tee source", ErrConfig)
	case len(cfg.Schedules) == 0:
		return nil, fmt.Errorf("%w: no rate schedules", ErrConfig)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Grace <= 0 {
		cfg.Grace = 2 * time.Second
	}
	if cfg.CatchUpPeriods <= 0 {
		cfg.CatchUpPeriods = DefaultCatchUpPeriods
	}
	dv, err := lane.NewDescVerifier(cfg.Payee, cfg.Channel)
	if err != nil {
		return nil, err
	}
	return &Agent{cfg: cfg, desc: dv, keys: map[uint32]*ec.PublicKey{}, lastSeq: map[string]uint64{},
		own: map[uint64]json.RawMessage{}, peer: map[uint64]json.RawMessage{}, results: map[uint64]*reconcile.Result{},
		refused: map[string]uint64{}, returned: map[chainhash.Hash]bool{}, forgiven: forgiveness{Prev: new(uint64)}, told: map[uint32]channel.LegSettled{}, skipped: map[uint32]map[uint32]uint64{}, use: map[uint64]map[string]uint64{}}, nil
}

func (a *Agent) logLocked(kind, format string, args ...any) {
	e := Event{At: fmtTime(a.cfg.Now()), Kind: kind, Detail: fmt.Sprintf(format, args...)}
	a.events = append(a.events, e)
	if len(a.events) > maxEvents {
		a.events = a.events[len(a.events)-maxEvents:]
	}
	if a.cfg.Log != nil {
		a.cfg.Log(e)
	}
}

// Events returns the agent's log.
func (a *Agent) Events() []Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]Event(nil), a.events...)
}

// SetTee replaces the tee source (the payee moved).
func (a *Agent) SetTee(t TeeSource) {
	a.mu.Lock()
	a.cfg.Tee = t
	a.mu.Unlock()
}

// Follow reads the tee once and applies it, then evaluates the gate. A tee
// that cannot be read leaves the state unchanged (fail functional): the gate
// holds, and throttles a funded payer only after its stale hold.
func (a *Agent) Follow(ctx context.Context) error {
	a.mu.Lock()
	src, since, history := a.cfg.Tee, a.since, !a.caughtUp
	a.mu.Unlock()
	if a.cfg.Tracker != nil {
		// The tip is read at every Follow, so that an idle channel (no
		// commitment for a long period) does not look as if its headers
		// stopped; and while history is read it bounds a record's tip.
		if h, err := a.cfg.Tracker.CurrentHeight(ctx); err == nil {
			a.mu.Lock()
			want := a.headerStale > 0 && a.hdr.wantTime(h)
			a.mu.Unlock()
			var t time.Time
			ok, asked := false, false
			if want {
				t, ok, asked = headerTime(ctx, a.cfg.Tracker, h)
			}
			a.mu.Lock()
			if history {
				a.liveTip = h
			}
			a.hdr.observe(h, a.cfg.Now())
			if want {
				a.hdr.setTime(h, t, ok, asked)
			}
			a.mu.Unlock()
		}
	}
	var err error
	ended := false // this call read the tee to its end
	for page := 0; page < 64; page++ {
		var resp *TeeResponse
		if resp, err = src.Tee(ctx, a.cfg.Channel.String(), since); err != nil {
			a.mu.Lock()
			a.unknown = errors.Is(err, ErrTeeUnknown)
			a.mu.Unlock()
			break
		}
		a.mu.Lock()
		a.unknown = false
		a.mu.Unlock()
		a.mu.Lock()
		err = a.applyLocked(ctx, resp)
		since = a.since
		a.mu.Unlock()
		if err != nil || len(resp.Records) == 0 || resp.Next >= resp.Last {
			if err == nil {
				a.mu.Lock()
				a.caughtUp, ended = true, true
				a.mu.Unlock()
			}
			break // a short page is the end of the tee
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.cfg.Now()
	if a.gate != nil {
		a.holdLocked(now)
		a.gate.SetHeaderStale(a.hdr.staleSince(a.headerStale, now))
		closed := (a.answered || !a.cfg.Metered) && a.closePeriodsLocked()
		if ended && closed && !a.behindLocked() && !a.gap && !a.keyGap {
			a.joinLocked()
		}
		switch {
		case a.gap || a.keyGap:
			// It cannot verify commitments (the tee lacks records, or the
			// payee's key window is exhausted), so it
			// evaluates nothing, not even its last verified best against its
			// growing meter: the timers alone run (stale, hold stale_windows
			// credit windows, then throttle; never drop).
			a.gate.Tick(now)
		case !a.joined && ended:
			// It waits for its own meter, or closes the periods before. The
			// payee's account of them is enough to act on a payer that has not
			// paid, so that starting again and again puts off nothing.
			a.evaluateReportedLocked(now)
		case !a.joined:
			// Still reading the channel's history: it knows neither what is
			// owed nor what is paid.
			a.gate.Tick(now)
		default:
			if ended && closed && !a.unseenLocked() {
				a.gate.ControlSeen(now)
			}
			a.evaluateLocked(now, ended && closed)
		}
	}
	return err
}

func (a *Agent) applyLocked(ctx context.Context, resp *TeeResponse) error {
	if resp.Channel != a.cfg.Channel.String() {
		return fmt.Errorf("%w: tee for channel %.16s", ErrState, resp.Channel)
	}
	if !a.gap && (resp.First > a.since+1 || resp.Last < a.since) {
		a.gap = true
		a.logLocked("error", "the payee's tee holds records %d to %d, this agent has read through %d: it verifies nothing further until restarted against a whole tee", resp.First, resp.Last, a.since)
	}
	if a.gap {
		return fmt.Errorf("%w: %w (tee %d to %d, read through %d)", ErrState, ErrTeeGap, resp.First, resp.Last, a.since)
	}
	for _, r := range resp.Records {
		if r.I <= a.since {
			continue
		}
		if r.I != a.since+1 {
			a.gap = true
			a.logLocked("error", "the payee's tee skipped from record %d to %d: it verifies nothing further until restarted against a whole tee", a.since, r.I)
			return fmt.Errorf("%w: %w (record %d after %d)", ErrState, ErrTeeGap, r.I, a.since)
		}
		switch r.Kind {
		case teeEnv:
			a.onEnvLocked(ctx, r.Data, r.H)
		case teeDesc:
			a.onDescLocked(r.Data)
		case teeGone:
			a.gone = true
		case teeCkpt:
			a.onCkptLocked(r.Data)
		}
		a.since = r.I
	}
	return nil
}

// onEnvLocked verifies one envelope from the tee: the sender is the payer
// or the pinned payee, its signature verifies from the identity key alone,
// and its lane_seq advances for that sender. h is the payee's tip when it
// appended the record (TeeRecord.H).
func (a *Agent) onEnvLocked(ctx context.Context, data []byte, h uint32) {
	e, err := lane.Decode(data, 0)
	if err != nil || e.ChannelID != a.cfg.Channel.String() {
		a.refused["envelope"]++
		return
	}
	if e.Type == contract.TypePropose {
		a.onProposeLocked(e)
		return
	}
	if a.c == nil {
		a.refused["before_contract"]++
		return
	}
	pub, err := a.verifier.Verify(e)
	if err != nil || (!pub.IsEqual(a.payer) && !pub.IsEqual(a.cfg.Payee)) {
		a.refused["signature"]++
		a.logLocked("refused", "%s: envelope signature or sender", e.Type)
		return
	}
	if e.LaneSeq <= a.lastSeq[e.Sender] {
		a.refused["replay"]++
		return
	}
	a.lastSeq[e.Sender] = e.LaneSeq
	fromPayee := pub.IsEqual(a.cfg.Payee)
	switch e.Type {
	case contract.TypeAccept:
		ab, err := contract.DecodeAccept(e.Body)
		if err == nil && fromPayee && ab.Accepts(a.c) == nil {
			a.accepted = true
			a.logLocked("contract", "payee accepted contract %x", a.hash[:6])
		}
	case lane.TypeMeterSummary:
		ms, err := summary.DecodeMeterSummary(e.Body)
		if err != nil || !a.accepted {
			a.refused["summary"]++
			return
		}
		if ms.Seq <= a.rec.Last() {
			return
		}
		dst, pages := a.peer, &a.peerPages
		if fromPayee {
			dst, pages = a.own, &a.ownPages
		}
		if _, ok := dst[ms.Seq]; ok {
			return
		}
		if ms.Pages != 0 && !pagedContract(a.c) {
			a.refused["summary"]++ // pages are version 5
			return
		}
		whole, _, err := pages.add(data, e.Body, ms)
		if err != nil {
			a.refused["summary"]++
			return
		}
		if whole != nil {
			dst[ms.Seq] = whole
			if fromPayee {
				a.reportedLocked(ms.Seq, whole)
			}
			a.reconcileLocked()
		}
	case channel.TypeCommitment:
		if fromPayee {
			a.refused["commitment_sender"]++
			return
		}
		a.onCommitmentLocked(ctx, e, h)
	case channel.TypeLegSettled:
		if !fromPayee {
			return
		}
		m, err := channel.DecodeLegSettled(e.Body)
		if err != nil {
			return
		}
		a.onLegSettledLocked(m)
	case channel.TypeCreditReturned:
		if !fromPayee {
			return
		}
		m, err := channel.DecodeCreditReturned(e.Body)
		if err != nil {
			return
		}
		// Owed credit returned later: the payee sends it only once
		// the return is mined to depth, when it moves its own net, and
		// never while a next leg is open; the agent mirrors that move once
		// per return (it is sent again on every connection). A late one
		// moves nothing.
		if a.returned[m.RefundTxid] {
			return
		}
		if m.Late {
			// Mined after the next leg opened on the old base: the payee
			// moved nothing, and neither does the agent; commitments may
			// carry it above the floor.
			a.returned[m.RefundTxid] = true
			a.late += m.RefundSat
			a.payee.SetLate(a.late)
			return
		}
		if _, ok := a.payee.FundingTxid(m.Leg + 1); ok {
			a.refused["credit_returned"]++
			a.logLocked("refused", "leg %d: CREDIT_RETURNED %s with leg %d open", m.Leg, m.RefundTxid, m.Leg+1)
			return
		}
		if net, ok := a.payee.Net(m.Leg); ok {
			if err := a.payee.Rebase(m.Leg, net-min(m.RefundSat, net)); err != nil {
				a.logLocked("error", "leg %d credit returned: %v", m.Leg, err)
				return
			}
			a.returned[m.RefundTxid] = true
		}
	}
}

func (a *Agent) onProposeLocked(e *lane.Envelope) {
	if a.c != nil {
		return
	}
	pb, err := contract.DecodePropose(e.Body)
	if err != nil {
		a.refused["contract"]++
		return
	}
	c := &pb.Contract
	u, err := e.Unsigned()
	if err != nil {
		return
	}
	sig, err := hex.DecodeString(e.Sig)
	if err != nil {
		return
	}
	if role, err := contract.VerifyParty(c, e.Sender, u, sig); err != nil || role != contract.RolePayer {
		a.refused["contract"]++
		return
	}
	payee, err := c.PayeeKey()
	if err != nil || !payee.IsEqual(a.cfg.Payee) {
		// The agent serves one operator: a contract naming any other payee
		// is refused.
		a.refused["contract_payee"]++
		a.logLocked("refused", "contract names payee %.16s, pinned %.16s", c.Parties.Payee.IdentityKey, keys.PubKeyHex(a.cfg.Payee))
		return
	}
	if err := a.bindLocked(c); err != nil {
		a.refused["contract"]++
		a.logLocked("refused", "contract: %v", err)
		return
	}
	a.lastSeq[e.Sender] = e.LaneSeq
	a.logLocked("contract", "following contract %x for payer %.16s", a.hash[:6], c.Parties.Payer.IdentityKey)
}

func (a *Agent) bindLocked(c *contract.Contract) error {
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	if ch != a.cfg.Channel {
		return fmt.Errorf("channel %s", ch)
	}
	if c.NetSettle() {
		// A verify-only agent follows a prepay channel's commitments; a
		// net-settle half has none (its stations gate it themselves).
		return fmt.Errorf("%w: a net-settle channel has no commitments to follow", ErrPolicy)
	}
	sched := map[string]*summary.Schedule{}
	refs := []string{c.Pricing.RateScheduleRef}
	for _, sg := range c.Segments {
		refs = append(refs, sg.RateScheduleRef)
	}
	for _, r := range refs {
		sc, ok := a.cfg.Schedules[r]
		if !ok {
			return fmt.Errorf("%w: schedule %s", ErrPolicy, r)
		}
		sched[r] = sc
	}
	payer, err := c.PayerKey()
	if err != nil {
		return err
	}
	hash, err := c.Hash()
	if err != nil {
		return err
	}
	m, err := meter.New(meter.Config{Contract: c, Now: a.cfg.Now, MaxAhead: payerMaxAhead})
	if err != nil {
		return err
	}
	// A version 5 contract fixes the party limits for both parties; the
	// verify-only payee holds the channel to them as the key holder does.
	pol := channel.PayeePolicy{Now: a.cfg.Now}
	threshold := 0
	a.headerStale = 0
	if l, ok := contract.PartyLimitsOf(c); ok {
		pol.SafetyBlocks, pol.MinRefundBlocks, pol.BanBudget = uint32(l.SafetyBlocks), uint32(l.MinRefundBlocks), uint32(l.RefusalBudget)
		threshold, a.headerStale = int(l.DisputeAfterFlags), time.Duration(l.HeaderStaleSec)*time.Second
	}
	rec, err := reconcile.New(reconcile.Config{Contract: c, Schedules: sched, DisputeThreshold: threshold})
	if err != nil {
		return err
	}
	// Verify-only: no signer. Settlement keys come from signed key windows.
	py, err := channel.NewPayee(c, agentKeys{a}, nil, pol)
	if err != nil {
		return err
	}
	a.c, a.hash, a.payer, a.sched, a.m, a.rec, a.payee = c, hash, payer, sched, m, rec, py
	a.gate = enforce.NewGate(enforce.GateConfig{
		Channel: ch.String(), Payer: keys.PubKeyHex(payer), Schema: c.Arrangement.LeafSchema,
		Subjects: append([]string(nil), c.Arrangement.Subjects...), Terms: enforce.TermsOf(c),
		Escalator: a.cfg.Escalator, StaleAfter: a.cfg.StaleAfter, Now: a.cfg.Now, HoldStop: !c.NetSettle(),
	})
	a.gate.SetPrepayCap(c.Settlement.PrepayCapSat)
	// A hold applies before the gate can reach the board (onDescLocked).
	a.holdLocked(a.cfg.Now())
	// The gate goes on the board with the first funded leg (onDescLocked):
	// an unfunded contract names no subject in the feed.
	a.waiting.feed(a.m, a.c, a.cfg.Now(), false)
	return nil
}

// agentKeys is the verify-only payee's KeySource: the settlement keys and
// the close key the payee pushed in signed windows. A seq past the last
// window is the exhausted-window case.
type agentKeys struct{ a *Agent }

func (k agentKeys) SettlementKey(seq uint32) (*ec.PublicKey, error) {
	if pub := k.a.keys[seq]; pub != nil {
		return pub, nil
	}
	k.a.keyGap = true
	return nil, fmt.Errorf("no pushed key for seq %d (window through %d)", seq, k.a.keysMax)
}

func (k agentKeys) CloseKey() (*ec.PublicKey, error) {
	if k.a.closeKey != nil {
		return k.a.closeKey, nil
	}
	k.a.keyGap = true
	return nil, fmt.Errorf("no pushed close key")
}

func (a *Agent) onDescLocked(data []byte) {
	if a.c == nil || len(data) > lane.MaxDescriptorBytes+1024 {
		return
	}
	if _, err := canon.ParseLoose(data, canon.Limits{MaxBytes: lane.MaxDescriptorBytes + 1024, MaxDepth: 5, MaxMembers: lane.MaxKeyWindow + 64}); err != nil {
		a.refused["descriptor"]++
		return
	}
	var sd lane.SignedDoc
	if err := json.Unmarshal(data, &sd); err != nil {
		a.refused["descriptor"]++
		return
	}
	var head struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(sd.Doc, &head)
	switch head.Type {
	case lane.TypeLegDescriptor:
		l, err := a.desc.VerifyLeg(&sd)
		if err != nil {
			a.refused["descriptor"]++
			a.logLocked("refused", "leg descriptor: %v", err)
			return
		}
		// The payee signs a leg descriptor only for a funded leg: from the
		// first one the channel has paid, and its gate goes on the board
		// (even when the leg cannot be installed).
		if a.cfg.Board != nil && a.cfg.Board.Gate(a.cfg.Channel.String()) != a.gate {
			a.cfg.Board.Add(a.gate)
		}
		if err := a.payee.InstallLeg(l); err != nil {
			a.refused["descriptor"]++
			a.logLocked("refused", "install leg %d: %v", l.Index, err)
			return
		}
		a.logLocked("leg", "leg %d installed from the payee's signed descriptor (deposit %d)", l.Index, l.DepositSat)
	case lane.TypeKeyWindow:
		ks, ck, err := a.desc.VerifyWindow(&sd)
		if err != nil {
			a.refused["descriptor"]++
			a.logLocked("refused", "key window: %v", err)
			return
		}
		a.closeKey = ck
		for seq, k := range ks {
			a.keys[seq] = k
			if seq > a.keysMax {
				a.keysMax = seq
			}
		}
		a.keyGap = false
	default:
		a.refused["descriptor"]++
	}
}

func (a *Agent) reconcileLocked() {
	for {
		n := a.rec.Last() + 1
		payeeEnv, ok1 := a.own[n]
		payerEnv, ok2 := a.peer[n]
		if !ok1 || !ok2 {
			return
		}
		res, err := reconcileEnvs(a.rec, n, payerEnv, payeeEnv)
		if err != nil {
			a.logLocked("error", "reconcile %d: %v", n, err)
			return
		}
		delete(a.own, n)
		delete(a.peer, n)
		a.ownPages.forget(n)
		a.peerPages.forget(n)
		a.results[n] = res
		if floor, err := a.rateLocked(res.Summary); err == nil {
			a.forgiven.reconciled(n, floor, res.Summary.Units(), a.use[n])
			a.settleLocked()
		}
		delete(a.use, n)
		delete(a.results, n-4)
	}
}

func reconcileEnvs(rec *reconcile.Reconciler, n uint64, payerEnv, payeeEnv json.RawMessage) (*reconcile.Result, error) {
	ps, err := storedSide(payerEnv, nil)
	if err != nil {
		return nil, err
	}
	qs, err := storedSide(payeeEnv, nil)
	if err != nil {
		return nil, err
	}
	return rec.Reconcile(n, uint32(n), ps, qs)
}

func (a *Agent) rateLocked(sm *summary.Summary) (uint64, error) {
	sc, ok := a.sched[sm.RateScheduleRef]
	if !ok {
		return 0, ErrPolicy
	}
	return summary.Rate(sm, sc)
}

func (a *Agent) onCommitmentLocked(ctx context.Context, e *lane.Envelope, h uint32) {
	cm, err := channel.DecodeCommitment(e.Body)
	if err != nil {
		return
	}
	switch {
	case !a.caughtUp:
		// Reading history (a start or restart reads the channel from its
		// first record): the refund window is judged at the tip the
		// payee judged it at when it took the commitment, not at today's,
		// past which every old leg's window has run out. The tip is the
		// payee's word, so it is never taken above the tracker's (the core's
		// tip only rises: one too high would refuse all that follows), and a
		// record without one moves nothing.
		if a.liveTip > 0 && h > a.liveTip {
			h = a.liveTip
		}
		if h > 0 {
			a.payee.SetHeight(h)
		}
	case a.cfg.Tracker != nil:
		if h, err := a.cfg.Tracker.CurrentHeight(ctx); err == nil {
			a.payee.SetHeight(h)
			a.hdr.observe(h, a.cfg.Now())
		}
	}
	var sum channel.Summary
	last := a.rec.Last()
	type cand struct {
		sm     *summary.Summary
		period uint64
	}
	cands := []cand{}
	for n := last; n > 0 && n+3 > last; n-- {
		if r := a.results[n]; r != nil {
			cands = append(cands, cand{r.Summary, n})
		}
	}
	if lat := a.rec.Latest(); last > 0 && a.results[last] == nil && lat != nil {
		cands = append(cands, cand{lat, last}) // from a tee checkpoint
	}
	if last == 0 {
		cands = append(cands, cand{summary.Empty(a.c, 1), 0})
	}
	period := last
	for _, c := range cands {
		w := c.sm.WithSeq(cm.Seq)
		h, err := w.Hash()
		if err != nil || h != cm.SummaryHash {
			continue
		}
		root, _ := w.UsageRoot()
		floor, err := a.rateLocked(w)
		if err != nil {
			continue
		}
		sum, period = channel.Summary{Hash: h, UsageRoot: root, FloorSat: floor}, c.period
		break
	}
	if cm.Seq == settle.SeqClose && sum.Hash == cm.SummaryHash && period < last {
		// As the station: the close pays the final settled floor, so
		// its summary must be the latest reconciled period.
		a.refused[channel.Reason(channel.ErrCloseNotFinal)]++
		a.logLocked("refused", "close over period %d: period %d is reconciled, the close must cover it", period, last)
		return
	}
	if _, err := a.payee.Accept(cm, sum, nil); err != nil {
		if a.gone && errors.Is(err, channel.ErrSummary) {
			// Over a summary the payee has collected: the payee verified it,
			// and says in LEG_SETTLED which one it settled the leg with.
			if a.skipped[cm.Leg] == nil {
				a.skipped[cm.Leg] = map[uint32]uint64{}
			}
			a.skipped[cm.Leg][cm.Seq] = cm.CumulativeSat
			return
		}
		a.refused[channel.Reason(err)]++
		a.logLocked("refused", "commitment seq %d: %v", cm.Seq, err)
		return
	}
	if cm.Seq == settle.SeqClose && a.gate != nil {
		a.gate.Close(a.cfg.Now())
	}
}

func (a *Agent) onLegSettledLocked(m *channel.LegSettled) {
	if m.Seq == settle.SeqClose {
		if a.gate != nil {
			a.gate.Close(a.cfg.Now())
		}
		return
	}
	was, again := a.told[m.Leg]
	a.told[m.Leg] = *m
	if a.payee.ActiveLeg() != m.Leg {
		if !again || !a.settledAnewLocked(&was, m) {
			a.refundToldLocked(m)
		}
		return
	}
	// A roll settles the best (Freeze, with the next leg funded); a
	// settlement the payee made on its own names the commitment it took and
	// the credit it returned, and the next leg starts from the net.
	var err error
	b := a.payee.BestOnLeg(m.Leg)
	if cum, ok := a.skipped[m.Leg][m.Seq]; ok {
		a.settleSkippedLocked(m, cum)
	} else if m.RefundSat == 0 && b != nil && b.Commitment.Seq == m.Seq {
		_, err = a.payee.Freeze(m.Leg)
		if id, ok := a.payee.FundingTxid(m.Leg + 1); err == nil && ok && id == m.Txid {
			// A re-anchor: its output 1 is the next leg, and it paid the
			// settled floor of the commitment's summary.
			base := b.Commitment.CumulativeSat - b.Out0Sat()
			if cum, ok := channel.ReanchorCumulative(base, b.Summary.FloorSat, b.Commitment.CumulativeSat); ok {
				if err := a.payee.Rebase(m.Leg, cum); err != nil {
					a.logLocked("error", "leg %d re-anchored: %v", m.Leg, err)
				}
			}
		}
	}
	if m.RefundSat != 0 {
		a.returned[m.RefundTxid] = true
	}
	if err != nil || m.RefundSat != 0 || a.payee.ActiveLeg() == m.Leg {
		if _, err := a.payee.SettleLeg(m.Leg, m.Seq, m.RefundSat); err != nil {
			a.logLocked("error", "leg %d settled: %v", m.Leg, err)
		}
	}
	delete(a.skipped, m.Leg)
	a.settledAtLocked()
	a.logLocked("leg", "leg %d settled by seq %d (payee-signed LEG_SETTLED)", m.Leg, m.Seq)
}

// settleSkippedLocked ends the active leg at commitment m.Seq, which was over
// a summary the payee has collected: cum is what the payer signed, in its own
// envelope, and the payee signed that it settled the leg with it. A re-anchor
// keeps the settled floor instead, which the next leg's descriptor carries.
func (a *Agent) settleSkippedLocked(m *channel.LegSettled, cum uint64) {
	net := cum - min(m.RefundSat, cum)
	if id, ok := a.payee.FundingTxid(m.Leg + 1); ok && id == m.Txid {
		net, _ = a.payee.Base(m.Leg + 1)
	}
	if err := a.payee.SettleUnseen(m.Leg, m.Seq, cum, net); err != nil {
		a.logLocked("error", "leg %d settled: %v", m.Leg, err)
	}
}

// settledAtLocked takes the settled floor as of the last leg's settlement.
func (a *Agent) settledAtLocked() {
	if lat := a.rec.Latest(); lat != nil {
		if floor, err := a.rateLocked(lat); err == nil {
			a.settledAt = satAdd(floor, a.late)
		}
	}
}

// settledAnewLocked mirrors a LEG_SETTLED that takes back what the one
// before (was) said of the leg: its settlement can never be mined and the leg
// ended with nothing settled (seq 0), or the credit refund it named can never
// be. The payee does neither once the payer signed on the next leg.
func (a *Agent) settledAnewLocked(was, m *channel.LegSettled) bool {
	net, ok := a.payee.Net(m.Leg)
	switch {
	case !ok:
		return false
	case m.Seq == 0 && was.Seq != 0:
		base, _ := a.payee.Base(m.Leg)
		net = base - min(m.RefundSat, base)
	case m.Seq == was.Seq && m.RefundSat == 0 && was.RefundSat != 0:
		net += was.RefundSat
	default:
		return false
	}
	if err := a.payee.RebaseOver(m.Leg, net); err != nil {
		a.logLocked("error", "leg %d settled anew: %v", m.Leg, err)
		return true
	}
	if m.RefundSat != 0 {
		a.returned[m.RefundTxid] = true
	}
	a.logLocked("leg", "leg %d: its settlement or credit refund can never be mined; the leg ends at %d", m.Leg, net)
	return true
}

// refundToldLocked mirrors a LEG_SETTLED sent again for a settled leg, now
// naming a credit refund mined after the first one: the leg's net moves down
// by it, once.
func (a *Agent) refundToldLocked(m *channel.LegSettled) {
	if m.RefundSat == 0 || a.returned[m.RefundTxid] {
		return
	}
	if _, ok := a.payee.FundingTxid(m.Leg + 1); ok {
		return
	}
	net, ok := a.payee.Net(m.Leg)
	if !ok {
		return
	}
	if err := a.payee.Rebase(m.Leg, net-min(m.RefundSat, net)); err != nil {
		a.logLocked("error", "leg %d credit refund: %v", m.Leg, err)
		return
	}
	a.returned[m.RefundTxid] = true
}

// closeBoundLocked is how many periods one Follow may close: the
// configured bound, or the periods ended in one step interval plus one when
// that is more (as Station.closeBoundLocked).
func (a *Agent) closeBoundLocked() int {
	limit := a.cfg.CatchUpPeriods
	iv := time.Duration(a.c.Settlement.IntervalSec) * time.Second
	if st := a.cfg.StepInterval; st > 0 && iv > 0 {
		if per := int(min((st+iv-1)/iv, 1<<20)) + 1; per > limit {
			limit = per
		}
	}
	return limit
}

// closePeriodsLocked closes every period whose end plus grace has passed,
// at most closeBoundLocked of them in one call (the rest in later calls),
// so a long backlog never holds the lock unbounded, and reports whether none
// it can close is left. A period waits for the meter as the payee's do
// (meterAt.past), and longer: the agent bills nothing, so it has no need to
// close one short (behindLocked). One whose meter cannot say how far it has
// read waits until it was asked since the period ended. What is owed of it counts meanwhile as
// far as it is read. Closing is local bookkeeping only: nothing is signed or
// paid here.
func (a *Agent) closePeriodsLocked() bool {
	now := a.cfg.Now()
	limit := a.closeBoundLocked()
	for closed := 0; ; closed++ {
		n := a.m.Closed() + 1
		_, end, err := summary.PeriodBounds(a.c, n)
		if err != nil || now.Before(end.Add(a.cfg.Grace)) || !end.Before(a.c.End().Add(time.Second)) || !a.meterPastLocked(n, end) {
			a.waiting.feed(a.m, a.c, now, true)
			return true
		}
		if closed >= limit {
			return false
		}
		use := closeSpend(a.c, a.m, n, a.sched)
		if _, err := a.m.Close(n); err != nil {
			a.logLocked("error", "close period %d: %v", n, err)
			return false
		}
		sat, late, err := use()
		if err == nil {
			a.spend.own(n, sat)
		}
		a.ownCloseLocked(n, late)
		a.waiting.feed(a.m, a.c, now, false)
	}
}

// unseenLocked reports whether the payer's last commitment on the active leg
// is one this agent cannot verify, its summary collected. A payer's next
// commitment ends it, and only a tee with collected records starts it.
func (a *Agent) unseenLocked() bool {
	var best uint32
	if b := a.payee.Best(); b != nil {
		best = b.Commitment.Seq
	}
	for seq := range a.skipped[a.payee.ActiveLeg()] {
		if seq > best {
			return true
		}
	}
	return false
}

// evaluateLocked runs the gate. An agent that has not read the tee to its end
// (current is false), or has not seen the last commitment, never decides
// against the payer: what it has is enough, or the last state holds on the
// gate's timers.
func (a *Agent) evaluateLocked(now time.Time, current bool) {
	if a.payee.Closed() {
		a.gate.Close(now)
		return
	}
	owed, err := a.owedLocked()
	if err != nil {
		a.gate.Tick(now)
		return
	}
	// Late owed returns are owed on top, and metering differences within the
	// contract's tolerance are forgiven, as at the payee's own gate.
	owed -= min(a.forgiven.Sat, owed)
	if a.failing || a.wait != nil {
		// Its own meter lags: what the payee reported counts.
		if said, err := a.reportedOwedLocked(); err == nil {
			owed = max(owed, said)
		}
	}
	in := a.inputsLocked(owed)
	before := a.gate.Status()
	var after enforce.Status
	if unseen := a.unseenLocked(); unseen || !current {
		if current && enforce.Funded(in) {
			a.gate.ControlSeen(now)
		}
		after = a.gate.EvaluateBehind(now, in)
	} else {
		after = a.gate.Evaluate(now, in)
	}
	if before.State != after.State || before.Action != after.Action {
		a.logLocked("gate", "%s/%s -> %s/%s (best %d, owed %d, lookahead %d, stale %v)", before.State, before.Action, after.State, after.Action, in.BestSat, in.OwedSat, in.LookaheadSat, after.Stale)
	}
}

// inputsLocked is the predicate's inputs with owed.
func (a *Agent) inputsLocked(owed uint64) enforce.Inputs {
	through := uint64(math.MaxUint64)
	if a.joined && a.silent == "" {
		through = a.m.Closed()
	}
	in := enforce.Inputs{OwedSat: satAdd(owed, a.late), LookaheadSat: enforce.TermsOf(a.c).Lookahead(a.spend.Expected(through)), BestSat: a.payee.Enforceable()}
	if a.payee.ActiveLeg() == 0 {
		in.BestSat = min(in.BestSat, a.settledAt)
	}
	return in
}

// evaluateReportedLocked runs the gate of an agent that has read the tee to
// its end and not its own meter: a payer that the payee's account does not
// fund is not served, and one it funds is on the gate's timers.
func (a *Agent) evaluateReportedLocked(now time.Time) {
	owed, err := a.reportedOwedLocked()
	if err != nil || a.payee.Closed() || a.unseenLocked() {
		a.gate.Tick(now)
		return
	}
	a.gate.Evaluate(now, a.inputsLocked(owed))
}

// AgentInfo is a read-only view of an agent.
type AgentInfo struct {
	Following  bool
	Reconciled uint64
	BestSeq    uint32
	BestCum    uint64
	ActiveLeg  uint32
	Gate       *enforce.Status
	Refused    map[string]uint64
	Since      uint64
	HoldsKey   bool // always false: asserted by tests
}

// Info returns the agent's state.
func (a *Agent) Info() AgentInfo {
	a.mu.Lock()
	defer a.mu.Unlock()
	in := AgentInfo{Following: a.c != nil, Since: a.since, Refused: map[string]uint64{}}
	for k, v := range a.refused {
		in.Refused[k] = v
	}
	if a.c == nil {
		return in
	}
	in.Reconciled = a.rec.Last()
	if b := a.payee.Best(); b != nil {
		in.BestSeq, in.BestCum = b.Commitment.Seq, b.Commitment.CumulativeSat
	}
	in.ActiveLeg = a.payee.ActiveLeg()
	st := a.gate.Status()
	in.Gate = &st
	return in
}

// Reconciled is the agent's reconciled summary hash of period n, if kept.
func (a *Agent) Reconciled(n uint64) ([32]byte, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if r := a.results[n]; r != nil {
		return r.Hash, true
	}
	return [32]byte{}, false
}

// errNoTee is what a cut tee returns (the simulation's control outage).
var errNoTee = errors.New("station: tee unavailable")

// CutTee is a TeeSource that always fails: a control-plane outage.
type CutTee struct{}

// Tee implements TeeSource.
func (CutTee) Tee(context.Context, string, uint64) (*TeeResponse, error) { return nil, errNoTee }

// Contract is the contract the agent follows (nil until the tee shows it).
func (a *Agent) Contract() *contract.Contract {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.c
}

// onCkptLocked takes one part of the payee's tee checkpoint (tee.go): the
// reconciler as of the last period the payee collected, signed by the
// pinned payee. Once every part is in and it is past what this agent has
// reconciled, it takes the reconciler from it and drops the summaries of
// the periods it covers.
func (a *Agent) onCkptLocked(data []byte) {
	var p teeCkptPart
	var head teeCkptHead
	if a.c == nil || json.Unmarshal(data, &p) != nil || json.Unmarshal(p.Head, &head) != nil ||
		head.Type != teeCkptType || head.ChannelID != a.cfg.Channel.String() || head.Parts < 1 || p.Part < 0 || p.Part >= head.Parts {
		a.refused["checkpoint"]++
		return
	}
	if head.Through <= a.rec.Last() {
		a.gone = false // it has read the periods collected
		return
	}
	if string(p.Head) != a.ckptHead {
		sig, err := hex.DecodeString(p.Sig)
		if err != nil || keys.VerifyCheckpoint(a.cfg.Payee, a.cfg.Channel, p.Head, sig) != nil {
			a.refused["checkpoint"]++
			a.logLocked("refused", "tee checkpoint: signature")
			return
		}
		a.ckptHead, a.ckptParts = string(p.Head), make([][]byte, head.Parts)
	}
	a.ckptParts[p.Part] = p.Data
	var body []byte
	for _, d := range a.ckptParts {
		if d == nil {
			return
		}
		body = append(body, d...)
	}
	a.ckptHead, a.ckptParts = "", nil
	sum := sha256.Sum256(body)
	var st reconcile.State
	if len(body) != head.BodyBytes || hex.EncodeToString(sum[:]) != head.BodySHA256 || json.Unmarshal(body, &st) != nil || st.Last != head.Through {
		a.refused["checkpoint"]++
		return
	}
	if err := a.rec.Import(&st); err != nil {
		a.refused["checkpoint"]++
		a.logLocked("refused", "tee checkpoint: %v", err)
		return
	}
	for n := range a.own {
		if n <= head.Through {
			delete(a.own, n)
		}
	}
	for n := range a.peer {
		if n <= head.Through {
			delete(a.peer, n)
		}
	}
	for n := range a.use {
		if n <= head.Through {
			delete(a.use, n)
		}
	}
	a.ownPages.forget(head.Through)
	a.peerPages.forget(head.Through)
	a.gone = false
	if a.payee.ActiveLeg() == 0 {
		a.settledAtLocked()
	}
	for n := range a.results {
		if n+4 <= head.Through {
			delete(a.results, n)
		}
	}
	a.logLocked("checkpoint", "the payee collected periods through %d: reconciled state taken from its signed checkpoint", head.Through)
	a.reconcileLocked()
}
