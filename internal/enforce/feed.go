package enforce

import (
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
)

// FeedVersion is the feed's v (shared with bgateway, design 5.1; frozen at
// first publish, design section 10 item 12).
const FeedVersion = 1

// Throttle is the token bucket a throttled subject gets (design 5.1). Its
// numbers are an operator or tier choice (design section 7); the PoC passes
// labeled example values.
type Throttle struct {
	BytesPerSecond   uint64 `json:"bytes_per_second"`
	PacketsPerSecond uint64 `json:"packets_per_second"`
}

// Entry is one subject's state in the feed: funded|throttled|dropped.
type Entry struct {
	Since string `json:"since"`
	State Action `json:"state"`
}

// PayerEntry is one payer's state across its channels: the most restrictive
// action of its open channels (one channel per payer and operator is
// DESIGN's cardinality; with several, a payer is funded only when every open
// channel is). A closed channel counts only when every channel of the payer
// is closed, so a payer that rolled to a replacement channel reads as that
// channel, not as the closed one.
type PayerEntry struct {
	Channels []string `json:"channels"`
	Gate     State    `json:"gate"`
	Since    string   `json:"since"`
	State    Action   `json:"state"`
}

// ChannelEntry is one channel's own state: its payer, its leaf schema and
// subjects, its gate and the action. A consumer that admits a payer on one
// named channel (a door that takes the channel id as its proof) reads this,
// never the payer's aggregate, which a second open channel would lift, and
// checks the schema is the one it meters (a gateway-v1 channel for a router).
//
// StaleWindows is the contract's enforcement.stale_windows (1 for a
// version 3 contract): how many credit windows a consumer of this entry
// holds it once the feed goes stale, before it throttles a funded payer.
// It is an additive member, always written by this feed; a reader that
// ignores it, or reads a feed without it, holds one window.
//
// SettleBlocks is a net-settle contract's enforcement.settle_blocks (6
// when the term is absent), written with stale_windows on a net-settle
// channel and absent on any other: the blocks past a period's end its
// payment's proof may take before the gate throttles, and stale_windows
// times as many more before it lapses.
//
// IntervalSec is the contract's settlement.interval_sec, the period the
// payee reconciles usage on: an additive member, always written by this
// feed, so a portal or an edge can check its meter period against it. A
// feed without it decodes to 0 (unknown).
type ChannelEntry struct {
	Gate         State    `json:"gate"`
	IntervalSec  uint64   `json:"interval_sec,omitempty"`
	Payer        string   `json:"payer"`
	Schema       string   `json:"schema"`
	SettleBlocks uint64   `json:"settle_blocks,omitempty"`
	Since        string   `json:"since"`
	StaleWindows uint64   `json:"stale_windows,omitempty"`
	State        Action   `json:"state"`
	Subjects     []string `json:"subjects"`
}

// validState and validAction: the feed's vocabularies.
func validState(s State) bool {
	switch s {
	case StateFunded, StateLapsed, StateDelinquent, StateClosed:
		return true
	}
	return false
}

func validAction(a Action) bool {
	switch a {
	case ActionFunded, ActionThrottled, ActionDropped:
		return true
	}
	return false
}

// DefaultClosedGrace is how long a closed channel stays listed in the feed
// (channels, and its payer's channels list) before it is left out, so a
// long-lived payer's list stays bounded. A consumer reads a channel the
// feed does not list as not funded.
const DefaultClosedGrace = time.Hour

// Feed is the funded-state feed document (design 5.1), canonical JSON:
//
//	{"channels":{<channel id>:{"gate":"...","payer":<key>,"since":"...","state":"..."}},
//	 "credit_window_ms":n,"generated_at":"...","payers":{<key>:{...}},
//	 "publishers":{<33-byte hex>:{"since":"...","state":"funded|throttled|dropped"}},
//	 "subjects":{<id>:{...}},"throttle":{...},"v":1}
//
// "publishers" carries gateway-v1 subjects (the bgateway router's input, keyed
// by publisher key exactly as design 5.1 says); "subjects" carries every
// other schema's subjects (usage-v1 consumer ids for a listener admission
// input, flow5-v1 link ids for a station's interface); "payers" answers the
// per-payer question.
//
// A subject in several channels: within one payer, the most permissive of
// that payer's open channels (any of its funded channels pays for it; its
// closed channels count only when all are closed); across payers, the most
// restrictive. So a second payer naming a subject it does not own can never
// lift another payer's throttle or drop (subject ownership is the broker
// record seam; the payee server also refuses such a contract).
type Feed struct {
	Channels       map[string]ChannelEntry `json:"channels"`
	CreditWindowMS uint64                  `json:"credit_window_ms"`
	GeneratedAt    string                  `json:"generated_at"`
	Payers         map[string]PayerEntry   `json:"payers"`
	Publishers     map[string]Entry        `json:"publishers"`
	Subjects       map[string]Entry        `json:"subjects"`
	Throttle       Throttle                `json:"throttle"`
	V              uint64                  `json:"v"`
}

// FeedLimits bounds a feed document a consumer reads.
var FeedLimits = canon.Limits{MaxBytes: 8 << 20, MaxDepth: 4, MaxMembers: 1 << 18}

// DecodeFeed parses a feed (for consumers and tests): canonical JSON within
// FeedLimits, v 1, and every publisher and payer key through the strict gate.
func DecodeFeed(b []byte) (*Feed, error) {
	var f Feed
	if err := canon.Unmarshal(b, FeedLimits, &f); err != nil {
		return nil, err
	}
	if f.V != FeedVersion {
		return nil, fmt.Errorf("enforce: feed v %d", f.V)
	}
	for k := range f.Publishers {
		if _, err := keys.ParsePubKeyHex(k); err != nil {
			return nil, fmt.Errorf("enforce: feed publisher: %w", err)
		}
	}
	for k := range f.Payers {
		if _, err := keys.ParsePubKeyHex(k); err != nil {
			return nil, fmt.Errorf("enforce: feed payer: %w", err)
		}
	}
	for id, e := range f.Channels {
		if _, err := keys.ParseChannelID(id); err != nil {
			return nil, fmt.Errorf("enforce: feed channel %.70q: %w", id, err)
		}
		if _, err := keys.ParsePubKeyHex(e.Payer); err != nil {
			return nil, fmt.Errorf("enforce: feed channel %.70s payer: %w", id, err)
		}
		if !validState(e.Gate) || !validAction(e.State) {
			return nil, fmt.Errorf("enforce: feed channel %.70s: gate %.20q state %.20q", id, e.Gate, e.State)
		}
		if e.StaleWindows > contract.MaxStaleWindows || e.SettleBlocks > contract.MaxSettleBlocks || e.IntervalSec > contract.MaxIntervalSec {
			return nil, fmt.Errorf("enforce: feed channel %.70s: stale_windows %d, settle_blocks %d, interval_sec %d", id, e.StaleWindows, e.SettleBlocks, e.IntervalSec)
		}
	}
	return &f, nil
}

// Board collects the gates a process runs and publishes their feed. Safe for
// concurrent use.
type Board struct {
	mu          sync.Mutex
	gates       map[string]*Gate
	throttle    Throttle
	now         func() time.Time
	closedGrace time.Duration
	held        bool // Hold: no feed served or written until Ready
}

// ErrNotReady is a feed asked for while the board is held (Hold): the
// process has not yet restored or caught up with its channels, and an
// empty or partial feed would read as every channel unfunded.
var ErrNotReady = errors.New("enforce: the feed is not ready (channels not yet restored)")

// Hold stops the board serving and writing its feed until Ready: a process
// calls it before it restores its channels after a restart.
func (b *Board) Hold() {
	b.mu.Lock()
	b.held = true
	b.mu.Unlock()
}

// Ready lets the board serve and write its feed.
func (b *Board) Ready() {
	b.mu.Lock()
	b.held = false
	b.mu.Unlock()
}

func (b *Board) isHeld() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.held
}

// NewBoard returns an empty board.
func NewBoard(th Throttle, now func() time.Time) *Board {
	if now == nil {
		now = time.Now
	}
	return &Board{gates: map[string]*Gate{}, throttle: th, now: now, closedGrace: DefaultClosedGrace}
}

// SetClosedGrace sets how long a closed channel stays listed in the feed;
// 0 or less is DefaultClosedGrace.
func (b *Board) SetClosedGrace(d time.Duration) {
	if d <= 0 {
		d = DefaultClosedGrace
	}
	b.mu.Lock()
	b.closedGrace = d
	b.mu.Unlock()
}

// listed reports whether a channel is listed in the feed at now: every
// channel that is not closed, and a closed one within the grace.
func (b *Board) listed(st Status, now time.Time) bool {
	if st.State != StateClosed {
		return true
	}
	b.mu.Lock()
	grace := b.closedGrace
	b.mu.Unlock()
	since, err := canon.ParseTime(st.Since)
	return err == nil && now.Sub(since) < grace
}

// Add registers a gate under its channel id (replacing any before it).
func (b *Board) Add(g *Gate) {
	b.mu.Lock()
	b.gates[g.Config().Channel] = g
	b.mu.Unlock()
}

// Remove drops a channel's gate.
func (b *Board) Remove(channel string) {
	b.mu.Lock()
	delete(b.gates, channel)
	b.mu.Unlock()
}

// Gate returns a channel's gate, or nil.
func (b *Board) Gate(channel string) *Gate {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.gates[channel]
}

func (b *Board) statuses() ([]Status, []Terms) {
	b.mu.Lock()
	gs := make([]*Gate, 0, len(b.gates))
	for _, g := range b.gates {
		gs = append(gs, g)
	}
	b.mu.Unlock()
	type pair struct {
		st Status
		t  Terms
	}
	ps := make([]pair, 0, len(gs))
	for _, g := range gs {
		ps = append(ps, pair{g.Status(), g.Config().Terms})
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i].st.Channel < ps[j].st.Channel })
	out := make([]Status, len(ps))
	terms := make([]Terms, len(ps))
	for i, p := range ps {
		out[i], terms[i] = p.st, p.t
	}
	return out, terms
}

// Feed builds the feed document now.
func (b *Board) Feed() *Feed {
	sts, terms := b.statuses()
	now := b.now()
	f := &Feed{
		Channels:    map[string]ChannelEntry{},
		GeneratedAt: canon.FormatTime(now), Payers: map[string]PayerEntry{},
		Publishers: map[string]Entry{}, Subjects: map[string]Entry{}, Throttle: b.throttle, V: FeedVersion,
	}
	for i, t := range terms {
		ms := uint64(t.CreditWindow() / time.Millisecond)
		if i == 0 || ms < f.CreditWindowMS {
			f.CreditWindowMS = ms
		}
	}
	// open[payer]: the payer has at least one channel that is not closed.
	open := map[string]bool{}
	for _, st := range sts {
		if st.State != StateClosed {
			open[st.Payer] = true
		}
	}
	counts := func(st Status) bool { return st.State != StateClosed || !open[st.Payer] }
	// Subjects: most permissive within a payer, then most restrictive
	// across payers.
	type subj struct {
		pub bool
		id  string
	}
	per := map[subj]map[string]Entry{}
	for _, st := range sts {
		if !counts(st) {
			continue
		}
		for _, s := range st.Subjects {
			k := subj{st.Schema == contract.SchemaBgwV1, s}
			m := per[k]
			if m == nil {
				m = map[string]Entry{}
				per[k] = m
			}
			if cur, ok := m[st.Payer]; !ok || st.Action.rank() < cur.State.rank() {
				m[st.Payer] = Entry{Since: st.Since, State: st.Action}
			}
		}
	}
	for k, m := range per {
		dst := f.Subjects
		if k.pub {
			dst = f.Publishers
		}
		for _, e := range m {
			if cur, ok := dst[k.id]; !ok || e.State.rank() > cur.State.rank() {
				dst[k.id] = e
			}
		}
	}
	for i, st := range sts {
		pe, ok := f.Payers[st.Payer]
		if counts(st) && (!ok || pe.State == "" || st.Action.rank() > pe.State.rank()) {
			pe.State, pe.Gate, pe.Since = st.Action, st.State, st.Since
		}
		if b.listed(st, now) {
			pe.Channels = append(pe.Channels, st.Channel)
			subjects := append([]string{}, st.Subjects...)
			f.Channels[st.Channel] = ChannelEntry{Gate: st.State, IntervalSec: uint64(terms[i].Period / time.Second), Payer: st.Payer, Schema: st.Schema, Since: st.Since,
				StaleWindows: max(terms[i].StaleWindows, 1), SettleBlocks: terms[i].SettleBlocks, State: st.Action, Subjects: subjects}
		}
		if pe.Channels == nil {
			pe.Channels = []string{}
		}
		f.Payers[st.Payer] = pe
	}
	return f
}

// Encode is the feed's canonical bytes.
func (f *Feed) Encode() ([]byte, error) { return canon.Marshal(f) }

// PayerStatus answers GET /v1/funded?payer=<key>.
type PayerStatus struct {
	Action         Action   `json:"action"`
	Channels       []Status `json:"channels"`
	CreditWindowMS uint64   `json:"credit_window_ms"`
	Gate           State    `json:"gate"`
	GeneratedAt    string   `json:"generated_at"`
	Payer          string   `json:"payer"`
	Since          string   `json:"since"`
	V              uint64   `json:"v"`
}

// ErrUnknownPayer is returned for a payer with no channel on the board.
var ErrUnknownPayer = errors.New("enforce: no channel for this payer")

// Payer returns one payer's status. The key passes the strict gate first.
func (b *Board) Payer(hexKey string) (*PayerStatus, error) {
	pub, err := keys.ParsePubKeyHex(hexKey)
	if err != nil {
		return nil, err
	}
	want := keys.PubKeyHex(pub)
	f := b.Feed()
	pe, ok := f.Payers[want]
	if !ok {
		return nil, ErrUnknownPayer
	}
	sts, _ := b.statuses()
	now := b.now()
	ps := &PayerStatus{
		Action: pe.State, Gate: pe.Gate, Since: pe.Since, Payer: want, V: FeedVersion,
		GeneratedAt: f.GeneratedAt, CreditWindowMS: f.CreditWindowMS,
	}
	for _, st := range sts {
		// The same channels the feed lists: a closed one only within the
		// grace.
		if st.Payer == want && b.listed(st, now) {
			ps.Channels = append(ps.Channels, st)
		}
	}
	return ps, nil
}

// maxQuery bounds the query string the handler reads.
const maxQuery = 256

// Handler serves the feed read-only:
//
//	GET /v1/funded                 the whole feed
//	GET /v1/funded?payer=<key>     one payer (400 for a key the strict gate refuses, 404 when unknown)
//	GET /v1/funded?subject=<id>    one subject's entry (404 when unknown)
//
// While the board is held (Hold) every request is answered 503.
func (b *Board) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/funded", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			writeErr(w, http.StatusMethodNotAllowed, "method")
			return
		}
		if len(r.URL.RawQuery) > maxQuery {
			writeErr(w, http.StatusBadRequest, "query too long")
			return
		}
		if b.isHeld() {
			w.Header().Set("Retry-After", "1")
			writeErr(w, http.StatusServiceUnavailable, "not ready")
			return
		}
		q := r.URL.Query()
		switch {
		case q.Has("payer"):
			ps, err := b.Payer(q.Get("payer"))
			switch {
			case errors.Is(err, ErrUnknownPayer):
				writeErr(w, http.StatusNotFound, "unknown payer")
			case err != nil:
				writeErr(w, http.StatusBadRequest, "payer key refused")
			default:
				writeDoc(w, ps)
			}
		case q.Has("subject"):
			s := q.Get("subject")
			f := b.Feed()
			e, ok := f.Subjects[s]
			if !ok {
				e, ok = f.Publishers[s]
			}
			if !ok {
				writeErr(w, http.StatusNotFound, "unknown subject")
				return
			}
			writeDoc(w, struct {
				Entry
				Subject string `json:"subject"`
			}{e, s})
		default:
			writeDoc(w, b.Feed())
		}
	})
	return mux
}

func writeDoc(w http.ResponseWriter, v any) {
	b, err := canon.Marshal(v)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "encode")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(b)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	b, _ := canon.Marshal(map[string]string{"error": msg})
	_, _ = w.Write(b)
}

// WriteFile writes the feed atomically to path (for a consumer that polls a
// file instead of HTTP).
//
// While the board is held (Hold) it writes nothing and returns ErrNotReady,
// so a consumer keeps the last file, which goes stale on its own.
func (b *Board) WriteFile(path string) error {
	if b.isHeld() {
		return ErrNotReady
	}
	doc, err := b.Feed().Encode()
	if err != nil {
		return err
	}
	return AtomicWrite(path, doc, 0o644)
}
