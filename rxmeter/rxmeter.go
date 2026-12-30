// Package rxmeter is a channel-mode consumer's own receive counter: it counts
// what reached the consumer, per contract period aligned to the Unix epoch,
// and serves the records on the usage tee wire that bflow-payer's
// usage-tee meter reads (-meter usage-tee:http://127.0.0.1:<port>/v1/usage/tee:<edge>).
//
// The counter is the consumer's side of the channel. It is never a copy of
// the edge's records: the payer pays on what its own software received, and
// the payee reconciles that against the edge's journal.
//
// Records have the 1BSV listener's metering record shape: per-period deltas,
// lifetime cumulatives, the meter epoch, a stable record id, the contract
// channel stamp with its channel-local cumulatives, and the fresh mark. Periods are aligned to the Unix epoch
// (the listener's -meter-align); the first period after start or Reset is a
// partial marked fresh, Flush emits the open period as a final partial, and
// an idle period still emits a zero record so the payer's view is continuous.
package rxmeter

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Counted dimensions a Counter declares on its tee ("counts"): the payer
// refuses a contract that prices a dimension its counter does not count.
// Classes means per-class volumes; a counter never counts ingress.
const (
	CountBytes   = "bytes"
	CountPackets = "packets"
	CountTxs     = "txs"
	CountClasses = "classes"
)

// AllCounts is every dimension a Counter can count.
var AllCounts = []string{CountBytes, CountPackets, CountTxs, CountClasses}

// DefaultCounts is what a Counter counts unless Config.Counts says more:
// txs and classes are opt-in, declared only by an importer that counts
// members (AddClass with real txs and class names).
var DefaultCounts = []string{CountBytes, CountPackets}

// DefaultClass is the class Add counts into.
const DefaultClass = "tx"

// DefaultRetain is how many records a Counter keeps for its tee.
const DefaultRetain = 4096

// maxLimit bounds the records one tee read returns.
const maxLimit = 10000

// ClassVolume is one class's share of a period.
type ClassVolume struct {
	Bytes   uint64 `json:"bytes"`
	Packets uint64 `json:"packets"`
	Txs     uint64 `json:"txs"`
}

// Record is one period's usage, in the listener's record shape (shard-listener
// metering usageWire) plus seq, the tee's position of the record.
type Record struct {
	ConsumerID   string                 `json:"consumer_id"`
	EdgeID       string                 `json:"edge_id,omitempty"`
	Bytes        uint64                 `json:"bytes"`
	Packets      uint64                 `json:"packets"`
	Txs          uint64                 `json:"txs"`
	BytesTotal   uint64                 `json:"bytes_total"`
	PacketsTotal uint64                 `json:"packets_total"`
	TxsTotal     uint64                 `json:"txs_total"`
	Epoch        int64                  `json:"epoch,omitempty"`
	RecordID     string                 `json:"record_id,omitempty"`
	PeriodStart  string                 `json:"period_start,omitempty"`
	PeriodEnd    string                 `json:"period_end,omitempty"`
	Classes      map[string]ClassVolume `json:"classes,omitempty"`
	ChannelID    string                 `json:"channel_id,omitempty"`
	// ChannelBytesTotal, ChannelPacketsTotal and ChannelTxsTotal are on a
	// stamped record only: the cumulatives over this epoch's records
	// stamped with ChannelID (the listener's channel-local totals). The
	// payer bills their difference; the lifetime totals above also run over
	// unstamped records.
	ChannelBytesTotal   *uint64 `json:"channel_bytes_total,omitempty"`
	ChannelPacketsTotal *uint64 `json:"channel_packets_total,omitempty"`
	ChannelTxsTotal     *uint64 `json:"channel_txs_total,omitempty"`
	// ChannelSeries names the run of the channel-local cumulatives: a new
	// value each time they restart at zero (a new epoch or a new channel).
	ChannelSeries uint64 `json:"channel_series,omitempty"`
	Fresh         bool   `json:"fresh,omitempty"`
	IntervalSec   int64  `json:"interval_sec"`
	Seq           uint64 `json:"seq"`
}

// Config sets up a Counter.
type Config struct {
	// ConsumerID is the consumer id the contract names as its subject.
	ConsumerID string
	// EdgeID is the edge the consumer receives from.
	EdgeID string
	// ChannelID is the consumer's own contract channel (64 hex), stamped on
	// every record; empty until SetChannel, and a record without it is
	// skipped by the payer (the ordinary path).
	ChannelID string
	// Interval is the contract's interval_sec. Whole seconds, at least 1 s.
	Interval time.Duration
	// ScaleBP scales counted bytes, 10000 (the default) = exact. Tests only:
	// it reproduces a consumer whose meter disagrees with the edge's.
	ScaleBP uint64
	// Retain bounds the records kept for the tee (default DefaultRetain).
	Retain int
	// Token, when set, is the bearer token the tee requires.
	Token string
	// AllowRemote serves the tee to non-loopback clients. Off by default.
	AllowRemote bool
	// Now is the clock (default time.Now).
	Now func() time.Time
	// Counts is what the counter counts and declares on its tee, a subset
	// of AllCounts with bytes always in it (default DefaultCounts: bytes and
	// packets). Packets, txs and classes outside it are not recorded (a
	// byte-stream relay sees no packets the contract would mean).
	Counts []string
}

// Counter counts received traffic and serves the tee. Safe for concurrent use.
type Counter struct {
	cfg Config

	mu      sync.Mutex
	channel string
	epoch   int64
	start   time.Time // the open period's start
	fresh   bool      // the next record is fresh
	stopped bool      // Flush closed the series
	cls     map[string]ClassVolume
	b, p, t uint64 // open period, unscaled bytes
	tb      uint64 // cumulatives
	tp, tt  uint64
	// chFor is the channel the channel-local cumulatives cb, cp, ct run
	// for; they restart at zero with the epoch or a new channel.
	chFor      string
	cb, cp, ct uint64
	series     uint64 // the run of cb, cp, ct: a Unix ns, rising
	recs       []Record
	seq        uint64
	gen        uint64
}

// ErrConfig marks a Config the Counter refuses.
var ErrConfig = errors.New("rxmeter: config")

// New returns a Counter whose first period starts now and is marked fresh.
func New(cfg Config) (*Counter, error) {
	if cfg.ConsumerID == "" {
		return nil, fmt.Errorf("%w: no consumer id", ErrConfig)
	}
	if cfg.Interval < time.Second || cfg.Interval%time.Second != 0 {
		return nil, fmt.Errorf("%w: interval %s is not whole seconds", ErrConfig, cfg.Interval)
	}
	if cfg.ScaleBP == 0 {
		cfg.ScaleBP = 10000
	}
	if cfg.Retain <= 0 {
		cfg.Retain = DefaultRetain
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	counts, err := canonCounts(cfg.Counts)
	if err != nil {
		return nil, err
	}
	cfg.Counts = counts
	now := cfg.Now()
	c := &Counter{cfg: cfg, channel: cfg.ChannelID, gen: uint64(now.UnixNano())}
	c.begin(now, 0)
	return c, nil
}

// canonCounts checks a Counts list and returns it in AllCounts order.
func canonCounts(in []string) ([]string, error) {
	if len(in) == 0 {
		return append([]string(nil), DefaultCounts...), nil
	}
	have := map[string]bool{}
	for _, c := range in {
		ok := false
		for _, a := range AllCounts {
			ok = ok || a == c
		}
		if !ok {
			return nil, fmt.Errorf("%w: counts %q is not one of %v", ErrConfig, c, AllCounts)
		}
		have[c] = true
	}
	if !have[CountBytes] {
		return nil, fmt.Errorf("%w: counts must include bytes", ErrConfig)
	}
	var out []string
	for _, a := range AllCounts {
		if have[a] {
			out = append(out, a)
		}
	}
	return out, nil
}

func (c *Counter) counts(what string) bool {
	for _, x := range c.cfg.Counts {
		if x == what {
			return true
		}
	}
	return false
}

// Counts returns what the counter counts, as declared on its tee.
func (c *Counter) Counts() []string { return append([]string(nil), c.cfg.Counts...) }

// begin starts a new series at now. Caller holds mu (or owns c).
func (c *Counter) begin(now time.Time, prevEpoch int64) {
	c.epoch = max(now.Unix(), prevEpoch+1)
	c.start = now
	c.fresh = true
	c.stopped = false
	c.b, c.p, c.t, c.cls = 0, 0, 0, nil
	c.tb, c.tp, c.tt = 0, 0, 0
	c.chFor, c.cb, c.cp, c.ct = "", 0, 0, 0
}

// SetChannel sets the channel stamped on records closed from now on.
func (c *Counter) SetChannel(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.channel = id
}

// Add counts received traffic in class DefaultClass.
func (c *Counter) Add(bytes, packets, txs int) { c.AddClass(DefaultClass, bytes, packets, txs) }

// AddBytes counts received bytes and packets as one aggregate: no txs and
// no class (what a relay that cannot see inside a datagram knows).
func (c *Counter) AddBytes(bytes, packets int) { c.AddClass("", bytes, packets, 0) }

// AddClass counts received traffic in class ("" = the aggregate only). Negative values count as zero.
// After Flush nothing is counted until Reset.
func (c *Counter) AddClass(class string, bytes, packets, txs int) {
	b, p, t := uint64(max(bytes, 0)), uint64(max(packets, 0)), uint64(max(txs, 0))
	if !c.counts(CountPackets) {
		p = 0
	}
	if !c.counts(CountTxs) {
		t = 0
	}
	if !c.counts(CountClasses) {
		class = ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return
	}
	c.roll(c.cfg.Now())
	c.b += b
	c.p += p
	c.t += t
	if class == "" {
		return
	}
	if c.cls == nil {
		c.cls = map[string]ClassVolume{}
	}
	v := c.cls[class]
	v.Bytes += b
	v.Packets += p
	v.Txs += t
	c.cls[class] = v
}

// Tick closes every period that has ended, emitting zero records for idle
// ones. The tee read ticks too; a relay ticks on a timer as well.
func (c *Counter) Tick() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.stopped {
		c.roll(c.cfg.Now())
	}
}

// Reset restarts the series: the open period is emitted as a final partial,
// the cumulatives restart from zero under a new epoch, and the next record
// is fresh.
func (c *Counter) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.cfg.Now()
	if !c.stopped {
		c.roll(now)
		c.closePartial(now)
	}
	c.begin(now, c.epoch)
}

// Flush emits the open period as a final partial (start aligned, end now)
// and stops the series: call it at shutdown. A first period that has not
// reached its aligned end is not emitted (neither end aligned: the payer's
// tee refuses it).
func (c *Counter) Flush() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return
	}
	now := c.cfg.Now()
	c.roll(now)
	c.closePartial(now)
	c.stopped = true
}

func (c *Counter) aligned(at time.Time) bool { return at.UnixNano()%int64(c.cfg.Interval) == 0 }

// closePartial emits [start, now) when start is aligned and now is after it.
func (c *Counter) closePartial(now time.Time) {
	if now.After(c.start) && c.aligned(c.start) {
		c.emit(now)
	}
}

// roll closes every period that ended at or before now. Caller holds mu.
func (c *Counter) roll(now time.Time) {
	for {
		end := c.start.Add(c.cfg.Interval).Truncate(c.cfg.Interval)
		if now.Before(end) {
			return
		}
		c.emit(end)
	}
}

// emit closes the open period at end. Caller holds mu.
func (c *Counter) emit(end time.Time) {
	scale := func(b uint64) uint64 { return b * c.cfg.ScaleBP / 10000 }
	b := scale(c.b)
	c.tb += b
	c.tp += c.p
	c.tt += c.t
	c.seq++
	r := Record{
		ConsumerID: c.cfg.ConsumerID, EdgeID: c.cfg.EdgeID, ChannelID: c.channel,
		Bytes: b, Packets: c.p, Txs: c.t, BytesTotal: c.tb, PacketsTotal: c.tp, TxsTotal: c.tt,
		Epoch:       c.epoch,
		RecordID:    fmt.Sprintf("rx/%s/%s/%d/%d", c.cfg.EdgeID, c.cfg.ConsumerID, c.epoch, end.UTC().UnixNano()),
		PeriodStart: c.start.UTC().Format(time.RFC3339Nano), PeriodEnd: end.UTC().Format(time.RFC3339Nano),
		Fresh: c.fresh, IntervalSec: int64(c.cfg.Interval / time.Second), Seq: c.seq,
	}
	if c.channel != "" {
		if c.chFor != c.channel {
			c.chFor, c.cb, c.cp, c.ct = c.channel, 0, 0, 0
			c.series = max(uint64(max(c.cfg.Now().UnixNano(), 0)), c.series+1)
		}
		c.cb += b
		c.cp += c.p
		c.ct += c.t
		cb, cp, ct := c.cb, c.cp, c.ct
		r.ChannelBytesTotal, r.ChannelPacketsTotal, r.ChannelTxsTotal = &cb, &cp, &ct
		r.ChannelSeries = c.series
	}
	if len(c.cls) > 0 {
		r.Classes = make(map[string]ClassVolume, len(c.cls))
		for k, v := range c.cls {
			r.Classes[k] = ClassVolume{Bytes: scale(v.Bytes), Packets: v.Packets, Txs: v.Txs}
		}
	}
	c.recs = append(c.recs, r)
	if n := len(c.recs) - c.cfg.Retain; n > 0 {
		c.recs = append(c.recs[:0:0], c.recs[n:]...)
	}
	c.fresh = false
	c.start = end
	c.b, c.p, c.t, c.cls = 0, 0, 0, nil
}

// Generation identifies this Counter's record series on the tee: a reader
// whose generation changes reads from cursor 0 again.
func (c *Counter) Generation() uint64 { return c.gen }

// Records returns up to limit records with seq > since (of consumer, when
// given) and the new cursor: the seq of the last record scanned, or since
// when none was. Records past retention are gone; the cursor stays monotonic.
func (c *Counter) Records(since uint64, limit int, consumer string) ([]Record, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.stopped {
		c.roll(c.cfg.Now())
	}
	out := []Record{}
	cur := since
	if consumer != "" && consumer != c.cfg.ConsumerID {
		if n := len(c.recs); n > 0 && c.recs[n-1].Seq > since {
			cur = c.recs[n-1].Seq
		}
		return out, cur
	}
	for _, r := range c.recs {
		if r.Seq <= since {
			continue
		}
		if len(out) >= limit {
			break
		}
		out = append(out, r)
		cur = r.Seq
	}
	return out, cur
}

// ServeHTTP serves the tee wire: GET ?since=<cursor>[&limit=n][&consumer=id]
// -> {"usage":[...],"cursor":n,"generation":g,"counts":[...]}. counts is
// the counter's declared capability (Config.Counts).
func (c *Counter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !c.cfg.AllowRemote && !loopback(r.RemoteAddr) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if c.cfg.Token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+c.cfg.Token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	q := r.URL.Query()
	var since uint64
	if v := q.Get("since"); v != "" {
		var err error
		if since, err = strconv.ParseUint(v, 10, 64); err != nil {
			http.Error(w, "bad since", http.StatusBadRequest)
			return
		}
	}
	limit := maxLimit
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			http.Error(w, "bad limit", http.StatusBadRequest)
			return
		}
		limit = min(n, maxLimit)
	}
	recs, cur := c.Records(since, limit, q.Get("consumer"))
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		Usage      []Record `json:"usage"`
		Cursor     uint64   `json:"cursor"`
		Generation uint64   `json:"generation"`
		Counts     []string `json:"counts"`
	}{recs, cur, c.gen, c.cfg.Counts})
}

func loopback(remote string) bool {
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		host = remote
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
