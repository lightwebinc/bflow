package meter

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// UsageWire is the 1BSV listener's metering record on the wire: the usage
// record shape the listener's shipper sends and the operator's usage
// aggregator journals. bflow does not import the listener; this is a
// field-compatible copy. Seq is the one field the aggregator adds to each
// journaled record.
type UsageWire struct {
	ConsumerID          string                 `json:"consumer_id"`
	CustomerID          string                 `json:"customer_id,omitempty"`
	EdgeID              string                 `json:"edge_id,omitempty"`
	Bytes               uint64                 `json:"bytes"`
	Packets             uint64                 `json:"packets"`
	Txs                 uint64                 `json:"txs"`
	BytesTotal          uint64                 `json:"bytes_total"`
	PacketsTotal        uint64                 `json:"packets_total"`
	TxsTotal            uint64                 `json:"txs_total"`
	IngressBytes        uint64                 `json:"ingress_bytes,omitempty"`
	IngressPackets      uint64                 `json:"ingress_packets,omitempty"`
	IngressTxs          uint64                 `json:"ingress_txs,omitempty"`
	IngressBytesTotal   uint64                 `json:"ingress_bytes_total,omitempty"`
	IngressPacketsTotal uint64                 `json:"ingress_packets_total,omitempty"`
	IngressTxsTotal     uint64                 `json:"ingress_txs_total,omitempty"`
	Epoch               int64                  `json:"epoch,omitempty"`
	RecordID            string                 `json:"record_id,omitempty"`
	PeriodStart         string                 `json:"period_start,omitempty"`
	PeriodEnd           string                 `json:"period_end,omitempty"`
	Classes             map[string]ClassVolume `json:"classes,omitempty"`
	Seq                 uint64                 `json:"seq,omitempty"`
	// ChannelID is the edge listener's stamp on a period it gated for a
	// channel (64 hex); absent, the consumer was on the ordinary path.
	ChannelID string `json:"channel_id,omitempty"`
	// ChannelBytesTotal and the other Channel*Total fields are the edge
	// listener's channel-local cumulatives, on a stamped record only: the
	// consumer's cumulative over its records stamped with ChannelID in this
	// Epoch. The lifetime *_total fields also run over periods off the
	// channel; the usage tee bills from these instead and refuses a record
	// of its channel without them (the listener from
	// v0.51.1, and rxmeter). Absent on an unstamped record.
	ChannelBytesTotal          *uint64 `json:"channel_bytes_total,omitempty"`
	ChannelPacketsTotal        *uint64 `json:"channel_packets_total,omitempty"`
	ChannelTxsTotal            *uint64 `json:"channel_txs_total,omitempty"`
	ChannelIngressBytesTotal   *uint64 `json:"channel_ingress_bytes_total,omitempty"`
	ChannelIngressPacketsTotal *uint64 `json:"channel_ingress_packets_total,omitempty"`
	ChannelIngressTxsTotal     *uint64 `json:"channel_ingress_txs_total,omitempty"`
	// ChannelSeries names the run of the channel-local cumulatives: it
	// changes whenever they restart at zero within an epoch (the listener
	// evicted the channel's totals, or a restart kept the epoch). Map mixes
	// it into the reading's epoch, so a new series is a new mark, never a
	// difference from the old one. Required with the channel-local totals.
	ChannelSeries uint64 `json:"channel_series,omitempty"`
	// Fresh is the edge listener's mark on a consumer's first record after
	// process start, a meter epoch change or a counter reset; absent, the
	// record is not fresh.
	Fresh bool `json:"fresh,omitempty"`
}

// ClassVolume is one frame class's share of a period (listener metering
// usage.go ClassVolume).
type ClassVolume struct {
	Bytes   uint64 `json:"bytes"`
	Packets uint64 `json:"packets"`
	Txs     uint64 `json:"txs"`
}

// PullResponse is the usage aggregator's GET /v1/usage response shape
// ({usage, cursor, generation}). bflow
// reads it only from recorded files: a live read moves the journal's served
// mark.
type PullResponse struct {
	Usage      []UsageWire `json:"usage"`
	Cursor     uint64      `json:"cursor"`
	Generation uint64      `json:"generation"`
	// Counts is a consumer receive counter's declared capability (rxmeter
	// "counts": bytes, packets, txs, classes); HasCounts is false when the
	// tee declares none (the site aggregator's).
	Counts    []string `json:"counts,omitempty"`
	HasCounts bool     `json:"-"`
	// records counts the response's records, those skipped too.
	records int
	// unread are those of them a usage tee could not decode.
	unread []unreadRecord
}

// Bounds on listener input, checked before a record is decoded.
const (
	MaxRecordBytes = 16 << 10
	MaxClasses     = 16
	MaxPullBytes   = 8 << 20
	MaxPullRecords = 16384
)

var (
	recordLimits = canon.Limits{MaxBytes: MaxRecordBytes, MaxDepth: 3, MaxMembers: 32 + 4*MaxClasses}
	pullLimits   = canon.Limits{MaxBytes: MaxPullBytes, MaxDepth: 5, MaxMembers: MaxPullRecords * (32 + 4*MaxClasses)}
)

// ErrWire marks listener input bflow refuses.
var ErrWire = errors.New("meter: invalid listener record")

// DecodeUsageWire parses one listener record. The listener writes ordinary
// JSON, not canonical JSON, so the guard is a loose parse under bounds
// (bytes before anything is read, depth and members before each level is
// allocated, no floats, no duplicate keys), then the typed decode. Unknown
// fields are ignored: the listener adds fields over time.
func DecodeUsageWire(data []byte) (*UsageWire, error) {
	v, err := canon.ParseLoose(data, recordLimits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrWire, err)
	}
	return decodeWireValue(v)
}

func decodeWireValue(v canon.Value) (*UsageWire, error) {
	if v.Kind != canon.Object {
		return nil, fmt.Errorf("%w: not an object", ErrWire)
	}
	// encoding/json matches keys case-insensitively, so a bound checked on
	// the exact key alone is bypassed by "Classes": refuse any fold variant
	// of a bounded member before decoding, and check the typed result too.
	if k, ok := foldVariant(v, "classes"); ok {
		return nil, fmt.Errorf("%w: member %q", ErrWire, k)
	}
	if cv, ok := v.Get("classes"); ok && len(cv.Members) > MaxClasses {
		return nil, fmt.Errorf("%w: %d classes, at most %d", ErrWire, len(cv.Members), MaxClasses)
	}
	var w UsageWire
	if err := json.Unmarshal(canon.Encode(v), &w); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrWire, err)
	}
	if len(w.Classes) > MaxClasses {
		return nil, fmt.Errorf("%w: %d classes, at most %d", ErrWire, len(w.Classes), MaxClasses)
	}
	return &w, nil
}

// foldVariant reports a member of object v whose key equals key under
// Unicode case folding (what encoding/json matches) but not exactly.
func foldVariant(v canon.Value, key string) (string, bool) {
	for _, m := range v.Members {
		if m.Key != key && strings.EqualFold(m.Key, key) {
			return m.Key, true
		}
	}
	return "", false
}

// DecodePullResponse parses a recorded aggregator pull response, checking
// the byte bound first and the record count before the records are decoded.
func DecodePullResponse(data []byte) (*PullResponse, error) {
	v, err := canon.ParseLoose(data, pullLimits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrWire, err)
	}
	if v.Kind != canon.Object {
		return nil, fmt.Errorf("%w: not an object", ErrWire)
	}
	pr := &PullResponse{}
	if c, ok := v.Get("cursor"); ok {
		if pr.Cursor, err = c.Uint64(); err != nil {
			return nil, fmt.Errorf("%w: cursor: %v", ErrWire, err)
		}
	}
	if g, ok := v.Get("generation"); ok {
		if pr.Generation, err = g.Uint64(); err != nil {
			return nil, fmt.Errorf("%w: generation: %v", ErrWire, err)
		}
	}
	u, ok := v.Get("usage")
	if !ok || (u.Kind != canon.Array && u.Kind != canon.Null) {
		return nil, fmt.Errorf("%w: usage is not an array", ErrWire)
	}
	if len(u.Elems) > MaxPullRecords {
		return nil, fmt.Errorf("%w: %d records", ErrWire, len(u.Elems))
	}
	pr.Usage = make([]UsageWire, 0, len(u.Elems))
	for i, e := range u.Elems {
		w, err := decodeWireValue(e)
		if err != nil {
			return nil, fmt.Errorf("usage[%d]: %w", i, err)
		}
		pr.Usage = append(pr.Usage, *w)
	}
	return pr, nil
}

// UsageRecordConfig maps listener records onto a usage-v1 channel.
type UsageRecordConfig struct {
	Contract *contract.Contract
	// EdgeID stands in when a record carries no edge_id (the shipper
	// stamps one only when configured with it).
	EdgeID string
}

func parseWireTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, errors.New("empty")
	}
	if len(s) > 64 {
		return time.Time{}, errors.New("too long")
	}
	return time.Parse(time.RFC3339, s)
}

// Map turns one record into a Reading: egress per class
// (delta-only samples, the listener carries no per-class cumulative), egress
// class "all" from the aggregate lifetime cumulatives, and ingress as class
// "all" when the contract meters ingress. ok is false for a record whose
// consumer is not a contract subject. generation mixes into the epoch, so
// a new aggregator journal is also a reset signal (pass 0 for a record file).
func (cfg UsageRecordConfig) Map(w *UsageWire, generation uint64) (r Reading, ok bool, err error) {
	c := cfg.Contract
	if c.Arrangement.LeafSchema != leaf.SchemaUsageV1 {
		return Reading{}, false, fmt.Errorf("%w: the channel's schema is %s", ErrWire, c.Arrangement.LeafSchema)
	}
	subject := false
	for _, s := range c.Arrangement.Subjects {
		subject = subject || s == w.ConsumerID
	}
	if !subject {
		return Reading{}, false, nil
	}
	edge := w.EdgeID
	if edge == "" {
		edge = cfg.EdgeID
	}
	if err := leaf.ValidID(edge); err != nil {
		return Reading{}, false, fmt.Errorf("%w: edge_id: %v", ErrWire, err)
	}
	if w.RecordID == "" || len(w.RecordID) > MaxRecordIDLen {
		return Reading{}, false, fmt.Errorf("%w: record_id of %d bytes", ErrWire, len(w.RecordID))
	}
	if w.Epoch < 0 {
		return Reading{}, false, fmt.Errorf("%w: negative epoch", ErrWire)
	}
	start, err := parseWireTime(w.PeriodStart)
	if err != nil {
		return Reading{}, false, fmt.Errorf("%w: period_start: %v", ErrWire, err)
	}
	end, err := parseWireTime(w.PeriodEnd)
	if err != nil {
		return Reading{}, false, fmt.Errorf("%w: period_end: %v", ErrWire, err)
	}
	if !start.Before(end) {
		return Reading{}, false, fmt.Errorf("%w: period_end is not after period_start", ErrWire)
	}
	ps, pe := canon.FormatTime(start), canon.FormatTime(end)
	if ps == pe {
		pe = canon.FormatTime(end.Add(time.Second)) // sub-second period: keep the leaf valid
	}
	mk := func(dir, class string, b, p, t leaf.Unit) leaf.UsageV1 {
		return leaf.UsageV1{
			Bytes: b.Delta, BytesCumulative: b.Cum, Class: class, ConsumerID: w.ConsumerID,
			Dir: dir, EdgeID: edge, Packets: p.Delta, PacketsCumulative: p.Cum,
			PeriodEnd: pe, PeriodStart: ps, SchemaID: leaf.SchemaUsageV1, Txs: t.Delta, TxsCumulative: t.Cum,
		}
	}
	var samples []Sample
	metered := map[string]bool{}
	for _, d := range c.Arrangement.MeteredDirections {
		metered[d] = true
	}
	if metered[leaf.DirEgress] {
		all := mk(leaf.DirEgress, leaf.ClassAll,
			leaf.Unit{Delta: w.Bytes, Cum: w.BytesTotal}, leaf.Unit{Delta: w.Packets, Cum: w.PacketsTotal},
			leaf.Unit{Delta: w.Txs, Cum: w.TxsTotal})
		if err := all.Validate(); err != nil {
			return Reading{}, false, fmt.Errorf("%w: %v", ErrWire, err)
		}
		samples = append(samples, Sample{Leaf: all, Cumulative: true})
		names := make([]string, 0, len(w.Classes))
		for k := range w.Classes {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			if k == leaf.ClassAll || k == leaf.ClassUnattributed || leaf.ValidClass(k) != nil {
				continue // not a class name bflow can key; its volume stays in "all"
			}
			v := w.Classes[k]
			samples = append(samples, Sample{Leaf: mk(leaf.DirEgress, k,
				leaf.Unit{Delta: v.Bytes, Cum: v.Bytes}, leaf.Unit{Delta: v.Packets, Cum: v.Packets},
				leaf.Unit{Delta: v.Txs, Cum: v.Txs})})
		}
	}
	if metered[leaf.DirIngress] {
		in := mk(leaf.DirIngress, leaf.ClassAll,
			leaf.Unit{Delta: w.IngressBytes, Cum: w.IngressBytesTotal},
			leaf.Unit{Delta: w.IngressPackets, Cum: w.IngressPacketsTotal},
			leaf.Unit{Delta: w.IngressTxs, Cum: w.IngressTxsTotal})
		if err := in.Validate(); err != nil {
			return Reading{}, false, fmt.Errorf("%w: %v", ErrWire, err)
		}
		samples = append(samples, Sample{Leaf: in, Cumulative: true})
	}
	return Reading{
		Subject: w.ConsumerID, Direction: leaf.DirEgress,
		PeriodStart: start, PeriodEnd: end,
		Units: w.Bytes, UnitsCum: w.BytesTotal,
		Epoch: mixSeries(mixEpoch(uint64(w.Epoch), generation), w.ChannelSeries), RecordID: w.RecordID,
		Leaves: samples,
	}, true, nil
}

// mixSeries folds a channel series into the meter epoch; series 0 (none)
// leaves it as it is.
func mixSeries(epoch, series uint64) uint64 {
	if series == 0 {
		return epoch
	}
	var b [17]byte
	b[0] = 's'
	binary.BigEndian.PutUint64(b[1:9], epoch)
	binary.BigEndian.PutUint64(b[9:], series)
	h := sha256.Sum256(b[:])
	return binary.BigEndian.Uint64(h[:8])
}

// mixEpoch folds the aggregator generation into the meter epoch; generation
// 0 (a record file) leaves the listener's epoch as it is.
func mixEpoch(epoch, generation uint64) uint64 {
	if generation == 0 {
		return epoch
	}
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], epoch)
	binary.BigEndian.PutUint64(b[8:], generation)
	h := sha256.Sum256(b[:])
	return binary.BigEndian.Uint64(h[:8])
}

// UsageRecordLines is an Adapter over a recorded file of listener records,
// one JSON object per line. Each Poll reads up to MaxPerPoll lines. A line
// that does not parse or map is counted in Refused and skipped; a line over
// MaxRecordBytes ends the source with an error.
type UsageRecordLines struct {
	cfg        UsageRecordConfig
	sc         *bufio.Scanner
	MaxPerPoll int
	Refused    uint64
}

// NewUsageRecordLines reads records from r.
func NewUsageRecordLines(r io.Reader, cfg UsageRecordConfig) *UsageRecordLines {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), MaxRecordBytes)
	return &UsageRecordLines{cfg: cfg, sc: sc, MaxPerPoll: 4096}
}

// Poll implements Adapter.
func (a *UsageRecordLines) Poll(ctx context.Context) ([]Reading, error) {
	var out []Reading
	for len(out) < a.MaxPerPoll {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if !a.sc.Scan() {
			if err := a.sc.Err(); err != nil {
				return out, fmt.Errorf("%w: %v", ErrWire, err)
			}
			return out, io.EOF
		}
		if r, ok := a.cfg.line(a.sc.Bytes(), &a.Refused); ok {
			out = append(out, r)
		}
	}
	return out, nil
}

// line maps one line of records; one that does not parse or map is counted
// in refused.
func (cfg UsageRecordConfig) line(b []byte, refused *uint64) (Reading, bool) {
	if len(b) == 0 {
		return Reading{}, false
	}
	w, err := DecodeUsageWire(b)
	if err != nil {
		*refused++
		return Reading{}, false
	}
	r, ok, err := cfg.Map(w, 0)
	if err != nil {
		*refused++
		return Reading{}, false
	}
	return r, ok
}

// UsageRecordPull is an Adapter over recorded aggregator pull responses,
// replayed in order, one per Poll. A generation change mixes into the epoch
// (a reset signal) and record ids dedup what a new journal re-sends.
type UsageRecordPull struct {
	cfg       UsageRecordConfig
	responses [][]byte
	next      int
	Refused   uint64
}

// NewUsageRecordPull replays responses.
func NewUsageRecordPull(responses [][]byte, cfg UsageRecordConfig) *UsageRecordPull {
	return &UsageRecordPull{cfg: cfg, responses: responses}
}

// Poll implements Adapter.
func (a *UsageRecordPull) Poll(ctx context.Context) ([]Reading, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.next >= len(a.responses) {
		return nil, io.EOF
	}
	raw := a.responses[a.next]
	a.next++
	pr, err := DecodePullResponse(raw)
	if err != nil {
		return nil, err
	}
	var out []Reading
	for i := range pr.Usage {
		r, ok, err := a.cfg.Map(&pr.Usage[i], pr.Generation)
		if err != nil {
			a.Refused++
			continue
		}
		if ok {
			out = append(out, r)
		}
	}
	return out, nil
}
