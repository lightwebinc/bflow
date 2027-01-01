package meter

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// The bgateway router's usage tap. The router keeps exact
// per-period counters for every publisher with a channel, keyed (publisher,
// topic, dst_class, policy) with bytes, packets and batches and their
// cumulatives, and serves them read-only on its own loopback-only listener:
//
//	GET /v1/bflow/usage?since=<seq>&limit=<n>
//	 -> {"epoch":<router process start, unix>,"cursor":<last seq>,"records":[
//	      {"seq":n,"period_start":"...","period_end":"...","leaves":[<gateway-v1 leaf>...]} ...]}
//
// A reader that falls behind the router's bounded ring sees a gap in seq and
// heals from the next record through the cumulatives. The leaves are
// canonical gateway-v1 leaves whose _cumulative fields are the router's own
// counters within the epoch; the Meter turns them into channel-local
// cumulatives. An optional "v" member, when present, must be 1 (the tap
// is frozen as format v 1).
//
// bgateway's site gateway serves the same document from its link meter
// (bgateway internal/flowtap), with flow5-v1 leaves in place of gateway-v1
// ones: one leaf per directed link, whose subject is the link id. Its epoch
// is unix nanoseconds at the meter's start, compared only for equality, and
// its periods are whole seconds aligned to the unix epoch. A flow5-v1 leaf
// carries no period, so the record's period_start and period_end are the
// leaf's period. The tap's /v1/usage lines carry no period bounds, so bflow
// reads only the tap document.

// TapPath is the tap's request path.
const TapPath = "/v1/bflow/usage"

// Bounds on tap input, checked before the records are decoded.
const (
	MaxTapBytes       = 8 << 20
	MaxTapRecords     = 256
	MaxTapLeaves      = 2048 // per record
	DefaultTapLimit   = 64
	DefaultTapTimeout = 5 * time.Second
)

var tapLimits = canon.Limits{MaxBytes: MaxTapBytes, MaxDepth: 5, MaxMembers: 1 << 19}

// ErrTap marks tap input bflow refuses.
var ErrTap = errors.New("meter: invalid bgw tap response")

// TapRecord is one router period.
type TapRecord struct {
	Leaves      []json.RawMessage `json:"leaves"`
	PeriodEnd   string            `json:"period_end"`
	PeriodStart string            `json:"period_start"`
	Seq         uint64            `json:"seq"`
}

// TapResponse is one tap read.
type TapResponse struct {
	Cursor  uint64      `json:"cursor"`
	Epoch   uint64      `json:"epoch"`
	Records []TapRecord `json:"records"`
	V       *uint64     `json:"v,omitempty"`
}

// DecodeTapResponse parses a tap response: bytes bound first, then a bounded
// loose parse, then the record and per-record leaf counts, and only then the
// typed decode. Leaves stay raw until Map decodes each strictly.
func DecodeTapResponse(data []byte) (*TapResponse, error) {
	if len(data) > MaxTapBytes {
		return nil, fmt.Errorf("%w: %d bytes", canon.ErrTooLarge, len(data))
	}
	v, err := canon.ParseLoose(data, tapLimits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTap, err)
	}
	if v.Kind != canon.Object {
		return nil, fmt.Errorf("%w: not an object", ErrTap)
	}
	rv, ok := v.Get("records")
	if !ok || rv.Kind != canon.Array {
		return nil, fmt.Errorf("%w: records is not an array", ErrTap)
	}
	if len(rv.Elems) > MaxTapRecords {
		return nil, fmt.Errorf("%w: %d records, at most %d", ErrTap, len(rv.Elems), MaxTapRecords)
	}
	// encoding/json matches keys case-insensitively: a fold variant of a
	// bounded member ("Records", "Leaves") would skip the bound, so it is
	// refused, and the typed result is checked again.
	if k, ok := foldVariant(v, "records"); ok {
		return nil, fmt.Errorf("%w: member %q", ErrTap, k)
	}
	for i, r := range rv.Elems {
		if k, ok := foldVariant(r, "leaves"); ok {
			return nil, fmt.Errorf("%w: records[%d] member %q", ErrTap, i, k)
		}
		if lv, ok := r.Get("leaves"); ok && len(lv.Elems) > MaxTapLeaves {
			return nil, fmt.Errorf("%w: records[%d] has %d leaves", ErrTap, i, len(lv.Elems))
		}
	}
	var t TapResponse
	if err := json.Unmarshal(canon.Encode(v), &t); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTap, err)
	}
	if len(t.Records) > MaxTapRecords {
		return nil, fmt.Errorf("%w: %d records, at most %d", ErrTap, len(t.Records), MaxTapRecords)
	}
	for i, rec := range t.Records {
		if len(rec.Leaves) > MaxTapLeaves {
			return nil, fmt.Errorf("%w: records[%d] has %d leaves", ErrTap, i, len(rec.Leaves))
		}
	}
	if t.V != nil && *t.V != 1 {
		return nil, fmt.Errorf("%w: format v %d", ErrTap, *t.V)
	}
	return &t, nil
}

// BgwTapConfig configures a tap reader for one gateway-v1 or flow5-v1 channel.
type BgwTapConfig struct {
	Contract *contract.Contract
	// URL is the tap's base URL, http://<loopback address>:<port>. The host
	// must be a loopback IP literal.
	URL string
	// Limit is the records per read (DefaultTapLimit).
	Limit int
	// Client overrides the HTTP client (redirects are always refused).
	Client *http.Client
}

// TapStats count what the reader saw.
type TapStats struct {
	Reads, Records, Gaps, EpochResets, LeavesRefused, LeavesOutside uint64
}

// BgwTap is an Adapter over the router's tap, over loopback HTTP
// (NewBgwTapHTTP) or a recorded file of tap responses, one per line
// (NewBgwTapLines). It yields one Reading per (record, subject) with
// RecordID "<epoch>/<seq>/<subject>" and the tap's epoch. The subject is
// the publisher (gateway-v1) or the link id (flow5-v1).
type BgwTap struct {
	cfg      BgwTapConfig
	schema   string
	subjects map[string]bool
	base     *url.URL
	client   *http.Client
	sc       *bufio.Scanner
	epoch    uint64
	cursor   uint64
	lastSeq  uint64
	started  bool
	stats    TapStats
	pos      Position
}

// CheckLoopbackURL refuses any tap URL that is not plain http to a loopback
// IP literal: the tap carries billing evidence and never leaves the host.
func CheckLoopbackURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: url: %v", ErrTap, err)
	}
	if u.Scheme != "http" || u.User != nil {
		return nil, fmt.Errorf("%w: url %q is not plain http", ErrTap, raw)
	}
	ip := net.ParseIP(u.Hostname())
	if ip == nil || !ip.IsLoopback() {
		return nil, fmt.Errorf("%w: host %q is not a loopback address", ErrTap, u.Hostname())
	}
	return u, nil
}

func newBgwTap(cfg BgwTapConfig) (*BgwTap, error) {
	c := cfg.Contract
	if c == nil || (c.Arrangement.LeafSchema != leaf.SchemaBgwV1 && c.Arrangement.LeafSchema != leaf.SchemaFlow5V1) {
		return nil, fmt.Errorf("%w: a tap needs a %s or %s contract", ErrTap, leaf.SchemaBgwV1, leaf.SchemaFlow5V1)
	}
	t := &BgwTap{cfg: cfg, schema: c.Arrangement.LeafSchema, subjects: map[string]bool{}}
	for _, s := range c.Arrangement.Subjects {
		t.subjects[s] = true
	}
	if t.cfg.Limit <= 0 || t.cfg.Limit > MaxTapRecords {
		t.cfg.Limit = DefaultTapLimit
	}
	return t, nil
}

// NewBgwTapHTTP reads the tap at cfg.URL.
func NewBgwTapHTTP(cfg BgwTapConfig) (*BgwTap, error) {
	t, err := newBgwTap(cfg)
	if err != nil {
		return nil, err
	}
	if t.base, err = CheckLoopbackURL(cfg.URL); err != nil {
		return nil, err
	}
	cl := &http.Client{Timeout: DefaultTapTimeout}
	if cfg.Client != nil {
		c := *cfg.Client
		cl = &c
	}
	cl.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("redirect refused") }
	t.client = cl
	return t, nil
}

// NewBgwTapLines replays a recorded file of tap responses, one per line.
func NewBgwTapLines(r io.Reader, cfg BgwTapConfig) (*BgwTap, error) {
	t, err := newBgwTap(cfg)
	if err != nil {
		return nil, err
	}
	t.sc = bufio.NewScanner(r)
	t.sc.Buffer(make([]byte, 0, 64<<10), MaxTapBytes)
	return t, nil
}

// Stats returns the counters.
func (t *BgwTap) Stats() TapStats { return t.stats }

// Poll implements Adapter.
func (t *BgwTap) Poll(ctx context.Context) ([]Reading, error) {
	if t.sc != nil {
		for t.sc.Scan() {
			if len(t.sc.Bytes()) == 0 {
				continue
			}
			resp, err := DecodeTapResponse(t.sc.Bytes())
			if err != nil {
				return nil, err
			}
			return t.Map(resp), nil
		}
		if err := t.sc.Err(); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrTap, err)
		}
		return nil, io.EOF
	}
	resp, err := t.fetch(ctx)
	if err != nil {
		return nil, err
	}
	if t.started && resp.Epoch != t.epoch && t.cursor != 0 {
		// The router restarted: our cursor means nothing in the new epoch.
		// Re-read from the start of its ring so no early record is skipped.
		t.stats.EpochResets++
		t.epoch, t.cursor, t.lastSeq = resp.Epoch, 0, 0
		if resp, err = t.fetch(ctx); err != nil {
			return nil, err
		}
	}
	out := t.Map(resp)
	ends := make([]time.Time, 0, len(resp.Records))
	for _, r := range resp.Records {
		if e, err := canon.ParseTime(r.PeriodEnd); err == nil {
			ends = append(ends, e)
		}
	}
	t.pos.read(ends, len(resp.Records))
	if resp.Cursor > t.cursor {
		t.cursor = resp.Cursor
	}
	return out, nil
}

func (t *BgwTap) fetch(ctx context.Context) (*TapResponse, error) {
	u := *t.base
	u.Path = TapPath
	q := url.Values{}
	q.Set("since", strconv.FormatUint(t.cursor, 10))
	q.Set("limit", strconv.Itoa(t.cfg.Limit))
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTap, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: status %d", ErrTap, resp.StatusCode)
	}
	if resp.ContentLength > MaxTapBytes {
		return nil, fmt.Errorf("%w: %d bytes", canon.ErrTooLarge, resp.ContentLength)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxTapBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTap, err)
	}
	t.stats.Reads++
	return DecodeTapResponse(body)
}

// Map turns one tap response into Readings. Each leaf is decoded strictly in
// the contract's leaf schema; a gateway-v1 leaf must carry its record's period,
// and a flow5-v1 leaf, which carries none, takes the record's. A leaf that
// fails is counted and skipped (one bad leaf never stops the rest). Leaves
// of subjects without a channel here are skipped.
func (t *BgwTap) Map(resp *TapResponse) []Reading {
	if !t.started || resp.Epoch != t.epoch {
		if t.started {
			t.stats.EpochResets++
		}
		t.started, t.epoch, t.lastSeq = true, resp.Epoch, 0
	}
	recs := append([]TapRecord(nil), resp.Records...)
	sort.Slice(recs, func(i, j int) bool { return recs[i].Seq < recs[j].Seq })
	var out []Reading
	for _, rec := range recs {
		if rec.Seq <= t.lastSeq {
			continue // already read; the Meter's record-id dedup would drop it too
		}
		if t.lastSeq != 0 && rec.Seq != t.lastSeq+1 {
			t.stats.Gaps++ // healed by the cumulatives of this record
		}
		t.lastSeq = rec.Seq
		t.stats.Records++
		start, err1 := canon.ParseTime(rec.PeriodStart)
		end, err2 := canon.ParseTime(rec.PeriodEnd)
		if err1 != nil || err2 != nil || !start.Before(end) {
			t.stats.LeavesRefused += uint64(len(rec.Leaves))
			continue
		}
		byPub := map[string][]Sample{}
		for _, raw := range rec.Leaves {
			l, err := leaf.Decode(raw, t.schema)
			if err != nil {
				t.stats.LeavesRefused++
				continue
			}
			if s, e := l.Period(); t.schema == leaf.SchemaBgwV1 && (s != rec.PeriodStart || e != rec.PeriodEnd) {
				t.stats.LeavesRefused++
				continue
			}
			if !t.subjects[l.Subject()] {
				t.stats.LeavesOutside++
				continue
			}
			byPub[l.Subject()] = append(byPub[l.Subject()], Sample{Leaf: l, Cumulative: true})
		}
		pubs := make([]string, 0, len(byPub))
		for p := range byPub {
			pubs = append(pubs, p)
		}
		sort.Strings(pubs)
		for _, p := range pubs {
			var units, cum uint64
			for _, s := range byPub[p] {
				d, c, _ := s.Leaf.Primary()
				units, cum = satAdd(units, d), satAdd(cum, c)
			}
			out = append(out, Reading{
				Subject: p, Direction: leaf.DirEgress,
				PeriodStart: start, PeriodEnd: end,
				Units: units, UnitsCum: cum,
				Epoch:    t.epoch,
				RecordID: fmt.Sprintf("%d/%d/%s", t.epoch, rec.Seq, p),
				Leaves:   byPub[p],
			})
		}
	}
	return out
}
