package meter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// UsageTeeConfig is the live twin of the usagerecord adapter: it reads the
// 1BSV site aggregator's read-only usage tee (GET /v1/usage/tee), which
// serves the journal past a cursor without moving the ops puller's served
// mark.
type UsageTeeConfig struct {
	UsageRecordConfig
	// URL is the tee endpoint: plain http on a loopback address (the edge
	// agent), or https (the payee off the edge, over the mTLS seam; Client
	// carries the client certificate).
	URL string
	// Token is the tee's own bearer token (the aggregator's -tee-token).
	Token string
	// Client, when set, is copied and used (TLS for the mTLS seam).
	Client *http.Client
	// Now is the clock that ends an alarm (Held); nil is time.Now.
	Now func() time.Time
}

// ErrTee marks a tee URL or response bflow refuses.
var ErrTee = errors.New("meter: usage tee")

// TeeStats are a usage tee adapter's counters.
type TeeStats struct {
	Polls, Records, Refused, GenerationResets uint64
	// PeriodMismatch counts records refused because their period is not
	// aligned to the contract's interval_sec (ErrTeePeriod).
	PeriodMismatch uint64
	// Unstamped counts records with no channel_id (the consumer was on the
	// ordinary path that period, billed on its statement); OtherChannel
	// counts records stamped with another channel. Neither is billed: each
	// is passed on as an Off reading, which marks the period off.
	Unstamped, OtherChannel uint64
	// NoChannelTotals counts records of this channel refused because they
	// carry no channel-local cumulatives (a listener release before them); they
	// are also counted in Refused.
	NoChannelTotals uint64
	// Split counts late records covering several whole periods, each
	// split evenly across them.
	Split uint64
}

// ErrTeePeriod marks tee records whose period is not aligned to the
// contract's interval_sec (the accepted shapes are listed at misaligned).
// The payee reconciles per contract period, so every such period would
// dispute. The listener's -meter-period must equal the contract's
// interval_sec.
var ErrTeePeriod = fmt.Errorf("%w: record period is not aligned to the contract interval_sec", ErrTee)

// ErrTeeChannelTotals marks records stamped with this channel that carry no
// channel-local cumulatives (channel_series and the channel_*_total of a
// metered direction). The payee cannot read them, so it meters nothing and
// every such period reconciles against zero. The listener, or a hop between
// it and the tee, is older than those members or drops them.
var ErrTeeChannelTotals = fmt.Errorf("%w: a record of this channel carries no channel-local totals", ErrTee)

// ErrTeeRecord marks records of this channel that cannot be read at all: one
// that does not decode, or whose ids or times are not valid. One that says it
// is of another consumer or channel is not counted here.
var ErrTeeRecord = fmt.Errorf("%w: a record of this channel cannot be read", ErrTee)

// ErrTeeSpent stands with the refusals above once refused records with use
// have covered more than refusedLimit periods that no good record of their
// source made up for. A caller waits no longer then: refused use sent now and
// then would be free for good.
var ErrTeeSpent = fmt.Errorf("%w: refused records cover more use than is given away", ErrTee)

// UsageTee is an Adapter over the aggregator's usage tee. It holds its
// cursor and the journal's generation in memory: a new generation (an
// aggregator restart) re-reads from the start of the new journal, and the
// generation mixes into each reading's epoch (Map), so the station reads it
// as a reset of that source and record ids dedup what is re-sent. After a
// restart of bflow itself the adapter reads the journal from its start, as
// the usagerecord adapter does with a file.
type UsageTee struct {
	cfg      UsageTeeConfig
	base     *url.URL
	client   *http.Client
	consumer string // one subject: filter at the tee
	cursor   uint64
	gen      uint64
	stats    TeeStats
	pos      Position
	// require, when set, checks the tee's declared counts on every read;
	// its error refuses the read (SetRequire).
	require func(counts []string, declared bool) error
	// refused holds the sources (edge and consumer) whose newest record of
	// this channel was refused.
	refused map[string]refusal
	// alarmed is what was last reported and stands, so a poll returns each
	// alarm when it begins, and ErrTeePeriod when its cause changes, not once
	// per record.
	alarmed alarms
}

// alarms are the refusals that stand.
type alarms struct {
	noTotals bool   // ErrTeeChannelTotals
	bad      string // ErrTeePeriod: the newest misalignment
	unread   string // ErrTeeRecord: why
	spent    bool   // ErrTeeSpent
}

// refusal is what a source's refused records of the channel lacked, since its
// last good one.
type refusal struct {
	noTotals bool          // ErrTeeChannelTotals
	bad      string        // ErrTeePeriod: the newest misalignment
	at       time.Time     // of the newest
	span     time.Duration // the period the newest says it covers
	again    bool          // one was read not long before the newest
	unread   string        // ErrTeeRecord: why
	// debt is how many periods the refused records with use cover, less the
	// contract's tolerance of the time through upTo, in the records' own time.
	debt float64
	upTo time.Time
}

// maxRefusalSpan bounds how long one refused record's own period keeps its
// alarm.
const maxRefusalSpan = 24 * time.Hour

// refusedLimit is how many periods of refused use are given away at once: as
// many as a silent meter is waited for, and two at least. One more is the most
// held against a source.
func refusedLimit(c *contract.Contract) float64 {
	return max(2, float64(contract.StaleWindowsOf(c)*max(c.Settlement.LookaheadPeriods, 1)))
}

// minRefusedBp is the least share of the time in which refused use is given
// away, in basis points, where the contract's tolerance is lower: else a
// source that is never read again would hold the channel without end.
const minRefusedBp = 10

// refuse notes that source's newest record is refused for why. It covers
// start to end (zero: not known), and used says whether it has use.
func (t *UsageTee) refuse(source string, start, end time.Time, used bool, why alarms) {
	now := t.cfg.Now()
	f, ok := t.refused[source]
	f.again = ok && now.Sub(f.at) <= t.standsFor(f, true) && (f.again || now.After(f.at))
	f.at, f.span = now, end.Sub(start)
	f.noTotals = f.noTotals || why.noTotals
	if why.bad != "" {
		f.bad = why.bad
	}
	if why.unread != "" {
		f.unread = why.unread
	}
	if end.IsZero() || end.After(now) {
		end = now
	}
	f.debt = t.debtAt(f, end)
	if end.After(f.upTo) {
		f.upTo = end
	}
	if used {
		of := 1.0
		if f.span > 0 {
			of = min(1, float64(f.span)/float64(t.periodOf(f)))
		}
		f.debt = min(f.debt+of, refusedLimit(t.cfg.Contract)+1)
	}
	t.refused[source] = f
}

// good notes a good record of source: its cumulative makes up for those that
// were refused before it, and for any that did not say whose they were.
func (t *UsageTee) good(source string) {
	delete(t.refused, source)
	delete(t.refused, "")
}

// periodOf is the contract's period, or that of f's newest record if longer.
func (t *UsageTee) periodOf(f refusal) time.Duration {
	return max(t.cfg.Contract.Period(), min(f.span, maxRefusalSpan))
}

// standsFor is how long f's alarm stands after its newest record.
func (t *UsageTee) standsFor(f refusal, again bool) time.Duration {
	period := t.periodOf(f)
	d := period + max(period/2, 5*time.Second)
	if again {
		d += period
	}
	return d
}

// debtAt is f's debt at now.
func (t *UsageTee) debtAt(f refusal, now time.Time) float64 {
	if !now.After(f.upTo) {
		return f.debt
	}
	bp := max(t.cfg.Contract.Settlement.ReconciliationToleranceBp, minRefusedBp)
	return max(0, f.debt-float64(now.Sub(f.upTo))/float64(t.periodOf(f))*float64(bp)/10_000)
}

// standing returns the alarms that stand. A source's alarm
// ends when its next record is good, or when one period has passed with no
// new refused record, two after a second one with no good one between them (a
// consumer may be off the channel every other period). The period is the
// contract's or the record's own, whichever is longer, and there is half of
// it more, at least 5 s, for a record that comes late: a source with a bad
// record every period stays alarmed. Once refused use of all sources covers
// more than refusedLimit periods (ErrTeeSpent), the alarm stands until a good
// record of the source, or until the contract's tolerance of the time has
// given the rest away.
func (t *UsageTee) standing() (a alarms) {
	now := t.cfg.Now()
	var owes float64
	for source, f := range t.refused {
		if f.at.After(now) { // the clock was set back
			f.at, f.upTo = now, now
			t.refused[source] = f
		}
		debt := t.debtAt(f, now)
		if debt == 0 && now.Sub(f.at) > t.standsFor(f, true) {
			delete(t.refused, source)
			continue
		}
		owes += debt
	}
	a.spent = owes > refusedLimit(t.cfg.Contract)
	var newest time.Time
	for _, f := range t.refused {
		if now.Sub(f.at) > t.standsFor(f, f.again) && (!a.spent || t.debtAt(f, now) == 0) {
			continue // kept, to tell a second one, and for its debt
		}
		a.noTotals = a.noTotals || f.noTotals
		if f.unread != "" && (a.unread == "" || f.unread < a.unread) {
			a.unread = f.unread
		}
		if f.bad != "" && (a.bad == "" || f.at.After(newest) || (f.at.Equal(newest) && f.bad < a.bad)) {
			a.bad, newest = f.bad, f.at
		}
	}
	return a
}

// checkTeeURL allows plain http on loopback or https anywhere.
func checkTeeURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: url: %v", ErrTee, err)
	}
	if u.User != nil || u.RawQuery != "" {
		return nil, fmt.Errorf("%w: url %q carries credentials or a query", ErrTee, raw)
	}
	switch u.Scheme {
	case "https":
		if u.Host == "" {
			return nil, fmt.Errorf("%w: url %q has no host", ErrTee, raw)
		}
		return u, nil
	case "http":
		ip := net.ParseIP(u.Hostname())
		if ip == nil || !ip.IsLoopback() {
			return nil, fmt.Errorf("%w: plain http host %q is not a loopback address (use https over the mTLS seam)", ErrTee, u.Hostname())
		}
		return u, nil
	}
	return nil, fmt.Errorf("%w: url %q is not http or https", ErrTee, raw)
}

// NewUsageTee returns a live tee adapter.
func NewUsageTee(cfg UsageTeeConfig) (*UsageTee, error) {
	c := cfg.Contract
	if c == nil || c.Arrangement.LeafSchema != leaf.SchemaUsageV1 {
		return nil, fmt.Errorf("%w: needs a %s contract", ErrTee, leaf.SchemaUsageV1)
	}
	base, err := checkTeeURL(cfg.URL)
	if err != nil {
		return nil, err
	}
	cl := &http.Client{Timeout: DefaultTapTimeout}
	if cfg.Client != nil {
		cc := *cfg.Client
		cl = &cc
	}
	cl.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("redirect refused") }
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	t := &UsageTee{cfg: cfg, base: base, client: cl, refused: map[string]refusal{}}
	if len(c.Arrangement.Subjects) == 1 {
		t.consumer = c.Arrangement.Subjects[0]
	}
	return t, nil
}

// SetRequire installs a check of the tee's declared counts, run on every
// read: an error refuses the read, so no reading passes a counter that does
// not count what the contract prices.
func (t *UsageTee) SetRequire(f func(counts []string, declared bool) error) { t.require = f }

// ReadCounts reads the tee's declared counts without reading records or
// moving the cursor.
func (t *UsageTee) ReadCounts(ctx context.Context) ([]string, bool, error) {
	pr, err := t.fetchLimit(ctx, math.MaxUint64, 1)
	if err != nil {
		return nil, false, err
	}
	return pr.Counts, pr.HasCounts, nil
}

// Stats returns the counters.
func (t *UsageTee) Stats() TeeStats { return t.stats }

func (t *UsageTee) fetch(ctx context.Context, since uint64) (*PullResponse, error) {
	return t.fetchLimit(ctx, since, MaxPullRecords)
}

func (t *UsageTee) fetchLimit(ctx context.Context, since uint64, limit int) (*PullResponse, error) {
	u := *t.base
	q := url.Values{}
	q.Set("since", strconv.FormatUint(since, 10))
	q.Set("limit", strconv.Itoa(limit))
	if t.consumer != "" {
		q.Set("consumer", t.consumer)
	}
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	if t.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+t.cfg.Token)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTee, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: %s", ErrTee, resp.Status)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, MaxPullBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTee, err)
	}
	if len(b) > MaxPullBytes {
		return nil, fmt.Errorf("%w: response over %d bytes", ErrTee, MaxPullBytes)
	}
	pr, err := t.decode(b)
	if err != nil {
		return nil, err
	}
	if pr.Cursor < since && len(pr.Usage) > 0 {
		return nil, fmt.Errorf("%w: cursor %d behind %d", ErrTee, pr.Cursor, since)
	}
	if t.require != nil {
		if err := t.require(pr.Counts, pr.HasCounts); err != nil {
			return nil, err
		}
	}
	return pr, nil
}

// decode is DecodePullResponse, except that a record that does not decode
// is counted in Refused and skipped rather than refusing the response: on a
// live source a refused response is read again at the same cursor, so one
// bad record would stop the meter for good.
func (t *UsageTee) decode(b []byte) (*PullResponse, error) {
	v, err := canon.ParseLoose(b, pullLimits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrWire, err)
	}
	if v.Kind != canon.Object {
		return nil, fmt.Errorf("%w: not an object", ErrWire)
	}
	pr := &PullResponse{}
	c, ok := v.Get("cursor")
	if !ok {
		return nil, fmt.Errorf("%w: no cursor", ErrWire)
	}
	if pr.Cursor, err = c.Uint64(); err != nil {
		return nil, fmt.Errorf("%w: cursor: %v", ErrWire, err)
	}
	if g, ok := v.Get("generation"); ok {
		if pr.Generation, err = g.Uint64(); err != nil {
			return nil, fmt.Errorf("%w: generation: %v", ErrWire, err)
		}
	}
	if cv, ok := v.Get("counts"); ok {
		if cv.Kind != canon.Array || len(cv.Elems) > maxCounts {
			return nil, fmt.Errorf("%w: counts is not an array of at most %d", ErrWire, maxCounts)
		}
		pr.HasCounts = true
		for _, e := range cv.Elems {
			if e.Kind != canon.String || len(e.Text) > 16 {
				return nil, fmt.Errorf("%w: counts member", ErrWire)
			}
			pr.Counts = append(pr.Counts, e.Text)
		}
	}
	u, ok := v.Get("usage")
	if !ok || (u.Kind != canon.Array && u.Kind != canon.Null) {
		return nil, fmt.Errorf("%w: usage is not an array", ErrWire)
	}
	if len(u.Elems) > MaxPullRecords {
		return nil, fmt.Errorf("%w: %d records", ErrWire, len(u.Elems))
	}
	pr.Usage, pr.records = make([]UsageWire, 0, len(u.Elems)), len(u.Elems)
	for _, e := range u.Elems {
		w, err := decodeWireValue(e)
		if err != nil {
			t.stats.Refused++
			if b, ours := t.unread(e); ours {
				b.before, b.why = len(pr.Usage), err.Error()
				pr.unread = append(pr.unread, b)
			}
			continue
		}
		pr.Usage = append(pr.Usage, *w)
	}
	return pr, nil
}

// unreadRecord is a record that does not decode: its source ("" when it does
// not say) and period, as far as they can be read, and how many good records
// came before it.
type unreadRecord struct {
	source     string
	start, end time.Time
	before     int
	why        string
}

// unread reads what it can of a record that does not decode, and reports
// whether it may be of this channel: false when it names another consumer, or
// another channel or none.
func (t *UsageTee) unread(v canon.Value) (b unreadRecord, ours bool) {
	if v.Kind != canon.Object {
		return b, true
	}
	text := func(key string) string {
		e, _ := v.Get(key)
		if e.Kind != canon.String {
			return ""
		}
		return e.Text
	}
	who, _ := v.Get("consumer_id")
	if who.Kind == canon.String && !slices.Contains(t.cfg.Contract.Arrangement.Subjects, who.Text) {
		return b, false
	}
	if ch, ok := v.Get("channel_id"); !ok || ch.Kind == canon.String && ch.Text != t.cfg.Contract.ChannelID {
		return b, false
	}
	if e, ok := v.Get("edge_id"); who.Kind == canon.String && (!ok || e.Kind == canon.String) {
		b.source = text("edge_id") + "\x00" + who.Text
	}
	start, err1 := parseWireTime(text("period_start"))
	end, err2 := parseWireTime(text("period_end"))
	if err1 == nil && err2 == nil && start.Before(end) {
		b.start, b.end = start, end
	}
	return b, true
}

// Poll implements Adapter: one read past the cursor (a second when the
// journal's generation changed).
func (t *UsageTee) Poll(ctx context.Context) ([]Reading, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.stats.Polls++
	pr, err := t.fetch(ctx, t.cursor)
	if err != nil {
		return nil, err
	}
	if t.gen != 0 && pr.Generation != t.gen {
		// The aggregator restarted: our cursor means nothing in the new
		// journal. Re-read it from its start.
		t.stats.GenerationResets++
		if pr, err = t.fetch(ctx, 0); err != nil {
			return nil, err
		}
		t.cursor = 0
	}
	t.gen = pr.Generation
	if pr.Cursor > t.cursor {
		t.cursor = pr.Cursor
	}
	ends := make([]time.Time, 0, len(pr.Usage))
	for i := range pr.Usage {
		if e, err := parseWireTime(pr.Usage[i].PeriodEnd); err == nil {
			ends = append(ends, e)
		}
	}
	t.pos.read(ends, pr.records)
	want := t.cfg.Contract.Period()
	channel := t.cfg.Contract.ChannelID
	var out []Reading
	var lacking int
	unread := func(through int) { // the records that do not decode, in order
		for len(pr.unread) > 0 && pr.unread[0].before <= through {
			b := pr.unread[0]
			pr.unread = pr.unread[1:]
			t.refuse(b.source, b.start, b.end, true, alarms{unread: b.why})
		}
	}
	for i := range pr.Usage {
		unread(i)
		t.stats.Records++
		w := &pr.Usage[i]
		source := w.EdgeID + "\x00" + w.ConsumerID
		r, ok, err := t.cfg.Map(w, pr.Generation)
		if err != nil {
			t.stats.Refused++
			if w.ChannelID == channel {
				t.refuse(source, time.Time{}, time.Time{}, hasUse(w), alarms{unread: err.Error()})
			}
			continue
		}
		if !ok {
			continue
		}
		switch w.ChannelID {
		case channel:
			cw, ok := t.channelLocal(w)
			if !ok {
				t.stats.Refused++
				t.stats.NoChannelTotals++
				lacking++
				t.refuse(source, r.PeriodStart, r.PeriodEnd, hasUse(w), alarms{noTotals: true})
				continue
			}
			if r, _, err = t.cfg.Map(cw, pr.Generation); err != nil {
				t.stats.Refused++
				continue
			}
			w = cw
		case "":
			t.stats.Unstamped++
			out = t.offReading(out, r, w.Fresh)
			continue
		default:
			t.stats.OtherChannel++
			out = t.offReading(out, r, w.Fresh)
			continue
		}
		if why := misaligned(r.PeriodStart, r.PeriodEnd, want, w.Fresh); why != "" {
			t.stats.Refused++
			t.stats.PeriodMismatch++
			t.refuse(source, r.PeriodStart, r.PeriodEnd, hasUse(w), alarms{bad: why})
			continue
		}
		if k := int(r.PeriodEnd.Sub(r.PeriodStart) / want); k > 1 {
			// A late tick: whole periods in one record, split evenly so
			// each contract period gets its share.
			parts, err := t.splitPeriods(w, k, pr.Generation)
			if err != nil {
				t.stats.Refused++
				t.refuse(source, r.PeriodStart, r.PeriodEnd, hasUse(w), alarms{unread: err.Error()})
				continue
			}
			t.stats.Split++
			t.good(source)
			out = append(out, parts...)
			continue
		}
		t.good(source)
		out = append(out, r)
	}
	unread(len(pr.Usage))
	var errs []error
	now, was := t.standing(), t.alarmed
	if now.noTotals && !was.noTotals {
		errs = append(errs, fmt.Errorf("%w: %d refused (no channel_series or channel_*_total on a record stamped %s); nothing is metered from them, so their periods reconcile against zero (the listener and every hop to the tee must carry these members)",
			ErrTeeChannelTotals, lacking, channel))
	}
	if now.bad != "" && now.bad != was.bad {
		errs = append(errs, fmt.Errorf("%w: %s, contract interval_sec %d (%s); records refused (set the listener -meter-period to the contract interval)",
			ErrTeePeriod, now.bad, uint64(want/time.Second), want))
	}
	if now.unread != "" && was.unread == "" {
		errs = append(errs, fmt.Errorf("%w: %s", ErrTeeRecord, now.unread))
	}
	if now.spent && !was.spent {
		errs = append(errs, ErrTeeSpent)
	}
	t.alarmed = now // what ended alarms anew
	return out, errors.Join(errs...)
}

// Held is the alarm that still stands after the poll that reported it: why
// the newest record of this channel from a source was refused, until that
// source sends a good one or a period or two pass with no new refused record,
// and ErrTeeSpent with it when refused records cover too much (standing).
// Records of another channel say nothing. Poll reports each once when it
// begins; a caller that logs changes of state asks Held, so that a quiet poll
// is not taken for recovery.
func (t *UsageTee) Held() error {
	var errs []error
	a := t.standing()
	if a.noTotals {
		errs = append(errs, ErrTeeChannelTotals)
	}
	if a.bad != "" {
		errs = append(errs, fmt.Errorf("%w: %s", ErrTeePeriod, a.bad))
	}
	if a.unread != "" {
		errs = append(errs, fmt.Errorf("%w: %s", ErrTeeRecord, a.unread))
	}
	if a.spent {
		errs = append(errs, ErrTeeSpent)
	}
	return errors.Join(errs...)
}

// hasUse reports whether record w carries any use.
func hasUse(w *UsageWire) bool {
	return w.Bytes|w.Packets|w.Txs|w.IngressBytes|w.IngressPackets|w.IngressTxs != 0
}

// offReading appends the Off reading of r, a record of a period the
// consumer spent off this channel, unless its period is misaligned (it then
// marks nothing). The payee's meter marks the subject off for the period,
// and its METER_SUMMARY says so to the payer (off_channel).
func (t *UsageTee) offReading(out []Reading, r Reading, fresh bool) []Reading {
	if misaligned(r.PeriodStart, r.PeriodEnd, t.cfg.Contract.Period(), fresh) != "" {
		return out
	}
	return append(out, Reading{Subject: r.Subject, Direction: r.Direction, PeriodStart: r.PeriodStart, PeriodEnd: r.PeriodEnd,
		Epoch: r.Epoch, RecordID: r.RecordID, Off: true})
}

// channelLocal returns w with its cumulatives replaced by the listener's
// channel-local ones, so the meter's difference between two readings is
// volume on this channel only: the lifetime totals also run over the
// consumer's free and other-channel periods, which this channel must not
// bill. ok is false when w lacks a channel-local cumulative of a metered
// direction (ingress may be absent when the record has none this epoch).
func (t *UsageTee) channelLocal(w *UsageWire) (*UsageWire, bool) {
	cw := *w
	for _, d := range t.cfg.Contract.Arrangement.MeteredDirections {
		switch d {
		case leaf.DirEgress:
			if w.ChannelSeries == 0 || w.ChannelBytesTotal == nil || w.ChannelPacketsTotal == nil || w.ChannelTxsTotal == nil {
				return nil, false
			}
			cw.BytesTotal, cw.PacketsTotal, cw.TxsTotal = *w.ChannelBytesTotal, *w.ChannelPacketsTotal, *w.ChannelTxsTotal
		case leaf.DirIngress:
			if w.IngressBytesTotal == 0 && w.IngressPacketsTotal == 0 && w.IngressTxsTotal == 0 {
				// No ingress in this epoch at all (a counter that meters
				// none, as rxmeter): the channel's share is zero too.
				continue
			}
			if w.ChannelSeries == 0 || w.ChannelIngressBytesTotal == nil || w.ChannelIngressPacketsTotal == nil || w.ChannelIngressTxsTotal == nil {
				return nil, false
			}
			cw.IngressBytesTotal, cw.IngressPacketsTotal, cw.IngressTxsTotal =
				*w.ChannelIngressBytesTotal, *w.ChannelIngressPacketsTotal, *w.ChannelIngressTxsTotal
		}
	}
	return &cw, true
}

// maxCounts bounds a tee's declared counts.
const maxCounts = 8

// MaxTeeSplit bounds how many whole periods one late record may cover.
const MaxTeeSplit = 64

// misaligned returns why a record's period is not aligned to interval, or
// "". It accepts:
//   - a full period: start and end aligned, one interval long;
//   - whole periods from a late tick: start and end aligned, a multiple of
//     the interval up to MaxTeeSplit (the caller splits it);
//   - a partial first period at a meter epoch or reset (fresh): start not
//     aligned, end aligned, shorter than the interval;
//   - a final partial period at shutdown: start aligned, end not aligned,
//     shorter than the interval. Whether it is the source's last record
//     is not known at read time, so any such record is accepted.
func misaligned(start, end time.Time, interval time.Duration, fresh bool) string {
	if interval <= 0 {
		return "contract has no interval"
	}
	aligned := func(at time.Time) bool { return at.UnixNano()%int64(interval) == 0 }
	got := end.Sub(start)
	as, ae := aligned(start), aligned(end)
	switch {
	case got <= 0:
		return fmt.Sprintf("record period %s", got)
	case as && ae && got%interval == 0 && got/interval <= MaxTeeSplit:
		return ""
	case as && ae:
		return fmt.Sprintf("record period %s", got)
	case as && got < interval:
		return "" // final partial at shutdown
	case !as && ae && got < interval && fresh:
		return ""
	case !as && ae && got < interval:
		return fmt.Sprintf("record partial period %s with no meter epoch change", got)
	case !ae && !as:
		return fmt.Sprintf("record period_start %s and period_end %s not aligned",
			start.UTC().Format(time.RFC3339Nano), end.UTC().Format(time.RFC3339Nano))
	}
	return fmt.Sprintf("record period %s", got)
}

// splitPeriods maps a record covering k whole periods as k records, one per
// period, with the deltas split evenly (the remainder in the last) and each
// cumulative as it stood at that period's end.
func (t *UsageTee) splitPeriods(w *UsageWire, k int, gen uint64) ([]Reading, error) {
	start, err := parseWireTime(w.PeriodStart)
	if err != nil {
		return nil, err
	}
	end, err := parseWireTime(w.PeriodEnd)
	if err != nil {
		return nil, err
	}
	step := end.Sub(start) / time.Duration(k)
	share := func(total uint64, j int) uint64 {
		return total*uint64(j+1)/uint64(k) - total*uint64(j)/uint64(k)
	}
	// rest is what parts after j still add, so part j's cumulative is the
	// record's cumulative less it.
	rest := func(total uint64, j int) uint64 { return total - total*uint64(j+1)/uint64(k) }
	out := make([]Reading, 0, k)
	for j := 0; j < k; j++ {
		p := *w
		p.PeriodStart = start.Add(time.Duration(j) * step).UTC().Format(time.RFC3339Nano)
		p.PeriodEnd = start.Add(time.Duration(j+1) * step).UTC().Format(time.RFC3339Nano)
		if w.RecordID != "" {
			p.RecordID = fmt.Sprintf("%s/%d", w.RecordID, j)
		}
		p.Bytes, p.BytesTotal = share(w.Bytes, j), w.BytesTotal-rest(w.Bytes, j)
		p.Packets, p.PacketsTotal = share(w.Packets, j), w.PacketsTotal-rest(w.Packets, j)
		p.Txs, p.TxsTotal = share(w.Txs, j), w.TxsTotal-rest(w.Txs, j)
		p.IngressBytes, p.IngressBytesTotal = share(w.IngressBytes, j), w.IngressBytesTotal-rest(w.IngressBytes, j)
		p.IngressPackets, p.IngressPacketsTotal = share(w.IngressPackets, j), w.IngressPacketsTotal-rest(w.IngressPackets, j)
		p.IngressTxs, p.IngressTxsTotal = share(w.IngressTxs, j), w.IngressTxsTotal-rest(w.IngressTxs, j)
		if w.Classes != nil {
			p.Classes = make(map[string]ClassVolume, len(w.Classes))
			for name, cv := range w.Classes {
				p.Classes[name] = ClassVolume{Bytes: share(cv.Bytes, j), Packets: share(cv.Packets, j), Txs: share(cv.Txs, j)}
			}
		}
		r, ok, err := t.cfg.Map(&p, gen)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: split part %d not mapped", ErrTee, j)
		}
		out = append(out, r)
	}
	return out, nil
}

// ParseUsageTeeSpec splits a meter spec's rest, <url>[:<edge_id>]: the edge
// id is what follows the last colon after the URL's path begins.
func ParseUsageTeeSpec(rest string) (rawURL, edge string, err error) {
	scheme := strings.Index(rest, "://")
	if scheme < 0 {
		return "", "", fmt.Errorf("%w: %q is not a URL", ErrTee, rest)
	}
	slash := strings.Index(rest[scheme+3:], "/")
	if slash < 0 {
		return "", "", fmt.Errorf("%w: %q has no path (want .../v1/usage/tee)", ErrTee, rest)
	}
	pathAt := scheme + 3 + slash
	if c := strings.LastIndex(rest, ":"); c > pathAt {
		return rest[:c], rest[c+1:], nil
	}
	return rest, "", nil
}
