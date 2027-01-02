// Package meter is bflow's meter side: the Pay-Per-Flow adapter contract
// (docs/protocol.md "Metering": the settlement core never meters; it
// consumes meter adapters and commits to what they report), the Meter that
// turns adapter readings into channel-local cumulative leaves per contract
// period, and three adapters:
//
//   - UsageRecord (bound mode): the 1BSV listener's metering record, read
//     from a recorded file of JSON lines or a recorded aggregator pull
//     response. It never pulls a live aggregator: the aggregator's
//     GET /v1/usage moves the journal's served mark, so a live agent needs a
//     read-only tee first (an open question).
//   - BgwTap (bgateway): the router's gateway-v1 usage tap, over loopback
//     HTTP or from a recorded file.
//   - Flow5Synth (sovereign mode): deterministic synthetic flow5-v1
//     readings. The eBPF/XDP meter is not built.
package meter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Sample is one leaf of a reading and how to read its units.
type Sample struct {
	// Leaf carries the key fields and the source's unit values. Its period
	// is the source's; the Meter rewrites it to the contract period.
	Leaf leaf.Leaf
	// Cumulative says the leaf's _cumulative fields are the source's own
	// monotonic counters within the reading's Epoch (the listener's
	// bytes_total, the router's tap cumulatives), so a lost record heals:
	// the next surviving reading's cumulative includes the gap. When false
	// only the deltas mean anything (the listener's per-class split) and
	// the Meter sums them; a lost record's detail is then gone, which is
	// what the derived "unattributed" class recovers in aggregate.
	Cumulative bool
}

// Reading is the protocol's adapter Reading (docs/protocol.md
// "Metering"), carrying samples instead of bare leaves.
type Reading struct {
	// Subject is the contract subject (consumer, link or publisher).
	Subject string
	// Direction is the reading's primary direction; each sample's leaf
	// carries its own (a listener record meters egress and ingress at once).
	Direction string
	// PeriodStart and PeriodEnd are the source's explicit period bounds; the
	// Meter windows on PeriodEnd and never on arrival time.
	PeriodStart, PeriodEnd time.Time
	// Units and UnitsCum are the primary delta and the source cumulative.
	Units, UnitsCum uint64
	// Epoch is the source process identity; a change is a reset signal.
	Epoch uint64
	// RecordID is the replay dedup key.
	RecordID string
	// Leaves are the schema-typed detail samples.
	Leaves []Sample
	// Off says the source's record for the period puts Subject off this
	// channel (the 1BSV edge's record carries no stamp, or another
	// channel's): it carries no leaves, marks the period's source as
	// reported (Reached) and marks Subject off for the periods it covers
	// (OffMarks), a period already closed included.
	Off bool
}

// Adapter is a meter source. Poll returns the readings available now; it
// returns io.EOF once a finite source (a recorded file) is exhausted.
type Adapter interface {
	Poll(ctx context.Context) ([]Reading, error)
}

// Bounds and defaults (not frozen; policy parameters).
const (
	// DefaultMaxKeys is also the most a Meter takes: a period's leaves are
	// its touched keys, and a period's METER_SUMMARY pages carry no more
	// than this.
	DefaultMaxKeys     = summary.MaxPeriodLeaves
	DefaultDedupWindow = 1 << 16
	DefaultMaxAhead    = 4
	MaxRecordIDLen     = 256
	// MaxEpochMarks bounds the per-epoch high-water marks a key keeps; the
	// oldest (by period_end) is evicted first.
	MaxEpochMarks = 8
)

// Config configures a Meter.
type Config struct {
	Contract *contract.Contract
	// MaxKeys bounds the leaf keys tracked (DefaultMaxKeys; a larger value
	// is taken as DefaultMaxKeys, so every period's summary can be built).
	MaxKeys int
	// DedupWindow bounds the remembered record ids (DefaultDedupWindow).
	DedupWindow int
	// MaxAhead bounds how many periods past the open one a reading may
	// land in (DefaultMaxAhead); a reading further ahead is refused.
	MaxAhead uint64
	// Now is the clock LatestEnd is clamped by (time.Now).
	Now func() time.Time
}

// Stats count what Ingest did.
type Stats struct {
	Accepted, Replayed, Stale, PreStart, Refused, TooFar, SamplesRefused uint64
	// OffMarked counts Off readings taken: periods a subject was off the
	// channel by the source's record.
	OffMarked uint64
	// Late counts readings accepted after their period closed: their
	// volume went into the open period.
	Late uint64
	// KeysRefused counts samples of a new key refused because the meter
	// already tracks MaxKeys keys: their use is not metered here.
	KeysRefused uint64
}

// Errors a caller may test for with errors.Is.
var (
	ErrReading  = errors.New("meter: invalid reading")
	ErrOrder    = errors.New("meter: periods close in order")
	ErrCapacity = errors.New("meter: key capacity reached")
)

// epochMark is a key's high-water mark within one source epoch.
type epochMark struct {
	lastEnd time.Time // the latest period_end seen in this epoch
	hasSrc  bool
	src     []uint64 // the source cumulative at the epoch's last cumulative sample
}

type keyState struct {
	tmpl leaf.Leaf
	// marks holds a high-water mark per recently seen epoch, so a late
	// record of an older epoch is judged against its own epoch (stale, or
	// the difference from that epoch's last cumulative) and never resets
	// the newer one. At most MaxEpochMarks; evicting one raises evictedEnd.
	marks map[uint64]*epochMark
	// evictedEnd is the latest period_end of any evicted epoch: a sample of
	// an unknown epoch ending at or before it may be an evicted epoch's
	// replay and is dropped (under-counting is the conservative side).
	evictedEnd time.Time
	local      []uint64 // channel-local cumulative, folded through the last closed period
	emitted    []uint64 // local at the last emission
	pending    map[uint64][]uint64
	touched    map[uint64]bool
	// late is the part of pending that was used in earlier periods: what
	// readings brought whose period was closed, and what a cumulative made up
	// for readings that were lost.
	late map[uint64][]uint64
	// early is what readings from before the joined period's end brought
	// (Join). It is not exported with the state.
	early []uint64
}

// Meter keeps channel-local cumulatives per leaf key: they
// start at zero when the contract takes effect and never fall, across meter
// restarts (an epoch change falls back to the period delta rather than a
// negative difference), replays (record id dedup) and lost records (the
// next cumulative reading carries the gap). A reading is assigned to the
// contract period containing its period_end. Zero readings (idle
// heartbeats) are kept, so "no data" differs from "no traffic".
//
// A Meter is not safe for concurrent use.
type Meter struct {
	c        *contract.Contract
	subjects map[string]bool
	metered  map[string]bool
	maxKeys  int
	maxAhead uint64
	keys     map[string]*keyState
	seen     map[string]struct{}
	seenQ    []string
	seenHead int
	closed   uint64
	stats    Stats
	// latestEnd is the latest in-channel period_end of any reading taken
	// (accepted or stale), never past now plus one period: how far the
	// source has reported.
	latestEnd time.Time
	// reached holds each open period (above closed) whose end an accepted
	// in-channel reading covers: the source has reported through it. A
	// reading wholly in a later period does not mark an earlier one.
	// Pruned on Close; bounded by maxAhead.
	reached map[uint64]struct{}
	// lateFrom is, per open period that holds use of earlier ones
	// (keyState.late), the first of those.
	lateFrom map[uint64]uint64
	// off holds, per period, the subjects an Off reading marked off this
	// channel, for the last summary.OffWindow closed periods and the open
	// ones. Pruned on Close.
	off map[uint64]map[string]bool
	// hist holds, per closed period of the last summary.OffWindow, what
	// Close folded into each key's channel-local cumulative (nonzero only):
	// what a late off mark takes back (Adjust).
	hist map[uint64]map[string][]uint64
	// applied holds the off marks a payer has applied, per period of the
	// last summary.OffWindow closed ones and the open one.
	applied map[uint64]map[string]bool
	// joinEnd is the end of period joinAt, which Join named, when joined.
	// earlyTo is how far what a cumulative made up for, and Early counts,
	// goes: it may be past joinAt.
	joined  bool
	joinAt  uint64
	earlyTo uint64
	joinEnd time.Time
	now     func() time.Time
}

// New returns a Meter for c.
func New(cfg Config) (*Meter, error) {
	c := cfg.Contract
	if c == nil {
		return nil, errors.New("meter: nil contract")
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	m := &Meter{
		c:        c,
		subjects: map[string]bool{},
		metered:  map[string]bool{},
		maxKeys:  cfg.MaxKeys,
		maxAhead: cfg.MaxAhead,
		keys:     map[string]*keyState{},
		seen:     map[string]struct{}{},
		now:      cfg.Now,
	}
	if m.now == nil {
		m.now = time.Now
	}
	if m.maxKeys <= 0 || m.maxKeys > DefaultMaxKeys {
		m.maxKeys = DefaultMaxKeys
	}
	if m.maxAhead == 0 {
		m.maxAhead = DefaultMaxAhead
	}
	w := cfg.DedupWindow
	if w <= 0 {
		w = DefaultDedupWindow
	}
	m.seenQ = make([]string, w)
	for _, s := range c.Arrangement.Subjects {
		m.subjects[s] = true
	}
	for _, d := range c.Arrangement.MeteredDirections {
		m.metered[d] = true
	}
	return m, nil
}

// Stats returns the counters.
func (m *Meter) Stats() Stats { return m.stats }

// LatestEnd is the latest in-channel period_end of any reading the meter has
// taken (zero before the first), clamped to now plus one period: the source
// has reported up to it, so a period ending at or before it has its record
// here. A reading outside the channel, or ending far in the future, does not
// move it, so it cannot pin it and silence the settle delay.
func (m *Meter) LatestEnd() time.Time { return m.latestEnd }

// Reached reports whether the source has reported through period n: an
// accepted in-channel reading covers n's end (starts before it, ends at or
// after it). Unlike LatestEnd, a reading wholly in period n+1 does not
// reach n, so it cannot end the settle wait for n early.
func (m *Meter) Reached(n uint64) bool {
	_, ok := m.reached[n]
	return ok
}

// MaxAhead is how many periods past the open one a reading may land in.
func (m *Meter) MaxAhead() uint64 { return m.maxAhead }

// Closed is the last closed period (0 before the first).
func (m *Meter) Closed() uint64 { return m.closed }

func (m *Meter) remember(id string) {
	if old := m.seenQ[m.seenHead]; old != "" {
		delete(m.seen, old)
	}
	m.seenQ[m.seenHead] = id
	m.seen[id] = struct{}{}
	m.seenHead = (m.seenHead + 1) % len(m.seenQ)
}

// Ingest takes one reading. It returns false with a nil error for a replay
// (a remembered record id), a stale reading and a reading before
// effective_from (which only seeds the source counters); an error refuses
// the reading as a whole. A sample of another schema, subject or unmetered
// direction is skipped and counted, never fatal.
func (m *Meter) Ingest(r Reading) (bool, error) {
	if r.RecordID == "" || len(r.RecordID) > MaxRecordIDLen {
		m.stats.Refused++
		return false, fmt.Errorf("%w: record id of %d bytes", ErrReading, len(r.RecordID))
	}
	if !r.PeriodStart.Before(r.PeriodEnd) {
		m.stats.Refused++
		return false, fmt.Errorf("%w: period_end is not after period_start", ErrReading)
	}
	if _, dup := m.seen[r.RecordID]; dup {
		m.stats.Replayed++
		return false, nil
	}
	n, inChannel := summary.PeriodOf(m.c, r.PeriodEnd)
	raw := n
	if inChannel && n <= m.closed {
		// Late: its volume lands in the open period (cumulatives carry it).
		n = m.closed + 1
	}
	if inChannel && n > m.closed+1+m.maxAhead {
		m.stats.TooFar++
		return false, fmt.Errorf("%w: period %d is more than %d past the open period", ErrReading, n, m.maxAhead)
	}
	if r.Off && (len(r.Leaves) > 0 || !m.subjects[r.Subject]) {
		m.stats.Refused++
		return false, fmt.Errorf("%w: an off-channel reading carries leaves or another subject", ErrReading)
	}
	m.remember(r.RecordID)
	if r.Off {
		if !inChannel {
			m.stats.PreStart++
			return false, nil
		}
		m.markOff(r, raw)
		m.markReached(r, raw)
		m.stats.OffMarked++
		return false, nil
	}
	if inChannel {
		end := r.PeriodEnd
		if lim := m.now().Add(m.c.Period()); end.After(lim) {
			end = lim
		}
		if end.After(m.latestEnd) {
			m.latestEnd = end
		}
	}
	used := false
	for _, s := range r.Leaves {
		ok, err := m.sample(r, s, n, raw, inChannel, m.joined && r.PeriodStart.Before(m.joinEnd))
		if err != nil {
			m.stats.SamplesRefused++
			if errors.Is(err, ErrCapacity) {
				m.stats.KeysRefused++
			}
			continue
		}
		used = used || ok
	}
	switch {
	case !inChannel:
		m.stats.PreStart++
		return false, nil
	case !used && len(r.Leaves) > 0:
		m.stats.Stale++
		return false, nil
	}
	m.markReached(r, raw)
	m.stats.Accepted++
	if raw != n && len(r.Leaves) > 0 {
		m.stats.Late++
	}
	return true, nil
}

// markReached marks every open period whose end the accepted reading r
// covers (r.PeriodStart < end <= r.PeriodEnd, the end clamped to now plus
// one period): the source has reported through it, aligned or not. A
// reading starting at or after a period's end does not mark it.
// raw is r's period; the range is bounded by maxAhead.
func (m *Meter) markReached(r Reading, raw uint64) {
	end := r.PeriodEnd
	if lim := m.now().Add(m.c.Period()); end.After(lim) {
		end = lim
	}
	lo := uint64(1)
	if q, ok := summary.PeriodOf(m.c, r.PeriodStart); ok {
		lo = q
	}
	lo = max(lo, m.closed+1)
	for q := lo; q <= raw; q++ {
		_, pe, err := summary.PeriodBounds(m.c, q)
		if err != nil || pe.After(end) || !r.PeriodStart.Before(pe) {
			continue
		}
		if m.reached == nil {
			m.reached = make(map[uint64]struct{})
		}
		m.reached[q] = struct{}{}
	}
}

// markOff marks r.Subject off the channel in every period r covers (as
// markReached counts covering: the period's end inside r, so a record never
// marks the period before it), a closed one of the last summary.OffWindow
// included: a late Off record still marks its own period.
func (m *Meter) markOff(r Reading, raw uint64) {
	lo := uint64(1)
	if q, ok := summary.PeriodOf(m.c, r.PeriodStart); ok {
		lo = q
	}
	end := r.PeriodEnd
	if lim := m.now().Add(m.c.Period()); end.After(lim) {
		end = lim
	}
	if m.closed >= summary.OffWindow {
		lo = max(lo, m.closed-summary.OffWindow+1)
	}
	for q := lo; q <= raw; q++ {
		_, pe, err := summary.PeriodBounds(m.c, q)
		if err != nil || pe.After(end) || !r.PeriodStart.Before(pe) {
			continue
		}
		if m.off == nil {
			m.off = map[uint64]map[string]bool{}
		}
		if m.off[q] == nil {
			m.off[q] = map[string]bool{}
		}
		m.off[q][r.Subject] = true
	}
}

// OffMarks lists the off marks of periods n-summary.OffWindow+1 through n,
// sorted by period then subject, the newest summary.MaxOffMarks of them: a
// payee's summary of period n repeats them all, so a mark that missed the
// payer's close of its period still reaches it. A subject a channel reading
// also touched in the period is listed too: the payer then caps its own
// volume of the period at the payee's leaves for it.
func (m *Meter) OffMarks(n uint64) []summary.OffMark {
	var out []summary.OffMark
	for q, subs := range m.off {
		if q > n || q+summary.OffWindow <= n {
			continue
		}
		for s := range subs {
			out = append(out, summary.OffMark{Period: q, Subject: s})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Period != out[j].Period {
			return out[i].Period < out[j].Period
		}
		return out[i].Subject < out[j].Subject
	})
	if len(out) > summary.MaxOffMarks {
		out = out[len(out)-summary.MaxOffMarks:]
	}
	return out
}

// SubjectKeys lists, sorted, the keys of subject the meter holds.
func (m *Meter) SubjectKeys(subject string) []string {
	var out []string
	for k, st := range m.keys {
		if st.tmpl != nil && st.tmpl.Subject() == subject {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// PeriodAdds is what period q adds to key: the pending volume of the open
// period (q = Closed()+1), or what Close folded in for a closed one of the
// last summary.OffWindow (nil if none).
func (m *Meter) PeriodAdds(q uint64, key string) []uint64 {
	if q == m.closed+1 {
		if st := m.keys[key]; st != nil {
			return append([]uint64(nil), st.pending[q]...)
		}
		return nil
	}
	return append([]uint64(nil), m.hist[q][key]...)
}

// Adjust takes sub back from what period q added to key: from the open
// period's pending volume (q = Closed()+1), or, for a closed period of the
// last summary.OffWindow, from the key's channel-local cumulative at the
// next close (it never takes more than q added). A payer applies a payee's
// off mark this way.
func (m *Meter) Adjust(q uint64, key string, sub []uint64) error {
	st := m.keys[key]
	if st == nil || len(sub) != len(st.local) {
		return fmt.Errorf("%w: adjust of an unknown key", ErrReading)
	}
	var from []uint64
	if q == m.closed+1 {
		from = st.pending[q]
	} else {
		from = m.hist[q][key]
	}
	if from == nil {
		return fmt.Errorf("%w: period %d added nothing to the key", ErrReading, q)
	}
	for i := range sub {
		if sub[i] > from[i] {
			return fmt.Errorf("%w: adjust above what period %d added", ErrReading, q)
		}
	}
	for i := range sub {
		from[i] -= sub[i]
		if q != m.closed+1 {
			st.local[i] -= sub[i]
			st.emitted[i] -= sub[i]
		}
	}
	if q != m.closed+1 {
		st.touched[m.closed+1] = true // the lowered cumulative is sent at the next close
	}
	return nil
}

// MarkApplied records that the off mark of subject for period q was
// applied; Applied reports it.
func (m *Meter) MarkApplied(q uint64, subject string) {
	if m.applied == nil {
		m.applied = map[uint64]map[string]bool{}
	}
	if m.applied[q] == nil {
		m.applied[q] = map[string]bool{}
	}
	m.applied[q][subject] = true
}

// Applied reports whether the off mark of subject for period q was applied.
func (m *Meter) Applied(q uint64, subject string) bool { return m.applied[q][subject] }

func (m *Meter) sample(r Reading, s Sample, n, raw uint64, inChannel, early bool) (bool, error) {
	l := s.Leaf
	if l == nil {
		return false, fmt.Errorf("%w: nil leaf", ErrReading)
	}
	if l.Schema() != m.c.Arrangement.LeafSchema || !m.subjects[l.Subject()] || !m.metered[l.Direction()] {
		return false, fmt.Errorf("%w: sample outside the contract", ErrReading)
	}
	if err := l.Validate(); err != nil {
		return false, err
	}
	if l.Schema() == leaf.SchemaUsageV1 {
		if u := l.(leaf.UsageV1); u.Class == leaf.ClassUnattributed {
			return false, fmt.Errorf("%w: class %q is derived, never metered", ErrReading, u.Class)
		}
	}
	key := string(l.Key())
	st := m.keys[key]
	if st == nil {
		if len(m.keys) >= m.maxKeys {
			return false, ErrCapacity
		}
		k := len(l.Units())
		st = &keyState{
			local: make([]uint64, k), emitted: make([]uint64, k),
			pending: map[uint64][]uint64{}, touched: map[uint64]bool{},
			marks: map[uint64]*epochMark{},
		}
		m.keys[key] = st
	}
	units := l.Units()
	mk := st.marks[r.Epoch]
	if s.Cumulative && mk == nil && !st.evictedEnd.IsZero() && !r.PeriodEnd.After(st.evictedEnd) {
		return false, nil // stale: may belong to an epoch whose mark was evicted
	}
	if mk != nil && s.Cumulative && !r.PeriodEnd.After(mk.lastEnd) {
		return false, nil // stale: an older record of this key in its epoch
	}
	// first is the earliest period the sample brings use of: its own, or the
	// one after the key's last reading when readings between were lost.
	first := raw
	if mk != nil && s.Cumulative && mk.hasSrc {
		if q, ok := summary.PeriodOf(m.c, mk.lastEnd); ok {
			first = min(first, q+1)
		}
	}
	add := make([]uint64, len(units))
	for i, u := range units {
		if s.Cumulative && mk != nil && mk.hasSrc && u.Cum >= mk.src[i] {
			add[i] = u.Cum - mk.src[i]
		} else {
			// First sight of the epoch, a counter that fell within its
			// epoch, or a delta-only source: the period delta.
			add[i] = u.Delta
		}
	}
	if mk == nil {
		mk = &epochMark{}
		st.addMark(r.Epoch, mk)
	}
	if s.Cumulative {
		mk.src = make([]uint64, len(units))
		for i, u := range units {
			mk.src[i] = u.Cum
		}
		mk.hasSrc = true
	} else {
		// A delta-only sample breaks every epoch's cumulative chain: the
		// next cumulative sample adds its own delta, never a difference that
		// would count this sample again.
		for _, em := range st.marks {
			em.hasSrc = false
		}
	}
	if r.PeriodEnd.After(mk.lastEnd) {
		mk.lastEnd = r.PeriodEnd
	}
	if !inChannel {
		// Before effective_from: seed the source counters only, so the first
		// in-channel reading adds exactly the in-channel volume.
		return true, nil
	}
	p := st.pending[n]
	if p == nil {
		p = make([]uint64, len(units))
	}
	for i := range p {
		var c uint64
		p[i], c = bits.Add64(p[i], add[i], 0)
		if c != 0 {
			return false, fmt.Errorf("%w: cumulative overflow", ErrReading)
		}
	}
	st.pending[n] = p
	if early {
		st.early = addTo(st.early, add)
	}
	st.touched[n] = true
	for i, u := range units {
		was := add[i]
		if raw == n {
			was -= min(u.Delta, was)
		}
		if was == 0 || first >= n {
			continue
		}
		if m.joined && !early && first <= m.joinAt { // it makes up for lost ones
			e := make([]uint64, len(units))
			e[i] = was
			st.early = addTo(st.early, e)
			m.earlyTo = max(m.earlyTo, min(raw, n-1))
		}
		if q, ok := m.lateFrom[n]; !ok || first < q {
			if m.lateFrom == nil {
				m.lateFrom = map[uint64]uint64{}
			}
			m.lateFrom[n] = first
		}
		if st.late == nil {
			st.late = map[uint64][]uint64{}
		}
		if st.late[n] == nil {
			st.late[n] = make([]uint64, len(units))
		}
		st.late[n][i] = satAdd(st.late[n][i], was)
	}
	// Keep the earliest first_seen and the latest last_seen of a flow.
	if f, ok := l.(leaf.Flow5V1); ok {
		if old, ok := st.tmpl.(leaf.Flow5V1); ok {
			f.FirstSeen = min(f.FirstSeen, old.FirstSeen)
			f.LastSeen = max(f.LastSeen, old.LastSeen)
		}
		l = f
	}
	st.tmpl = l
	return true, nil
}

// addMark records epoch's mark, evicting the mark with the oldest lastEnd
// (ties: the lowest epoch) when MaxEpochMarks are held.
func (st *keyState) addMark(epoch uint64, mk *epochMark) {
	if len(st.marks) >= MaxEpochMarks {
		var old uint64
		var oldMk *epochMark
		for e, m := range st.marks {
			if oldMk == nil || m.lastEnd.Before(oldMk.lastEnd) || (m.lastEnd.Equal(oldMk.lastEnd) && e < old) {
				old, oldMk = e, m
			}
		}
		if oldMk.lastEnd.After(st.evictedEnd) {
			st.evictedEnd = oldMk.lastEnd
		}
		delete(st.marks, old)
	}
	st.marks[epoch] = mk
}

// Close closes period n (n must be the next period) and returns its leaves:
// one per key with at least one reading assigned to a period up to n, each
// carrying the period's delta and the channel-local cumulative.
func (m *Meter) Close(n uint64) ([]leaf.Leaf, error) {
	if n != m.closed+1 {
		return nil, fmt.Errorf("%w: close %d after %d", ErrOrder, n, m.closed)
	}
	start, end, err := summary.PeriodBounds(m.c, n)
	if err != nil {
		return nil, err
	}
	ps, pe := canon.FormatTime(start), canon.FormatTime(end)
	var out []leaf.Leaf
	names := make([]string, 0, len(m.keys))
	for k := range m.keys {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		st := m.keys[k]
		for q := range st.late {
			if q <= n {
				delete(st.late, q)
			}
		}
		for q, add := range st.pending {
			if q > n {
				continue
			}
			for i := range st.local {
				var c uint64
				st.local[i], c = bits.Add64(st.local[i], add[i], 0)
				if c != 0 {
					return nil, fmt.Errorf("%w: cumulative overflow", ErrReading)
				}
			}
			delete(st.pending, q)
			if !allZero(add) {
				if m.hist == nil {
					m.hist = map[uint64]map[string][]uint64{}
				}
				if m.hist[n] == nil {
					m.hist[n] = map[string][]uint64{}
				}
				h := m.hist[n][k]
				if h == nil {
					h = make([]uint64, len(add))
				}
				for i := range add {
					h[i] += add[i]
				}
				m.hist[n][k] = h
			}
		}
		touched := false
		for q := range st.touched {
			if q <= n {
				touched = true
				delete(st.touched, q)
			}
		}
		if !touched || st.tmpl == nil {
			continue
		}
		base := st.tmpl.Units()
		units := make([]leaf.Unit, len(base))
		for i, u := range base {
			units[i] = leaf.Unit{Name: u.Name, Delta: st.local[i] - st.emitted[i], Cum: st.local[i]}
		}
		l, err := st.tmpl.With(nil, ps, pe, units)
		if err != nil {
			return nil, err
		}
		copy(st.emitted, st.local)
		out = append(out, l)
	}
	for q := range m.reached {
		if q <= n {
			delete(m.reached, q)
		}
	}
	for q := range m.lateFrom {
		if q <= n {
			delete(m.lateFrom, q)
		}
	}
	for q := range m.off {
		if q+summary.OffWindow <= n {
			delete(m.off, q)
		}
	}
	for q := range m.applied {
		if q+summary.OffWindow <= n {
			delete(m.applied, q)
		}
	}
	for q := range m.hist {
		if q+summary.OffWindow <= n {
			delete(m.hist, q)
		}
	}
	m.closed = n
	return out, nil
}

// Join tells the meter that its user takes what was metered through period n
// from elsewhere: Early then counts the use that readings from before n's end
// still bring, and what a later cumulative makes up for lost ones.
func (m *Meter) Join(n uint64) error {
	_, end, err := summary.PeriodBounds(m.c, n)
	if err != nil {
		return err
	}
	m.joined, m.joinAt, m.joinEnd, m.earlyTo = true, n, end, max(m.earlyTo, n)
	return nil
}

// Early is the use, per rating dimension, that the readings taken since Join
// brought of the time before the end of its period. A cumulative that made up
// for lost records counts whole: through is the last period its use may be of.
func (m *Meter) Early() (units map[string]uint64, through uint64) {
	out := map[string]uint64{}
	for _, st := range m.keys {
		if st.early != nil {
			addDims(out, st.tmpl, st.early)
		}
	}
	return out, m.earlyTo
}

// Units returns the channel-local cumulative per rating dimension, including
// the period in progress: the payee's own meter for the funded predicate's
// owed(c). A sum that would overflow saturates.
func (m *Meter) Units() map[string]uint64 { return m.units(math.MaxUint64, 0) }

// ClosedUnits is Units through the last closed period only, without the
// period in progress.
func (m *Meter) ClosedUnits() map[string]uint64 { return m.units(0, 0) }

// Through is Units through the end of period n, or of the last closed period
// when that is later.
func (m *Meter) Through(n uint64) map[string]uint64 { return m.units(n, 0) }

// Timely is Through(n) less the use of earlier periods that came late, and
// over how many periods before n that use goes back (0: there is none).
func (m *Meter) Timely(n uint64) (units map[string]uint64, over uint64) {
	for q, first := range m.lateFrom {
		if q <= n && first < n {
			over = max(over, n-first)
		}
	}
	return m.units(n, withoutLate), over
}

// Used is Through(n) with the use of those periods that is counted in a later,
// open one. Where a cumulative made up for several lost records, that is all it
// made up for, also of periods after n.
func (m *Meter) Used(n uint64) map[string]uint64 { return m.units(n, withLate) }

// How units takes late use.
const (
	withoutLate = iota + 1 // leaves it out of the periods it is counted in
	withLate               // adds that counted in later periods
)

func (m *Meter) units(n uint64, how int) map[string]uint64 {
	out := map[string]uint64{}
	for _, st := range m.keys {
		if st.tmpl == nil {
			continue
		}
		cum := append([]uint64(nil), st.local...)
		for q, add := range st.pending {
			if q <= n {
				cum = addTo(cum, add)
			}
		}
		for q, was := range st.late {
			switch {
			case how == withoutLate && q <= n:
				for i := range cum {
					cum[i] -= min(was[i], cum[i])
				}
			case how == withLate && q > n && m.lateFrom[q] <= n:
				cum = addTo(cum, was)
			}
		}
		addDims(out, st.tmpl, cum)
	}
	return out
}

// Deltas is the use of one period per rating dimension, from the leaves of
// its METER_SUMMARY.
func Deltas(leaves []leaf.Leaf) map[string]uint64 {
	out := map[string]uint64{}
	for _, l := range leaves {
		var d []uint64
		for _, u := range l.Units() {
			d = append(d, u.Delta)
		}
		addDims(out, l, d)
	}
	return out
}

// addDims adds to out the rating dimensions of l with cum as its units.
func addDims(out map[string]uint64, l leaf.Leaf, cum []uint64) {
	units := l.Units()
	for i := range units {
		units[i] = leaf.Unit{Name: units[i].Name, Cum: cum[i]}
	}
	s, e := l.Period()
	w, err := l.With(nil, s, e, units)
	if err != nil {
		return
	}
	for _, d := range w.Dims() {
		out[d.Name] = satAdd(out[d.Name], d.Cum)
	}
}

// addTo adds add to sum, made on first use.
func addTo(sum, add []uint64) []uint64 {
	if sum == nil {
		sum = make([]uint64, len(add))
	}
	for i := range add {
		sum[i] = satAdd(sum[i], add[i])
	}
	return sum
}

func allZero(xs []uint64) bool {
	for _, x := range xs {
		if x != 0 {
			return false
		}
	}
	return true
}

func satAdd(a, b uint64) uint64 {
	s, c := bits.Add64(a, b, 0)
	if c != 0 {
		return ^uint64(0)
	}
	return s
}

// Pump polls a once and ingests every reading. It returns the number
// accepted and the poll error (io.EOF from a finished file source). Refused
// readings are counted in Stats, not returned.
func Pump(ctx context.Context, a Adapter, m *Meter) (int, error) {
	rs, err := a.Poll(ctx)
	n := 0
	for _, r := range rs {
		if ok, _ := m.Ingest(r); ok {
			n++
		}
	}
	return n, err
}
