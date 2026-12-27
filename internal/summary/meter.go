package summary

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/bits"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// MaxMeterLeaves bounds the leaves in one METER_SUMMARY (design 3.7: a PoC
// bound, not frozen, so a full message fits the lane's 1 MiB frame with room
// for the envelope). The largest leaf of the three schemas encodes in under
// 700 bytes inside a summary (measured: flow5-v1 with a 128-character link
// and full counters is 637), so MaxMeterLeaves of them stay under
// MaxMeterBytes. A meter tracks no more keys than this (meter.DefaultMaxKeys).
// Larger leaf sets are a seam (leaves by reference).
const MaxMeterLeaves = 1024

// MaxMeterBytes bounds a METER_SUMMARY body: the 1 MiB lane frame less room
// for the envelope.
const MaxMeterBytes = 1<<20 - 16<<10

// maxOffSubject bounds one off_channel subject.
const maxOffSubject = 256

// OffWindow is how many periods, this one included, a payee's summary
// repeats its off marks for: as far as a station keeps its own summaries
// past the reconciled period (ownKeep) and the peer's ahead of it.
const OffWindow = 64

// MaxOffMarks bounds a summary's off_channel.
const MaxOffMarks = MaxMeterLeaves

// OffMark is one off_channel entry: subject was off the channel for (part
// of) period Period.
type OffMark struct {
	Period  uint64 `json:"period"`
	Subject string `json:"subject"`
}

// MeterLimits bounds a METER_SUMMARY body before and while it is parsed.
var MeterLimits = canon.Limits{MaxBytes: MaxMeterBytes, MaxDepth: 4, MaxMembers: MaxMeterLeaves*20 + MaxOffMarks*3 + 256}

// MeterSummary is the body of a METER_SUMMARY (design 3.7): one party's own
// view of period seq, from its own meter. Leaves are carried as raw
// canonical documents so one leaf the receiver cannot parse is a peer fault
// on that leaf, never on the whole summary (design 3.1).
type MeterSummary struct {
	ChannelID  string                    `json:"channel_id"`
	Directions map[string]MeterDirection `json:"directions"`
	LeafSchema string                    `json:"leaf_schema"`
	Leaves     []json.RawMessage         `json:"leaves"`
	// OffChannel, in a payee's summary only, lists the off marks of this
	// period and the OffWindow-1 before it (sorted by period then subject,
	// unique, at most MaxOffMarks): a contract subject its source reported
	// off this channel for (part of) that period, the 1BSV edge's record
	// for it carrying no stamp or another channel's. Every summary repeats
	// the window, so a mark that missed the payer's close of its period
	// still reaches it. The payer caps its own volume of the subject for
	// that period at the payee's leaves for it (none: nothing). It can only
	// lower what the payee is paid. Absent when empty, so a summary without
	// it is unchanged.
	OffChannel  []OffMark `json:"off_channel,omitempty"`
	PeriodEnd   string    `json:"period_end"`
	PeriodStart string    `json:"period_start"`
	// Seq is the period number n >= 1 (PeriodBounds).
	Seq uint64 `json:"seq"`
}

// MeterDirection is one direction of a party's own view: its primary units
// and its own tree over the leaves it sent.
type MeterDirection struct {
	LeafCount       uint64 `json:"leaf_count"`
	LeafRoot        string `json:"leaf_root"`
	UnitsCumulative uint64 `json:"units_cumulative"`
	UnitsDelta      uint64 `json:"units_delta"`
}

// BuildMeterSummary builds a party's own summary of period n from its
// meter's leaves. It refuses a leaf of another schema, subject or unmetered
// direction, a leaf of another period, duplicate keys, and more than
// MaxMeterLeaves leaves.
func BuildMeterSummary(c *contract.Contract, n uint64, leaves []leaf.Leaf) (*MeterSummary, error) {
	if len(leaves) > MaxMeterLeaves {
		return nil, fmt.Errorf("%w: %d leaves, at most %d", ErrInvalid, len(leaves), MaxMeterLeaves)
	}
	start, end, err := PeriodBounds(c, n)
	if err != nil {
		return nil, err
	}
	ps, pe := canon.FormatTime(start), canon.FormatTime(end)
	subjects := map[string]bool{}
	for _, s := range c.Arrangement.Subjects {
		subjects[s] = true
	}
	byDir := map[string][]leaf.Leaf{}
	for _, d := range c.Arrangement.MeteredDirections {
		byDir[d] = nil
	}
	for _, l := range leaves {
		if l.Schema() != c.Arrangement.LeafSchema {
			return nil, fmt.Errorf("%w: a %s leaf in a %s channel", ErrContract, l.Schema(), c.Arrangement.LeafSchema)
		}
		if !subjects[l.Subject()] {
			return nil, fmt.Errorf("%w: subject %q is not the contract's", ErrContract, l.Subject())
		}
		if _, ok := byDir[l.Direction()]; !ok {
			return nil, fmt.Errorf("%w: direction %q is not metered", ErrContract, l.Direction())
		}
		if s, e := l.Period(); s != "" && (s != ps || e != pe) {
			return nil, fmt.Errorf("%w: leaf period %s..%s is not period %d", ErrContract, s, e, n)
		}
		byDir[l.Direction()] = append(byDir[l.Direction()], l)
	}
	m := &MeterSummary{
		ChannelID:   c.ChannelID,
		Directions:  map[string]MeterDirection{},
		LeafSchema:  c.Arrangement.LeafSchema,
		Leaves:      make([]json.RawMessage, 0, len(leaves)),
		PeriodEnd:   pe,
		PeriodStart: ps,
		Seq:         n,
	}
	for _, d := range c.Arrangement.MeteredDirections {
		t, err := leaf.Build(d, byDir[d])
		if err != nil {
			return nil, err
		}
		delta, cum, err := PrimaryTotals(t.Leaves())
		if err != nil {
			return nil, err
		}
		r := t.Root()
		m.Directions[d] = MeterDirection{
			LeafCount:       uint64(t.Count()),
			LeafRoot:        hex.EncodeToString(r[:]),
			UnitsCumulative: cum,
			UnitsDelta:      delta,
		}
		for _, l := range t.Leaves() {
			m.Leaves = append(m.Leaves, l.Encode())
		}
	}
	return m, nil
}

// PrimaryTotals sums the leaves' primary units, refusing overflow.
func PrimaryTotals(leaves []leaf.Leaf) (delta, cum uint64, err error) {
	for _, l := range leaves {
		d, c, ok := l.Primary()
		if !ok {
			continue
		}
		var c1, c2 uint64
		delta, c1 = bits.Add64(delta, d, 0)
		cum, c2 = bits.Add64(cum, c, 0)
		if c1|c2 != 0 {
			return 0, 0, fmt.Errorf("%w: primary units overflow", ErrInvalid)
		}
	}
	return delta, cum, nil
}

// DecodeMeterSummary parses a canonical METER_SUMMARY body. The byte bound is
// checked before anything is read and the leaf count before the leaves are
// decoded. Leaves stay raw: the reconciler judges them one by one.
func DecodeMeterSummary(data []byte) (*MeterSummary, error) {
	if len(data) > MaxMeterBytes {
		return nil, fmt.Errorf("%w: meter summary of %d bytes", canon.ErrTooLarge, len(data))
	}
	v, err := canon.Parse(data, MeterLimits)
	if err != nil {
		return nil, err
	}
	if lv, ok := v.Get("leaves"); ok && len(lv.Elems) > MaxMeterLeaves {
		return nil, fmt.Errorf("%w: %d leaves, at most %d", ErrInvalid, len(lv.Elems), MaxMeterLeaves)
	}
	var m MeterSummary
	if err := canon.Unmarshal(data, MeterLimits, &m); err != nil {
		return nil, err
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return &m, nil
}

// Encode is the body's canonical bytes.
func (m *MeterSummary) Encode() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return canon.Marshal(m)
}

// Validate checks the body's own fields (not the leaves).
func (m *MeterSummary) Validate() error {
	if _, err := keys.ParseChannelID(m.ChannelID); err != nil {
		return invalid("channel_id: %v", err)
	}
	switch m.LeafSchema {
	case leaf.SchemaUsageV1, leaf.SchemaFlow5V1, leaf.SchemaBgwV1:
	default:
		return invalid("leaf_schema %q", m.LeafSchema)
	}
	if m.Seq == 0 {
		return invalid("seq 0 (periods start at 1)")
	}
	s, err := canon.ParseTime(m.PeriodStart)
	if err != nil {
		return invalid("period_start: %v", err)
	}
	e, err := canon.ParseTime(m.PeriodEnd)
	if err != nil {
		return invalid("period_end: %v", err)
	}
	if !s.Before(e) {
		return invalid("period_end is not after period_start")
	}
	if m.Leaves == nil {
		return invalid("leaves must be an array")
	}
	if len(m.Leaves) > MaxMeterLeaves {
		return invalid("%d leaves", len(m.Leaves))
	}
	if len(m.OffChannel) > MaxOffMarks {
		return invalid("%d off_channel marks", len(m.OffChannel))
	}
	for i, o := range m.OffChannel {
		if o.Subject == "" || len(o.Subject) > maxOffSubject {
			return invalid("off_channel subject of %d bytes", len(o.Subject))
		}
		if o.Period == 0 || o.Period > m.Seq || o.Period+OffWindow <= m.Seq {
			return invalid("off_channel period %d outside %d periods up to %d", o.Period, OffWindow, m.Seq)
		}
		if i > 0 {
			p := m.OffChannel[i-1]
			if p.Period > o.Period || (p.Period == o.Period && p.Subject >= o.Subject) {
				return invalid("off_channel is not sorted and unique")
			}
		}
	}
	if len(m.Directions) == 0 || len(m.Directions) > 2 {
		return invalid("%d directions", len(m.Directions))
	}
	for d, dir := range m.Directions {
		if d != leaf.DirEgress && d != leaf.DirIngress {
			return invalid("direction %q", d)
		}
		if dir.UnitsDelta > dir.UnitsCumulative {
			return invalid("directions.%s units_delta above units_cumulative", d)
		}
		if dir.LeafCount > MaxMeterLeaves {
			return invalid("directions.%s leaf_count %d", d, dir.LeafCount)
		}
		if err := canon.ValidHex(dir.LeafRoot, 32); err != nil {
			return invalid("directions.%s.leaf_root: %v", d, err)
		}
	}
	return nil
}

// Period returns the body's period bounds.
func (m *MeterSummary) Period() (time.Time, time.Time) {
	s, _ := canon.ParseTime(m.PeriodStart)
	e, _ := canon.ParseTime(m.PeriodEnd)
	return s, e
}

// DirectionRoots are the party's declared tree roots (each leaf_root).
func (m *MeterSummary) DirectionRoots() (map[string][32]byte, error) {
	out := make(map[string][32]byte, len(m.Directions))
	for d, dir := range m.Directions {
		b, err := canon.DecodeHex(dir.LeafRoot, 32)
		if err != nil {
			return nil, invalid("directions.%s.leaf_root: %v", d, err)
		}
		if dir.LeafCount > leaf.MaxTreeLeaves {
			return nil, invalid("directions.%s leaf_count", d)
		}
		var r [32]byte
		copy(r[:], b)
		out[d] = r
	}
	return out, nil
}

// UsageRoot is the party's own usage root over its declared tree roots:
// what a disclosure proof from its own tree verifies against in a dispute.
func (m *MeterSummary) UsageRoot() ([32]byte, error) {
	roots, err := m.DirectionRoots()
	if err != nil {
		return [32]byte{}, err
	}
	return leaf.UsageRoot(roots)
}
