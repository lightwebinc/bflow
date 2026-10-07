// Package summary is bflow's usage summaries and rating (pay-per-flow
// DESIGN "Usage summary & Merkle tree" and docs/metering.md "Rating the
// summary"; bflow design 3.2, 3.5, 3.7).
//
// Two documents live here:
//
//   - Summary, the reconciled usage summary a commitment hashes
//     (usage_summary_hash = SHA-256 of its canonical bytes). Both parties
//     build it from the reconciled leaves, so both compute identical bytes.
//   - MeterSummary, the body of a METER_SUMMARY: one party's own view of a
//     period, from its own meter, with its leaves. The lane signs it; the
//     reconciler consumes both parties'.
//
// And the rating: rate(summary) under the contract-pinned rate schedule,
// forward-only across segments through segment_base, ceil rounding per
// dimension, checked arithmetic.
package summary

import (
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// SeqClose is the close sequence (DESIGN "Close"; design 3.11).
const SeqClose = 0xFFFFFFFF

// emptyRoot is an empty direction's leaf_root, leaf.EmptyRoot in hex.
var emptyRoot = hex.EncodeToString(leaf.EmptyRoot[:])

// MaxDims bounds the dimensions per direction (and in segment_base).
const MaxDims = 256

// Limits bounds a summary document before and while it is parsed.
var Limits = canon.Limits{MaxBytes: 64 << 10, MaxDepth: 5, MaxMembers: 4 * MaxDims}

// Errors a caller may test for with errors.Is.
var (
	ErrInvalid  = errors.New("summary: invalid summary")
	ErrContract = errors.New("summary: summary does not match the contract")
)

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// Summary is the reconciled usage summary (design 3.5):
//
//	{ channel_id, seq, period_start, period_end, rate_schedule_ref, leaf_schema,
//	  segment_base: { sat, units: { <dim>: cumulative units } },
//	  directions: { <dir>: { units_cumulative, units_delta, leaf_count, leaf_root,
//	                         dims: { <dim>: cumulative units } } } }
//
// dims and segment_base are PoC additions (design 3.12 R7): dims make
// rate(summary) a function of the summary alone, and segment_base makes it
// forward-only across segments. leaf_root is the direction's RFC 6962 tree
// root (leaf.EmptyRoot with no leaves); leaf_count is a field under
// summary_hash, not bound into the root (design decision F2). Cumulatives are
// channel-local.
type Summary struct {
	ChannelID       string               `json:"channel_id"`
	Directions      map[string]Direction `json:"directions"`
	LeafSchema      string               `json:"leaf_schema"`
	PeriodEnd       string               `json:"period_end"`
	PeriodStart     string               `json:"period_start"`
	RateScheduleRef string               `json:"rate_schedule_ref"`
	SegmentBase     SegmentBase          `json:"segment_base"`
	Seq             uint32               `json:"seq"`
}

// Direction is one metered direction's totals and tree.
type Direction struct {
	Dims            map[string]uint64 `json:"dims"`
	LeafCount       uint64            `json:"leaf_count"`
	LeafRoot        string            `json:"leaf_root"`
	UnitsCumulative uint64            `json:"units_cumulative"`
	UnitsDelta      uint64            `json:"units_delta"`
}

// SegmentBase is the reconciled cumulative units and the rating at the end
// of the last period before the active segment took effect; all zero (and
// units empty) in the first segment (design 3.2).
type SegmentBase struct {
	Sat   uint64            `json:"sat"`
	Units map[string]uint64 `json:"units"`
}

// Empty is the summary the opening commitment (seq 1) hashes: no leaves,
// zero cumulatives, period_start = period_end = effective_from (design 3.4).
// It is pure headroom: payment leads service.
func Empty(c *contract.Contract, seq uint32) *Summary {
	s := &Summary{
		ChannelID:       c.ChannelID,
		Directions:      map[string]Direction{},
		LeafSchema:      c.Arrangement.LeafSchema,
		PeriodEnd:       c.EffectiveFrom,
		PeriodStart:     c.EffectiveFrom,
		RateScheduleRef: c.Pricing.RateScheduleRef,
		SegmentBase:     SegmentBase{Units: map[string]uint64{}},
		Seq:             seq,
	}
	for _, d := range c.Arrangement.MeteredDirections {
		s.Directions[d] = Direction{Dims: map[string]uint64{}, LeafRoot: emptyRoot}
	}
	return s
}

// WithSeq returns a copy under another seq: a top-up inside a period
// re-issues the latest reconciled summary under its own seq (design 3.4),
// and close uses SeqClose.
func (s *Summary) WithSeq(seq uint32) *Summary {
	n := *s
	n.Seq = seq
	return &n
}

// Decode parses and validates a canonical summary.
func Decode(data []byte) (*Summary, error) {
	if len(data) > Limits.MaxBytes {
		return nil, fmt.Errorf("%w: summary of %d bytes", canon.ErrTooLarge, len(data))
	}
	var s Summary
	if err := canon.Unmarshal(data, Limits, &s); err != nil {
		return nil, err
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

// Encode is the summary's canonical bytes.
func (s *Summary) Encode() ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return canon.Marshal(s)
}

// Hash is usage_summary_hash: SHA-256 of the canonical bytes.
func (s *Summary) Hash() ([32]byte, error) {
	b, err := s.Encode()
	if err != nil {
		return [32]byte{}, err
	}
	return canon.Hash(b), nil
}

// HashHex is Hash as lowercase hex.
func (s *Summary) HashHex() (string, error) {
	h, err := s.Hash()
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h[:]), nil
}

// Validate checks the summary's shape and every field.
func (s *Summary) Validate() error {
	if _, err := keys.ParseChannelID(s.ChannelID); err != nil {
		return invalid("channel_id: %v", err)
	}
	switch s.LeafSchema {
	case leaf.SchemaUsageV1, leaf.SchemaFlow5V1, leaf.SchemaBgwV1:
	default:
		return invalid("leaf_schema %q", s.LeafSchema)
	}
	start, err := canon.ParseTime(s.PeriodStart)
	if err != nil {
		return invalid("period_start: %v", err)
	}
	end, err := canon.ParseTime(s.PeriodEnd)
	if err != nil {
		return invalid("period_end: %v", err)
	}
	if end.Before(start) {
		return invalid("period_end before period_start")
	}
	if err := canon.ValidHex(s.RateScheduleRef, 32); err != nil {
		return invalid("rate_schedule_ref: %v", err)
	}
	if s.Seq == 0 {
		return invalid("seq 0 (commitment seqs start at 1)")
	}
	if len(s.Directions) == 0 || len(s.Directions) > 2 {
		return invalid("%d directions", len(s.Directions))
	}
	for d, dir := range s.Directions {
		if d != leaf.DirEgress && d != leaf.DirIngress {
			return invalid("direction %q", d)
		}
		if err := dir.validate(d); err != nil {
			return err
		}
	}
	if s.SegmentBase.Units == nil {
		return invalid("segment_base.units must be an object")
	}
	if len(s.SegmentBase.Units) > 2*MaxDims {
		return invalid("segment_base has %d dims", len(s.SegmentBase.Units))
	}
	for name := range s.SegmentBase.Units {
		if _, _, _, err := ParseDim(name); err != nil {
			return invalid("segment_base.units: %v", err)
		}
	}
	return nil
}

func (d Direction) validate(name string) error {
	if d.Dims == nil {
		return invalid("directions.%s.dims must be an object", name)
	}
	if len(d.Dims) > MaxDims {
		return invalid("directions.%s has %d dims", name, len(d.Dims))
	}
	for dim := range d.Dims {
		dir, _, _, err := ParseDim(dim)
		if err != nil {
			return invalid("directions.%s.dims: %v", name, err)
		}
		if dir != name {
			return invalid("directions.%s carries dim %q", name, dim)
		}
	}
	if d.UnitsDelta > d.UnitsCumulative {
		return invalid("directions.%s units_delta above units_cumulative", name)
	}
	if d.LeafCount > leaf.MaxTreeLeaves {
		return invalid("directions.%s leaf_count %d", name, d.LeafCount)
	}
	if err := canon.ValidHex(d.LeafRoot, 32); err != nil {
		return invalid("directions.%s.leaf_root: %v", name, err)
	}
	if (d.LeafCount == 0) != (d.LeafRoot == emptyRoot) {
		return invalid("directions.%s: leaf_count %d with leaf_root %.8s", name, d.LeafCount, d.LeafRoot)
	}
	return nil
}

// CheckContract checks the summary belongs to c: channel id, leaf schema,
// exactly the metered directions, and the rate schedule of the segment
// active at period_start.
func (s *Summary) CheckContract(c *contract.Contract) error {
	if s.ChannelID != c.ChannelID {
		return fmt.Errorf("%w: channel_id", ErrContract)
	}
	if s.LeafSchema != c.Arrangement.LeafSchema {
		return fmt.Errorf("%w: leaf_schema %q, contract %q", ErrContract, s.LeafSchema, c.Arrangement.LeafSchema)
	}
	if len(s.Directions) != len(c.Arrangement.MeteredDirections) {
		return fmt.Errorf("%w: directions are not the metered directions", ErrContract)
	}
	for _, d := range c.Arrangement.MeteredDirections {
		if _, ok := s.Directions[d]; !ok {
			return fmt.Errorf("%w: metered direction %q missing", ErrContract, d)
		}
	}
	start, _ := canon.ParseTime(s.PeriodStart)
	if start.Before(c.Start()) {
		return fmt.Errorf("%w: period_start before effective_from", ErrContract)
	}
	if ref, _, _ := c.ActiveSegment(start); ref != s.RateScheduleRef {
		return fmt.Errorf("%w: rate_schedule_ref is not the active segment's", ErrContract)
	}
	return nil
}

// DirectionRoots are the directions' tree roots (each leaf_root), what the
// usage root combines.
func (s *Summary) DirectionRoots() (map[string][32]byte, error) {
	out := make(map[string][32]byte, len(s.Directions))
	for d, dir := range s.Directions {
		b, err := canon.DecodeHex(dir.LeafRoot, 32)
		if err != nil {
			return nil, invalid("directions.%s.leaf_root: %v", d, err)
		}
		if dir.LeafCount > leaf.MaxTreeLeaves {
			return nil, invalid("directions.%s leaf_count %d", d, dir.LeafCount)
		}
		var r [32]byte
		copy(r[:], b)
		out[d] = r
	}
	return out, nil
}

// UsageRoot is the usage root the PPF payload carries (design 3.10).
func (s *Summary) UsageRoot() ([32]byte, error) {
	roots, err := s.DirectionRoots()
	if err != nil {
		return [32]byte{}, err
	}
	return leaf.UsageRoot(roots)
}

// OtherRoots are the tree roots of every direction but dir: what a
// disclosure proof for a leaf in dir carries.
func (s *Summary) OtherRoots(dir string) (map[string][32]byte, error) {
	roots, err := s.DirectionRoots()
	if err != nil {
		return nil, err
	}
	delete(roots, dir)
	return roots, nil
}

// Units is every direction's dims merged into one map (dimension names carry
// their direction, so they never collide).
func (s *Summary) Units() map[string]uint64 {
	out := map[string]uint64{}
	for _, d := range s.Directions {
		for k, v := range d.Dims {
			out[k] = v
		}
	}
	return out
}

// PeriodBounds returns period n's bounds (n >= 1): [effective_from + (n-1)
// interval, effective_from + n interval).
func PeriodBounds(c *contract.Contract, n uint64) (time.Time, time.Time, error) {
	if n == 0 {
		return time.Time{}, time.Time{}, fmt.Errorf("summary: period 0 (periods start at 1)")
	}
	iv := c.Settlement.IntervalSec
	if iv == 0 || n > (1<<40)/iv {
		return time.Time{}, time.Time{}, fmt.Errorf("summary: period %d out of range", n)
	}
	start := c.Start().Add(time.Duration((n-1)*iv) * time.Second)
	return start, start.Add(time.Duration(iv) * time.Second), nil
}

// PeriodOf returns the period n whose bounds hold t as its end: the n with
// start < t <= end. A meter reading is assigned to the contract period that
// contains its period_end (design 3.6); a reading whose period ends exactly
// on a boundary belongs to the period that boundary ends. ok is false for
// t at or before effective_from.
func PeriodOf(c *contract.Contract, t time.Time) (n uint64, ok bool) {
	st := c.Start()
	if !t.After(st) {
		return 0, false
	}
	iv := int64(c.Settlement.IntervalSec)
	if iv <= 0 {
		return 0, false
	}
	d := t.Unix() - st.Unix()
	if t.Nanosecond() != 0 {
		d++ // a fractional second past a boundary is in the next period
	}
	return uint64((d + iv - 1) / iv), true
}
