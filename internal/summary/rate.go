package summary

import (
	"errors"
	"fmt"
	"math/bits"
	"strings"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/leaf"
)

// Rating (pay-per-flow docs/metering.md "Rating the summary", bflow design
// 3.2):
//
//	cumulative_sat floor = rate(summary)
//	rate(summary) = segment_base.sat
//	              + sum over priced dims d of
//	                ceil((units_cum[d] - segment_base.units[d]) * sat[d] / per[d])
//
// The schedule is pinned by rate_schedule_ref = SHA-256 of its canonical
// bytes. The schedule file is bflow-rates-v1, a LAB STAND-IN for the rating
// catalog's resolved plan snapshot (DESIGN's rate_schedule_ref in bound
// mode); it is not frozen. Rating and invoicing integration is a commercial
// seam (design section 7). bflow picks no prices: every schedule in tests
// and fixtures is a labelled example.

// SchemaRates is the lab schedule's schema id.
const SchemaRates = "bflow-rates-v1"

// RoundingCeil is the only rounding (DESIGN: "ceil rounding in the
// schedule's billing unit").
const RoundingCeil = "ceil"

// MaxPrices bounds a schedule's priced dimensions.
const MaxPrices = 256

// ScheduleLimits bounds a schedule document before and while it is parsed.
var ScheduleLimits = canon.Limits{MaxBytes: 32 << 10, MaxDepth: 4, MaxMembers: 4*MaxPrices + 16}

// Errors a caller may test for with errors.Is.
var (
	ErrSchedule = errors.New("summary: invalid rate schedule")
	ErrRate     = errors.New("summary: summary cannot be rated")
	ErrOverflow = errors.New("summary: rating overflows uint64")
)

// Price is sat satoshis per `per` units of a dimension.
type Price struct {
	Per uint64 `json:"per"`
	Sat uint64 `json:"sat"`
}

// Schedule is a bflow-rates-v1 schedule.
type Schedule struct {
	Prices   map[string]Price `json:"prices"`
	Rounding string           `json:"rounding"`
	Schema   string           `json:"schema"`
}

// Fields a dimension may name (the unit fields of the built schemas).
var dimFields = map[string]bool{
	leaf.FieldBytes: true, leaf.FieldPackets: true, leaf.FieldTxs: true, leaf.FieldBatches: true,
}

// ParseDim splits a dimension "<direction>.<field>" or
// "<direction>.<field>.<class>". Class "all" is never a dimension: the
// aggregate is written "<direction>.<field>".
func ParseDim(name string) (dir, field, class string, err error) {
	if len(name) > 64 {
		return "", "", "", fmt.Errorf("dimension of %d bytes", len(name))
	}
	parts := strings.Split(name, ".")
	if len(parts) != 2 && len(parts) != 3 {
		return "", "", "", fmt.Errorf("dimension %q is not <direction>.<field>[.<class>]", name)
	}
	dir, field = parts[0], parts[1]
	if dir != leaf.DirEgress && dir != leaf.DirIngress {
		return "", "", "", fmt.Errorf("dimension %q: direction %q", name, dir)
	}
	if !dimFields[field] {
		return "", "", "", fmt.Errorf("dimension %q: field %q", name, field)
	}
	if len(parts) == 3 {
		class = parts[2]
		if err := leaf.ValidClass(class); err != nil {
			return "", "", "", fmt.Errorf("dimension %q: %v", name, err)
		}
		if class == leaf.ClassAll {
			return "", "", "", fmt.Errorf("dimension %q: class %q is the aggregate, written %s.%s", name, class, dir, field)
		}
	}
	return dir, field, class, nil
}

// DecodeSchedule parses and validates a canonical schedule.
func DecodeSchedule(data []byte) (*Schedule, error) {
	if len(data) > ScheduleLimits.MaxBytes {
		return nil, fmt.Errorf("%w: %d bytes", canon.ErrTooLarge, len(data))
	}
	var s Schedule
	if err := canon.Unmarshal(data, ScheduleLimits, &s); err != nil {
		return nil, err
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

// Validate checks the schedule. It refuses a price on class "all", a zero
// `per`, and a schedule pricing both a field's aggregate and one of its
// classes ("egress.bytes" and "egress.bytes.tx"), which would bill the same
// volume twice.
func (s *Schedule) Validate() error {
	if s.Schema != SchemaRates {
		return fmt.Errorf("%w: schema %q", ErrSchedule, s.Schema)
	}
	if s.Rounding != RoundingCeil {
		return fmt.Errorf("%w: rounding %q", ErrSchedule, s.Rounding)
	}
	if s.Prices == nil {
		return fmt.Errorf("%w: prices must be an object", ErrSchedule)
	}
	if len(s.Prices) > MaxPrices {
		return fmt.Errorf("%w: %d prices", ErrSchedule, len(s.Prices))
	}
	aggregate, classed := map[string]bool{}, map[string]bool{}
	for name, p := range s.Prices {
		dir, field, class, err := ParseDim(name)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrSchedule, err)
		}
		if p.Per == 0 {
			return fmt.Errorf("%w: %s per 0", ErrSchedule, name)
		}
		if class == "" {
			aggregate[dir+"."+field] = true
		} else {
			classed[dir+"."+field] = true
		}
	}
	for f := range aggregate {
		if classed[f] {
			return fmt.Errorf("%w: %s is priced both in aggregate and per class", ErrSchedule, f)
		}
	}
	return nil
}

// CheckContract checks a schedule against a contract's arrangement: every
// priced dimension is in a metered direction, and a direction that is
// metered but not billed is priced at zero (DESIGN: free ingress is "a
// metered direction at rate zero", so "measured, never billed" holds by
// construction).
func (s *Schedule) CheckContract(c *contract.Contract) error {
	if err := s.Validate(); err != nil {
		return err
	}
	metered, billed := map[string]bool{}, map[string]bool{}
	for _, d := range c.Arrangement.MeteredDirections {
		metered[d] = true
	}
	for _, d := range c.Arrangement.BilledDirections {
		billed[d] = true
	}
	for name, p := range s.Prices {
		dir, _, _, _ := ParseDim(name)
		if !metered[dir] {
			return fmt.Errorf("%w: %s prices an unmetered direction", ErrSchedule, name)
		}
		if !billed[dir] && p.Sat != 0 {
			return fmt.Errorf("%w: %s prices a direction the contract does not bill", ErrSchedule, name)
		}
	}
	return nil
}

// Encode is the schedule's canonical bytes.
func (s *Schedule) Encode() ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return canon.Marshal(s)
}

// Ref is rate_schedule_ref: SHA-256 of the canonical bytes, lowercase hex.
func (s *Schedule) Ref() (string, error) {
	b, err := s.Encode()
	if err != nil {
		return "", err
	}
	return canon.HashHex(b), nil
}

// Rate is rate(summary) under sched. It refuses a schedule whose reference
// is not the summary's rate_schedule_ref (the pin), a summary with any
// cumulative below segment_base, and any product, quotient or sum that does
// not fit a uint64.
func Rate(s *Summary, sched *Schedule) (uint64, error) {
	if err := s.Validate(); err != nil {
		return 0, err
	}
	ref, err := sched.Ref()
	if err != nil {
		return 0, err
	}
	if ref != s.RateScheduleRef {
		return 0, fmt.Errorf("%w: schedule %s is not the pinned %s", ErrRate, ref, s.RateScheduleRef)
	}
	return RateUnits(s.Units(), s.SegmentBase, sched)
}

// RateUnits rates cumulative units (dimension to cumulative) forward from
// base. The funded predicate uses it on the payee's own meter (design 3.14);
// Rate uses it on a summary. The schedule is not re-pinned here.
func RateUnits(units map[string]uint64, base SegmentBase, sched *Schedule) (uint64, error) {
	if err := sched.Validate(); err != nil {
		return 0, err
	}
	for d, b := range base.Units {
		if units[d] < b {
			return 0, fmt.Errorf("%w: %s cumulative %d below segment_base %d", ErrRate, d, units[d], b)
		}
	}
	total := base.Sat
	for d, p := range sched.Prices {
		u := units[d] - base.Units[d]
		if u == 0 || p.Sat == 0 {
			continue
		}
		v, err := ceilMulDiv(u, p.Sat, p.Per)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", d, err)
		}
		var carry uint64
		total, carry = bits.Add64(total, v, 0)
		if carry != 0 {
			return 0, ErrOverflow
		}
	}
	return total, nil
}

// ceilMulDiv is ceil(a*b/d) with the product in 128 bits.
func ceilMulDiv(a, b, d uint64) (uint64, error) {
	hi, lo := bits.Mul64(a, b)
	if hi >= d {
		return 0, ErrOverflow
	}
	q, r := bits.Div64(hi, lo, d)
	if r != 0 {
		if q == ^uint64(0) {
			return 0, ErrOverflow
		}
		q++
	}
	return q, nil
}

// ExampleSchedule is a LABELLED EXAMPLE for tests and lab fixtures, not a
// commercial term: one satoshi per 1,000 egress bytes and nothing else.
func ExampleSchedule() *Schedule {
	return &Schedule{
		Prices:   map[string]Price{"egress.bytes": {Per: 1000, Sat: 1}},
		Rounding: RoundingCeil,
		Schema:   SchemaRates,
	}
}

// RefBytes is a reference as 32 bytes.
func RefBytes(ref string) ([32]byte, error) {
	var out [32]byte
	b, err := canon.DecodeHex(ref, 32)
	if err != nil {
		return out, err
	}
	copy(out[:], b)
	return out, nil
}
