// Package contract is the bflow contract (pay-per-flow DESIGN "Contract",
// bflow design 3.2): its canonical JSON, validation, hash, segments and the
// propose, accept and reject bodies.
//
// The contract is version 3, as in DESIGN: version 2's document plus
// arrangement.subjects, settlement.reconciliation_tolerance_bp,
// settlement.amount_threshold_sat, settlement.units_threshold and
// settlement.prepay_cap_sat (design 3.2 and 3.12 R7), or version 4: version
// 3's document plus enforcement.stale_windows (ruling O42). A parser that
// refuses unknown keys must not share a version number with one that does
// not know them, so version 2 is not accepted, and a version 3 document that
// carries a version 4 key is refused.
package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
)

// The contract versions bflow accepts. Version is the newest; version 3
// documents keep working unchanged.
const (
	Version3 = 3
	Version4 = 4
	Version  = Version4
)

// Limits bounds a contract document (and a body carrying one) before it is
// parsed.
var Limits = canon.Limits{MaxBytes: 32 << 10, MaxDepth: canon.DefaultDepth, MaxMembers: 1024}

// Enumerations and bounds. The bounds are PoC bounds, not frozen; they keep
// later arithmetic (periods times rates) inside uint64.
const (
	ModeBound     = "bound"
	ModeSovereign = "sovereign"

	// DisciplinePrepay is the prepay discipline (every version).
	// DisciplineNetSettle is DESIGN's net-settle (arrangement A4, phase 6):
	// contract version 4, sovereign mode only.
	DisciplinePrepay    = "prepay"
	DisciplineNetSettle = "net-settle"

	DirEgress  = "egress"
	DirIngress = "ingress"

	SchemaUsageV1 = "usage-v1"
	SchemaFlow5V1 = "flow5-v1"
	SchemaBgwV1   = "gateway-v1"

	RoundingCeil = "ceil"

	LapseThrottle = "throttle"
	LapseDrop     = "drop"

	MaxSubjects      = 64
	MaxSubjectLen    = 128
	MaxSegments      = 64
	MaxIntervalSec   = 366 * 24 * 3600
	MaxJitterPct     = 99
	MaxPeriods       = 10_000 // lookahead and max_unsettled bounds
	MaxConfirmation  = 1_000
	MaxToleranceBp   = 10_000
	MaxMoneySat      = 21_000_000 * 100_000_000
	MaxDisputeWindow = 366 * 24 * 3600
	MaxRoleLen       = 32
	// MaxStaleWindows bounds enforcement.stale_windows (ruling O42): the
	// credit windows a gate holds the last known state once its control
	// input is stale, before it throttles.
	MaxStaleWindows = 4
	// MaxSettleBlocks bounds enforcement.settle_blocks: the blocks a net
	// payee waits past a period's end for its payment's proof.
	MaxSettleBlocks     = 144
	DefaultSettleBlocks = 6
	MaxReasonLen        = 64
	maxSummaryMembers   = 256
	delinquencyNotify   = "notify"
	delinquencySuspend  = "suspend"
	delinquencyClose    = "close"
)

// Contract is the canonical contract document. Field order here is the
// canonical key order; the encoding sorts keys regardless.
type Contract struct {
	Arrangement   Arrangement `json:"arrangement"`
	ChannelID     string      `json:"channel_id"`
	EffectiveFrom string      `json:"effective_from"`
	Enforcement   Enforcement `json:"enforcement"`
	ExpiresAt     string      `json:"expires_at"`
	Parties       Parties     `json:"parties"`
	Pricing       Pricing     `json:"pricing"`
	Segments      []Segment   `json:"segments"`
	Settlement    Settlement  `json:"settlement"`
	Version       uint64      `json:"version"`
}

// Arrangement declares who meters and pays for what (pay-per-flow
// docs/arrangements.md), plus the PoC's subjects.
type Arrangement struct {
	BilledDirections  []string `json:"billed_directions"`
	Discipline        string   `json:"discipline"`
	LeafSchema        string   `json:"leaf_schema"`
	MeteredDirections []string `json:"metered_directions"`
	Mode              string   `json:"mode"`
	// Subjects are the meter subjects the channel pays for: consumer ids
	// (usage-v1), publisher identity keys (gateway-v1) or link ids (flow5-v1).
	// PoC addition (design 3.2).
	Subjects []string `json:"subjects"`
}

// Parties are the payer and the payee.
type Parties struct {
	Payee Party `json:"payee"`
	Payer Party `json:"payer"`
}

// Party is one side of the contract: its identity key and role. DESIGN's
// payee operator_output (design 3.12 R10) is not a contract v3 key: design
// decision F9 has close pay the payee's derived "<channel_id> close" key, so a
// v3 contract carrying operator_output on either party is refused as an
// unknown key (retiredKey names it).
type Party struct {
	IdentityKey string `json:"identity_key"`
	Role        string `json:"role"`
}

// Pricing pins the rate schedule by hash. The summary is informative (DESIGN:
// "The summary field is informative; the hash is normative") and is carried
// as an opaque canonical object.
type Pricing struct {
	MinimumSettlementSat uint64          `json:"minimum_settlement_sat"`
	RateScheduleRef      string          `json:"rate_schedule_ref"`
	RateScheduleSummary  json.RawMessage `json:"rate_schedule_summary,omitempty"`
	Rounding             string          `json:"rounding"`
}

// Settlement holds the period and trigger terms. interval_sec is the period
// (design 3.2).
type Settlement struct {
	AmountThresholdSat        uint64 `json:"amount_threshold_sat"`
	ConfirmationDepth         uint64 `json:"confirmation_depth"`
	IntervalJitterPct         uint64 `json:"interval_jitter_pct"`
	IntervalSec               uint64 `json:"interval_sec"`
	LookaheadPeriods          uint64 `json:"lookahead_periods"`
	MaxUnsettledPeriods       uint64 `json:"max_unsettled_periods"`
	PrepayCapSat              uint64 `json:"prepay_cap_sat"`
	ReconciliationToleranceBp uint64 `json:"reconciliation_tolerance_bp"`
	UnitsThreshold            uint64 `json:"units_threshold"`
}

// Enforcement holds the lapse and delinquency terms. StaleWindows is a
// version 4 key, required there (1 to MaxStaleWindows) and absent from a
// version 3 document, which holds for one window (StaleWindowsOf).
// SettleBlocks is a version 4 key, optional (1 to MaxSettleBlocks, default
// DefaultSettleBlocks, SettleBlocksOf): under net-settle, the blocks past a
// period's end its payment's proof may take before the payee throttles.
type Enforcement struct {
	DelinquencyAction string `json:"delinquency_action"`
	DisputeWindowSec  uint64 `json:"dispute_window_sec"`
	LapseAction       string `json:"lapse_action"`
	SettleBlocks      uint64 `json:"settle_blocks,omitempty"`
	StaleWindows      uint64 `json:"stale_windows,omitempty"`
}

// Segment is a forward-only price change: from EffectiveFrom, usage rates
// under RateScheduleRef (DESIGN "segments implement renegotiation").
type Segment struct {
	EffectiveFrom   string `json:"effective_from"`
	RateScheduleRef string `json:"rate_schedule_ref"`
}

// Validation errors.
var (
	ErrVersion = errors.New("contract: unsupported version")
	ErrInvalid = errors.New("contract: invalid")
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// Decode parses and validates a canonical contract. Unknown keys, a
// non-canonical encoding, or any term outside its rules is refused.
func Decode(b []byte) (*Contract, error) {
	var c Contract
	if err := canon.Unmarshal(b, Limits, &c); err != nil {
		return nil, retiredKey(b, Limits, err)
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// retiredKeys are keys contract version 2 had and version 3 does not, with
// why. They are refused like any unknown key (canon.ErrRoundTrip);
// retiredKey only names them in the error.
var retiredKeys = map[string]string{
	"operator_output": "removed from contract v3 (design decision F9: close pays the payee's derived \"<channel_id> close\" key)",
}

// retiredKey adds to err, a refusal of doc, the path and reason of a
// retired key doc carries under parties (at the root, or under one of
// wrappers: "contract" in a proposal, "counter" in a reject). It runs only
// on a refused document, which already passed canon's bounded parse.
func retiredKey(doc []byte, lim canon.Limits, err error, wrappers ...string) error {
	if !errors.Is(err, canon.ErrRoundTrip) {
		return err
	}
	v, perr := canon.ParseLoose(doc, lim)
	if perr != nil {
		return err
	}
	prefix := ""
	for _, w := range wrappers {
		if inner, ok := v.Get(w); ok {
			v, prefix = inner, w+"."
			break
		}
	}
	parties, ok := v.Get("parties")
	if !ok {
		return err
	}
	for _, side := range []string{"payee", "payer"} {
		p, ok := parties.Get(side)
		if !ok {
			continue
		}
		for key, why := range retiredKeys {
			if _, ok := p.Get(key); ok {
				return fmt.Errorf("%w: %sparties.%s.%s is %s", err, prefix, side, key, why)
			}
		}
	}
	return err
}

// Encode validates c and returns its canonical bytes.
func (c *Contract) Encode() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	b, err := canon.Marshal(c)
	if err != nil {
		return nil, err
	}
	if len(b) > Limits.MaxBytes {
		return nil, invalid("encoding is %d bytes, above the %d bound", len(b), Limits.MaxBytes)
	}
	return b, nil
}

// Hash is SHA-256 of the canonical bytes: the contract_hash every commitment
// and every MCH payload carries.
func (c *Contract) Hash() ([32]byte, error) {
	b, err := c.Encode()
	if err != nil {
		return [32]byte{}, err
	}
	return canon.Hash(b), nil
}

// HashHex is Hash in lowercase hex.
func (c *Contract) HashHex() (string, error) {
	h, err := c.Hash()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h[:]), nil
}

// Channel returns the parsed channel id.
func (c *Contract) Channel() (keys.ChannelID, error) { return keys.ParseChannelID(c.ChannelID) }

// PayerKey returns the payer's identity key through the strict gate.
func (c *Contract) PayerKey() (*ec.PublicKey, error) {
	return keys.ParsePubKeyHex(c.Parties.Payer.IdentityKey)
}

// PayeeKey returns the payee's identity key through the strict gate.
func (c *Contract) PayeeKey() (*ec.PublicKey, error) {
	return keys.ParsePubKeyHex(c.Parties.Payee.IdentityKey)
}

// Period returns interval_sec as a duration.
func (c *Contract) Period() time.Duration {
	return time.Duration(c.Settlement.IntervalSec) * time.Second
}

// Start returns effective_from.
func (c *Contract) Start() time.Time { t, _ := canon.ParseTime(c.EffectiveFrom); return t }

// End returns expires_at.
func (c *Contract) End() time.Time { t, _ := canon.ParseTime(c.ExpiresAt); return t }

// ActiveSegment returns the rate schedule reference in force at t and the
// time it took effect: pricing.rate_schedule_ref from effective_from, then
// each segment from its own effective_from. Callers pass a validated
// contract.
func (c *Contract) ActiveSegment(t time.Time) (ref string, from time.Time, index int) {
	ref, from, index = c.Pricing.RateScheduleRef, c.Start(), 0
	for i, s := range c.Segments {
		st, _ := canon.ParseTime(s.EffectiveFrom)
		if st.After(t) {
			break
		}
		ref, from, index = s.RateScheduleRef, st, i+1
	}
	return ref, from, index
}

// NetSettle reports whether c settles by net settlement (version 4,
// discipline net-settle) rather than on its own channel.
func (c *Contract) NetSettle() bool {
	return c != nil && c.Arrangement.Discipline == DisciplineNetSettle
}

// StaleWindowsOf is the credit windows a gate holds a stale control input
// before it throttles: enforcement.stale_windows in version 4, one in
// version 3 (and for a reader that does not know the term).
func StaleWindowsOf(c *Contract) uint64 {
	if c == nil || c.Enforcement.StaleWindows == 0 {
		return 1
	}
	return c.Enforcement.StaleWindows
}

// SettleBlocksOf is enforcement.settle_blocks, or DefaultSettleBlocks when
// the term is absent.
func SettleBlocksOf(c *Contract) uint64 {
	if c == nil || c.Enforcement.SettleBlocks == 0 {
		return DefaultSettleBlocks
	}
	return c.Enforcement.SettleBlocks
}

// Validate checks every term against design 3.2 and the rules above.
func (c *Contract) Validate() error {
	if c.Version != Version3 && c.Version != Version4 {
		return fmt.Errorf("%w: %d (bflow accepts %d and %d)", ErrVersion, c.Version, Version3, Version4)
	}
	switch {
	case c.Version == Version3 && c.Enforcement.StaleWindows != 0:
		return invalid("enforcement.stale_windows is not a version 3 key")
	case c.Version == Version4 && (c.Enforcement.StaleWindows < 1 || c.Enforcement.StaleWindows > MaxStaleWindows):
		return invalid("enforcement.stale_windows %d outside [1, %d] (required in version 4)", c.Enforcement.StaleWindows, MaxStaleWindows)
	case c.Version == Version3 && c.Enforcement.SettleBlocks != 0:
		return invalid("enforcement.settle_blocks is not a version 3 key")
	case c.Enforcement.SettleBlocks > MaxSettleBlocks:
		return invalid("enforcement.settle_blocks %d outside [1, %d]", c.Enforcement.SettleBlocks, MaxSettleBlocks)
	}
	if _, err := keys.ParseChannelID(c.ChannelID); err != nil {
		return invalid("channel_id: %v", err)
	}
	if err := c.Arrangement.validate(); err != nil {
		return err
	}
	if c.Arrangement.Discipline == DisciplineNetSettle {
		// Net settlement nets two half-channels between two sovereign
		// stations (DESIGN "Net settlement (sovereign)"); a bound channel
		// has one paying side and nothing to net.
		switch {
		case c.Version < Version4:
			return invalid("arrangement.discipline %q needs contract version %d", DisciplineNetSettle, Version4)
		case c.Arrangement.Mode != ModeSovereign:
			return invalid("arrangement.discipline %q needs mode %q", DisciplineNetSettle, ModeSovereign)
		}
	}
	if err := c.Parties.validate(); err != nil {
		return err
	}
	if err := c.Pricing.validate(); err != nil {
		return err
	}
	if err := c.Settlement.validate(); err != nil {
		return err
	}
	if err := c.Enforcement.validate(); err != nil {
		return err
	}
	from, err := canon.ParseTime(c.EffectiveFrom)
	if err != nil {
		return invalid("effective_from: %v", err)
	}
	to, err := canon.ParseTime(c.ExpiresAt)
	if err != nil {
		return invalid("expires_at: %v", err)
	}
	if !from.Before(to) {
		return invalid("expires_at is not after effective_from")
	}
	return c.validateSegments(from, to)
}

func (c *Contract) validateSegments(from, to time.Time) error {
	if c.Segments == nil {
		return invalid("segments must be an array")
	}
	if len(c.Segments) > MaxSegments {
		return invalid("%d segments, at most %d", len(c.Segments), MaxSegments)
	}
	period := int64(c.Settlement.IntervalSec)
	prev := from
	for i, s := range c.Segments {
		t, err := canon.ParseTime(s.EffectiveFrom)
		if err != nil {
			return invalid("segments[%d].effective_from: %v", i, err)
		}
		if !t.After(prev) {
			return invalid("segments[%d] does not start after the previous segment", i)
		}
		if !t.Before(to) {
			return invalid("segments[%d] starts at or after expires_at", i)
		}
		if (t.Unix()-from.Unix())%period != 0 {
			return invalid("segments[%d] is not on a period boundary", i)
		}
		if err := canon.ValidHex(s.RateScheduleRef, 32); err != nil {
			return invalid("segments[%d].rate_schedule_ref: %v", i, err)
		}
		prev = t
	}
	return nil
}

// ascendingSubset checks xs is non-empty, strictly ascending and drawn from
// allowed. Strict order gives every set one encoding.
func ascendingSubset(field string, xs []string, allowed map[string]bool) error {
	if len(xs) == 0 {
		return invalid("%s is empty", field)
	}
	for i, x := range xs {
		if !allowed[x] {
			return invalid("%s: %q is not allowed", field, x)
		}
		if i > 0 && xs[i-1] >= x {
			return invalid("%s is not strictly ascending", field)
		}
	}
	return nil
}

func (a *Arrangement) validate() error {
	switch a.Mode {
	case ModeBound, ModeSovereign:
	default:
		return invalid("arrangement.mode %q", a.Mode)
	}
	if a.Discipline != DisciplinePrepay && a.Discipline != DisciplineNetSettle {
		return invalid("arrangement.discipline %q (%q or %q)", a.Discipline, DisciplinePrepay, DisciplineNetSettle)
	}
	dirs := map[string]bool{DirEgress: true, DirIngress: true}
	if err := ascendingSubset("arrangement.metered_directions", a.MeteredDirections, dirs); err != nil {
		return err
	}
	metered := map[string]bool{}
	for _, d := range a.MeteredDirections {
		metered[d] = true
	}
	if err := ascendingSubset("arrangement.billed_directions", a.BilledDirections, metered); err != nil {
		return err
	}
	switch a.LeafSchema {
	case SchemaUsageV1, SchemaFlow5V1, SchemaBgwV1:
	default:
		return invalid("arrangement.leaf_schema %q", a.LeafSchema)
	}
	if len(a.Subjects) == 0 || len(a.Subjects) > MaxSubjects {
		return invalid("arrangement.subjects: %d, want 1 to %d", len(a.Subjects), MaxSubjects)
	}
	for i, s := range a.Subjects {
		if i > 0 && a.Subjects[i-1] >= s {
			return invalid("arrangement.subjects is not strictly ascending")
		}
		if err := validSubject(a.LeafSchema, s); err != nil {
			return invalid("arrangement.subjects[%d]: %v", i, err)
		}
	}
	return nil
}

// validSubject: 1 to MaxSubjectLen bytes of printable ASCII without spaces
// (a subject appears inside leaf keys and key-bearing labels); a gateway-v1
// subject is a publisher identity key and passes the strict gate.
func validSubject(schema, s string) error {
	if len(s) == 0 || len(s) > MaxSubjectLen {
		return fmt.Errorf("length %d, want 1 to %d", len(s), MaxSubjectLen)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return fmt.Errorf("byte 0x%02x at %d is not printable ASCII", s[i], i)
		}
	}
	if schema == SchemaBgwV1 {
		if _, err := keys.ParsePubKeyHex(s); err != nil {
			return err
		}
	}
	return nil
}

// validToken: 1 to max bytes of [a-z0-9_-], starting with a letter.
func validToken(s string, max int) bool {
	if len(s) == 0 || len(s) > max || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func (p *Parties) validate() error {
	payer, err := keys.ParsePubKeyHex(p.Payer.IdentityKey)
	if err != nil {
		return invalid("parties.payer.identity_key: %v", err)
	}
	payee, err := keys.ParsePubKeyHex(p.Payee.IdentityKey)
	if err != nil {
		return invalid("parties.payee.identity_key: %v", err)
	}
	if payer.IsEqual(payee) {
		return invalid("payer and payee identity keys are the same")
	}
	if !validToken(p.Payer.Role, MaxRoleLen) || !validToken(p.Payee.Role, MaxRoleLen) {
		return invalid("parties role is not a token")
	}
	return nil
}

func (p *Pricing) validate() error {
	if err := canon.ValidHex(p.RateScheduleRef, 32); err != nil {
		return invalid("pricing.rate_schedule_ref: %v", err)
	}
	if p.Rounding != RoundingCeil {
		return invalid("pricing.rounding %q (only %q)", p.Rounding, RoundingCeil)
	}
	if p.MinimumSettlementSat > MaxMoneySat {
		return invalid("pricing.minimum_settlement_sat above the money supply")
	}
	if len(p.RateScheduleSummary) > 0 {
		v, err := canon.ParseLoose(p.RateScheduleSummary, canon.Limits{MaxBytes: 8 << 10, MaxDepth: 4, MaxMembers: maxSummaryMembers})
		if err != nil {
			return invalid("pricing.rate_schedule_summary: %v", err)
		}
		if v.Kind != canon.Object {
			return invalid("pricing.rate_schedule_summary is not an object")
		}
	}
	return nil
}

func (s *Settlement) validate() error {
	switch {
	case s.IntervalSec < 1 || s.IntervalSec > MaxIntervalSec:
		return invalid("settlement.interval_sec %d outside [1, %d]", s.IntervalSec, MaxIntervalSec)
	case s.IntervalJitterPct > MaxJitterPct:
		return invalid("settlement.interval_jitter_pct above %d", MaxJitterPct)
	case s.LookaheadPeriods > MaxPeriods:
		return invalid("settlement.lookahead_periods above %d", MaxPeriods)
	case s.MaxUnsettledPeriods < 1 || s.MaxUnsettledPeriods > MaxPeriods:
		return invalid("settlement.max_unsettled_periods outside [1, %d]", MaxPeriods)
	case s.ConfirmationDepth < 1 || s.ConfirmationDepth > MaxConfirmation:
		return invalid("settlement.confirmation_depth outside [1, %d]", MaxConfirmation)
	case s.ReconciliationToleranceBp > MaxToleranceBp:
		return invalid("settlement.reconciliation_tolerance_bp above %d", MaxToleranceBp)
	case s.PrepayCapSat < 1 || s.PrepayCapSat > MaxMoneySat:
		return invalid("settlement.prepay_cap_sat outside [1, %d]", uint64(MaxMoneySat))
	case s.AmountThresholdSat > MaxMoneySat:
		return invalid("settlement.amount_threshold_sat above the money supply")
	}
	return nil
}

func (e *Enforcement) validate() error {
	switch e.LapseAction {
	case LapseThrottle, LapseDrop:
	default:
		return invalid("enforcement.lapse_action %q", e.LapseAction)
	}
	switch e.DelinquencyAction {
	case delinquencyNotify, delinquencySuspend, delinquencyClose:
	default:
		return invalid("enforcement.delinquency_action %q", e.DelinquencyAction)
	}
	if e.DisputeWindowSec > MaxDisputeWindow {
		return invalid("enforcement.dispute_window_sec above %d", MaxDisputeWindow)
	}
	return nil
}

// validReason: a refusal reason code, [a-z0-9_-], 1 to MaxReasonLen bytes,
// starting with a letter.
func validReason(s string) bool { return validToken(s, MaxReasonLen) }
