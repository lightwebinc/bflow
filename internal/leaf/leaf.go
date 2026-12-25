// Package leaf is bflow's usage leaves: the canonical-JSON records hashed
// into a period's Merkle tree (pay-per-flow docs/metering.md "Leaf schemas",
// bflow design 3.5), the tree itself, and single-leaf disclosure proofs.
//
// Three schemas are built, each pinned by id in the contract's
// arrangement.leaf_schema:
//
//   - usage-v1 (bound mode, consumer delivery), key (consumer_id, edge_id,
//     class, direction);
//   - flow5-v1 (sovereign mode, station-to-station 5-tuple flows), key
//     (link, src, dst, sport, dport, proto);
//   - gateway-v1 (bgateway forwarding, R1.4), key (publisher, topic, dst_class,
//     policy).
//
// Every numeric unit field f is paired with f_cumulative, the channel-local
// cumulative through the period's end (design 3.5; DESIGN's usage-v1 already
// has bytes_cumulative, the PoC extends the pattern to every unit field so
// reconciliation runs on cumulatives). A new field is a new schema id: the
// decoder refuses unknown keys, so an adapter upgrade never changes the
// schema a channel settles under.
//
// The leaf key is the canonical JSON of the key fields only; every key
// includes the leaf's subject, so a channel with several subjects never
// produces duplicate keys. The leaf hash is SHA-256 of the leaf's canonical
// bytes.
package leaf

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/bits"
	"net/netip"
	"unicode/utf8"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
)

// Schema ids (DESIGN's; none has been published, so the PoC additions are
// part of v1 at first publish, design section 10 item 8).
const (
	SchemaUsageV1 = contract.SchemaUsageV1
	SchemaFlow5V1 = contract.SchemaFlow5V1
	SchemaBgwV1   = contract.SchemaBgwV1
)

// Directions, relative to the payee.
const (
	DirEgress  = contract.DirEgress
	DirIngress = contract.DirIngress
)

// usage-v1 aggregate classes (design 3.5). ClassAll is one leaf per
// (consumer_id, edge_id, direction) carrying the aggregate; it is the
// reconciliation anchor and never a priced dimension. ClassUnattributed is
// derived after reconciliation and never sent by a meter.
const (
	ClassAll          = "all"
	ClassUnattributed = "unattributed"
)

// Unit field names.
const (
	FieldBytes   = "bytes"
	FieldPackets = "packets"
	FieldTxs     = "txs"
	FieldBatches = "batches"
)

// gateway-v1 coarse destination classes, from bgateway cmd/bgw-router/metrics.go
// coarseNames. A batch whose packet 0 does not parse as an inner IP packet is
// class "unparsed".
var coarseClasses = map[string]bool{
	"ipv6_multicast": true, "ipv6_unicast": true,
	"ipv4_multicast": true, "ipv4_unicast": true,
	"unparsed": true,
}

// Bounds. PoC bounds, not frozen.
const (
	// MaxLeafBytes bounds one leaf document; checked before it is parsed.
	MaxLeafBytes = 2048
	// MaxIDLen bounds consumer, edge and link ids (contract.MaxSubjectLen).
	MaxIDLen = contract.MaxSubjectLen
	// MaxClassLen bounds a usage-v1 class string.
	MaxClassLen = 32
	// MaxTopicLen bounds a gateway-v1 topic (bgateway: 1 to 64 bytes).
	MaxTopicLen = 64
	// MaxDstClassLen bounds a gateway-v1 dst_class (a prefix's text).
	MaxDstClassLen = 64
)

// Limits bounds a leaf document before and while it is parsed: leaves are
// flat objects of at most 17 members.
var Limits = canon.Limits{MaxBytes: MaxLeafBytes, MaxDepth: 2, MaxMembers: 32}

// Errors a caller may test for with errors.Is.
var (
	ErrSchema  = errors.New("leaf: schema id is not the pinned schema")
	ErrInvalid = errors.New("leaf: invalid leaf")
	ErrUnits   = errors.New("leaf: invalid units")
)

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// Unit is one numeric unit field: the period delta and the channel-local
// cumulative through the period's end.
type Unit struct {
	Name  string
	Delta uint64
	Cum   uint64
}

// Dim is one rating dimension's cumulative contribution from a leaf: a
// dimension is "<direction>.<field>" or "<direction>.<field>.<class>"
// (design 3.2). Summaries sum these over leaves; rates price them.
type Dim struct {
	Name string
	Cum  uint64
}

// Leaf is one usage leaf of a built schema. The set is sealed: only this
// package's types implement it.
type Leaf interface {
	// Schema is the leaf's schema id.
	Schema() string
	// Subject is the contract subject the leaf belongs to (design 3.2):
	// the consumer id, the link id or the publisher key.
	Subject() string
	// Direction is the metered direction whose tree holds the leaf.
	Direction() string
	// Key is the canonical JSON of the leaf's key fields.
	Key() []byte
	// Period is the leaf's period bounds; empty for flow5-v1, which carries
	// first_seen and last_seen instead (the summary binds the period).
	Period() (start, end string)
	// Units are the unit fields in a fixed per-schema order.
	Units() []Unit
	// Dims are the rating dimensions the leaf contributes to.
	Dims() []Dim
	// Primary is the direction's primary unit (design 3.5, DESIGN's
	// per-direction units): ok is false for a leaf that does not count
	// towards the direction's units (usage-v1 classes other than "all").
	Primary() (delta, cum uint64, ok bool)
	// Encode is the leaf's canonical bytes.
	Encode() []byte
	// Validate checks every field.
	Validate() error
	// With returns a copy carrying the given period bounds and units, in
	// Units' order, merged with other's non-key fields (other may be nil).
	// Reconciliation uses it to build the settled leaf both parties agree.
	With(other Leaf, start, end string, units []Unit) (Leaf, error)
}

// Hash is SHA-256 of the leaf's canonical bytes.
func Hash(l Leaf) [32]byte { return sha256.Sum256(l.Encode()) }

// KeyHash is SHA-256 of the leaf key: the tree's sort order.
func KeyHash(l Leaf) [32]byte { return sha256.Sum256(l.Key()) }

// Decode parses a leaf that must be canonical JSON of the pinned schema. The
// byte bound is checked before anything is read.
func Decode(data []byte, schema string) (Leaf, error) {
	l, err := DecodeAny(data)
	if err != nil {
		return nil, err
	}
	if l.Schema() != schema {
		return nil, fmt.Errorf("%w: %q, pinned %q", ErrSchema, l.Schema(), schema)
	}
	return l, nil
}

// DecodeAny parses a leaf of any built schema.
func DecodeAny(data []byte) (Leaf, error) {
	if len(data) > MaxLeafBytes {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", canon.ErrTooLarge, len(data), MaxLeafBytes)
	}
	v, err := canon.Parse(data, Limits)
	if err != nil {
		return nil, err
	}
	if v.Kind != canon.Object {
		return nil, invalid("not an object")
	}
	sv, ok := v.Get("schema")
	if !ok || sv.Kind != canon.String {
		return nil, invalid("no schema id")
	}
	var l Leaf
	switch sv.Text {
	case SchemaUsageV1:
		var u UsageV1
		if err := canon.Unmarshal(data, Limits, &u); err != nil {
			return nil, err
		}
		l = u
	case SchemaFlow5V1:
		var f Flow5V1
		if err := canon.Unmarshal(data, Limits, &f); err != nil {
			return nil, err
		}
		l = f
	case SchemaBgwV1:
		var b BgwV1
		if err := canon.Unmarshal(data, Limits, &b); err != nil {
			return nil, err
		}
		l = b
	default:
		return nil, fmt.Errorf("%w: unknown schema %q", ErrSchema, sv.Text)
	}
	if err := l.Validate(); err != nil {
		return nil, err
	}
	return l, nil
}

// ValidID is the rule for consumer, edge and link ids: 1 to MaxIDLen bytes of
// printable ASCII without spaces, the contract's subject rule.
func ValidID(s string) error {
	if len(s) == 0 || len(s) > MaxIDLen {
		return fmt.Errorf("length %d, want 1 to %d", len(s), MaxIDLen)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return fmt.Errorf("byte 0x%02x at %d is not printable ASCII", s[i], i)
		}
	}
	return nil
}

// ValidClass is the rule for a usage-v1 class: 1 to MaxClassLen bytes of
// [a-z0-9_-], starting with a letter. The listener's class strings (tx,
// block, subtree, beef, header) pass verbatim (design 3.5).
func ValidClass(s string) error {
	if len(s) == 0 || len(s) > MaxClassLen || s[0] < 'a' || s[0] > 'z' {
		return fmt.Errorf("class %q is not 1 to %d bytes starting with a-z", s, MaxClassLen)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return fmt.Errorf("class %q has byte 0x%02x", s, c)
		}
	}
	return nil
}

// ValidTopic is the rule for a gateway-v1 topic: 1 to MaxTopicLen bytes of UTF-8
// with no control characters (a topic reaches logs and terminals).
func ValidTopic(s string) error {
	if len(s) == 0 || len(s) > MaxTopicLen {
		return fmt.Errorf("topic length %d, want 1 to %d", len(s), MaxTopicLen)
	}
	if !utf8.ValidString(s) {
		return errors.New("topic is not UTF-8")
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) {
			return fmt.Errorf("topic has control character U+%04X", r)
		}
	}
	return nil
}

// ValidDstClass is the rule for a gateway-v1 dst_class: one of the router's five
// coarse classes, or a policy prefix in its canonical text (masked, as
// netip.Prefix.String writes it; bgateway newDstClasses).
func ValidDstClass(s string) error {
	if coarseClasses[s] {
		return nil
	}
	if len(s) == 0 || len(s) > MaxDstClassLen {
		return fmt.Errorf("dst_class length %d", len(s))
	}
	p, err := netip.ParsePrefix(s)
	if err != nil {
		return fmt.Errorf("dst_class %q is neither a coarse class nor a prefix", s)
	}
	if p != p.Masked() || p.String() != s {
		return fmt.Errorf("dst_class %q is not a canonical masked prefix", s)
	}
	return nil
}

// ValidAddr is the rule for a flow5-v1 address: RFC 5952 text of an IPv6
// address, IPv4 written v4-mapped, no zone.
func ValidAddr(s string) error {
	if len(s) == 0 || len(s) > 64 {
		return fmt.Errorf("address length %d", len(s))
	}
	a, err := netip.ParseAddr(s)
	if err != nil {
		return fmt.Errorf("address %q: %v", s, err)
	}
	if !a.Is6() || a.Zone() != "" {
		return fmt.Errorf("address %q is not IPv6 (IPv4 is written v4-mapped)", s)
	}
	if a.String() != s {
		return fmt.Errorf("address %q is not RFC 5952 canonical (%s)", s, a.String())
	}
	return nil
}

func validPeriod(start, end string) error {
	s, err := canon.ParseTime(start)
	if err != nil {
		return invalid("period_start: %v", err)
	}
	e, err := canon.ParseTime(end)
	if err != nil {
		return invalid("period_end: %v", err)
	}
	if !s.Before(e) {
		return invalid("period_end is not after period_start")
	}
	return nil
}

func validUnits(us []Unit) error {
	for _, u := range us {
		if u.Delta > u.Cum {
			return fmt.Errorf("%w: %s delta %d above its cumulative %d", ErrUnits, u.Name, u.Delta, u.Cum)
		}
	}
	return nil
}

// checkUnits matches units to want's names, in order.
func checkUnits(want []Unit, got []Unit) error {
	if len(got) != len(want) {
		return fmt.Errorf("%w: %d units, want %d", ErrUnits, len(got), len(want))
	}
	for i := range want {
		if got[i].Name != want[i].Name {
			return fmt.Errorf("%w: unit %d is %q, want %q", ErrUnits, i, got[i].Name, want[i].Name)
		}
	}
	return validUnits(got)
}

func mustMarshal(v any) []byte {
	b, err := canon.Marshal(v)
	if err != nil {
		// Only strings and unsigned integers: canonical encoding cannot fail.
		panic("leaf: " + err.Error())
	}
	return b
}

// UsageV1 is a usage-v1 leaf (DESIGN, bound mode; design 3.5).
type UsageV1 struct {
	Bytes             uint64 `json:"bytes"`
	BytesCumulative   uint64 `json:"bytes_cumulative"`
	Class             string `json:"class"`
	ConsumerID        string `json:"consumer_id"`
	Dir               string `json:"direction"`
	EdgeID            string `json:"edge_id"`
	Packets           uint64 `json:"packets"`
	PacketsCumulative uint64 `json:"packets_cumulative"`
	PeriodEnd         string `json:"period_end"`
	PeriodStart       string `json:"period_start"`
	SchemaID          string `json:"schema"`
	Txs               uint64 `json:"txs"`
	TxsCumulative     uint64 `json:"txs_cumulative"`
}

// Schema implements Leaf.
func (u UsageV1) Schema() string { return SchemaUsageV1 }

// Subject implements Leaf: the consumer id.
func (u UsageV1) Subject() string { return u.ConsumerID }

// Direction implements Leaf.
func (u UsageV1) Direction() string { return u.Dir }

// Key implements Leaf: (class, consumer_id, direction, edge_id).
func (u UsageV1) Key() []byte {
	return mustMarshal(struct {
		Class      string `json:"class"`
		ConsumerID string `json:"consumer_id"`
		Direction  string `json:"direction"`
		EdgeID     string `json:"edge_id"`
	}{u.Class, u.ConsumerID, u.Dir, u.EdgeID})
}

// Period implements Leaf.
func (u UsageV1) Period() (string, string) { return u.PeriodStart, u.PeriodEnd }

// Units implements Leaf: bytes, packets, txs.
func (u UsageV1) Units() []Unit {
	return []Unit{
		{FieldBytes, u.Bytes, u.BytesCumulative},
		{FieldPackets, u.Packets, u.PacketsCumulative},
		{FieldTxs, u.Txs, u.TxsCumulative},
	}
}

// Dims implements Leaf. Class "all" contributes "<dir>.<field>", every other
// class (including "unattributed") "<dir>.<field>.<class>". The rates decoder
// refuses a schedule pricing both levels of one field, so the aggregate and
// its classes are never both billed.
func (u UsageV1) Dims() []Dim {
	us := u.Units()
	out := make([]Dim, len(us))
	for i, x := range us {
		name := u.Dir + "." + x.Name
		if u.Class != ClassAll {
			name += "." + u.Class
		}
		out[i] = Dim{name, x.Cum}
	}
	return out
}

// Primary implements Leaf: bytes of the "all" leaf, the aggregate both
// sides can produce (design 3.5).
func (u UsageV1) Primary() (uint64, uint64, bool) {
	return u.Bytes, u.BytesCumulative, u.Class == ClassAll
}

// Encode implements Leaf.
func (u UsageV1) Encode() []byte { return mustMarshal(u) }

// Validate implements Leaf.
func (u UsageV1) Validate() error {
	if u.SchemaID != SchemaUsageV1 {
		return fmt.Errorf("%w: %q", ErrSchema, u.SchemaID)
	}
	if err := ValidID(u.ConsumerID); err != nil {
		return invalid("consumer_id: %v", err)
	}
	if err := ValidID(u.EdgeID); err != nil {
		return invalid("edge_id: %v", err)
	}
	if err := ValidClass(u.Class); err != nil {
		return invalid("%v", err)
	}
	switch u.Dir {
	case DirEgress:
	case DirIngress:
		// The listener splits only egress by class (design 3.5).
		if u.Class != ClassAll {
			return invalid("ingress class %q, ingress has only %q", u.Class, ClassAll)
		}
	default:
		return invalid("direction %q", u.Dir)
	}
	if err := validPeriod(u.PeriodStart, u.PeriodEnd); err != nil {
		return err
	}
	return validUnits(u.Units())
}

// With implements Leaf.
func (u UsageV1) With(_ Leaf, start, end string, units []Unit) (Leaf, error) {
	if err := checkUnits(u.Units(), units); err != nil {
		return nil, err
	}
	n := u
	n.PeriodStart, n.PeriodEnd = start, end
	n.Bytes, n.BytesCumulative = units[0].Delta, units[0].Cum
	n.Packets, n.PacketsCumulative = units[1].Delta, units[1].Cum
	n.Txs, n.TxsCumulative = units[2].Delta, units[2].Cum
	return n, n.Validate()
}

// Flow5V1 is a flow5-v1 leaf (DESIGN, sovereign mode; design 3.5): DESIGN's
// fields plus link (the subject) and the _cumulative pairs.
//
// PoC reading: a flow5-v1 leaf has no direction field (one leaf carries both
// a-to-b and b-to-a), so every flow5-v1 leaf sits in the "egress" tree: the
// carriage the payee provides on the link, both ways of each flow. Its
// dimensions are egress.bytes (bytes_ab + bytes_ba) and egress.packets.
// first_seen and last_seen are unix seconds.
type Flow5V1 struct {
	BytesAB             uint64 `json:"bytes_ab"`
	BytesABCumulative   uint64 `json:"bytes_ab_cumulative"`
	BytesBA             uint64 `json:"bytes_ba"`
	BytesBACumulative   uint64 `json:"bytes_ba_cumulative"`
	Dport               uint16 `json:"dport"`
	Dst                 string `json:"dst"`
	FirstSeen           uint64 `json:"first_seen"`
	LastSeen            uint64 `json:"last_seen"`
	Link                string `json:"link"`
	PacketsAB           uint64 `json:"packets_ab"`
	PacketsABCumulative uint64 `json:"packets_ab_cumulative"`
	PacketsBA           uint64 `json:"packets_ba"`
	PacketsBACumulative uint64 `json:"packets_ba_cumulative"`
	Proto               uint8  `json:"proto"`
	SchemaID            string `json:"schema"`
	Sport               uint16 `json:"sport"`
	Src                 string `json:"src"`
}

// Schema implements Leaf.
func (f Flow5V1) Schema() string { return SchemaFlow5V1 }

// Subject implements Leaf: the link id.
func (f Flow5V1) Subject() string { return f.Link }

// Direction implements Leaf: always egress (see the type comment).
func (f Flow5V1) Direction() string { return DirEgress }

// Key implements Leaf: (dport, dst, link, proto, sport, src).
func (f Flow5V1) Key() []byte {
	return mustMarshal(struct {
		Dport uint16 `json:"dport"`
		Dst   string `json:"dst"`
		Link  string `json:"link"`
		Proto uint8  `json:"proto"`
		Sport uint16 `json:"sport"`
		Src   string `json:"src"`
	}{f.Dport, f.Dst, f.Link, f.Proto, f.Sport, f.Src})
}

// Period implements Leaf: flow5-v1 carries no period.
func (f Flow5V1) Period() (string, string) { return "", "" }

// Units implements Leaf: bytes_ab, bytes_ba, packets_ab, packets_ba.
func (f Flow5V1) Units() []Unit {
	return []Unit{
		{"bytes_ab", f.BytesAB, f.BytesABCumulative},
		{"bytes_ba", f.BytesBA, f.BytesBACumulative},
		{"packets_ab", f.PacketsAB, f.PacketsABCumulative},
		{"packets_ba", f.PacketsBA, f.PacketsBACumulative},
	}
}

// Dims implements Leaf. Validate refuses a leaf whose sums overflow.
func (f Flow5V1) Dims() []Dim {
	return []Dim{
		{DirEgress + "." + FieldBytes, f.BytesABCumulative + f.BytesBACumulative},
		{DirEgress + "." + FieldPackets, f.PacketsABCumulative + f.PacketsBACumulative},
	}
}

// Primary implements Leaf: bytes both ways.
func (f Flow5V1) Primary() (uint64, uint64, bool) {
	return f.BytesAB + f.BytesBA, f.BytesABCumulative + f.BytesBACumulative, true
}

// Encode implements Leaf.
func (f Flow5V1) Encode() []byte { return mustMarshal(f) }

// Validate implements Leaf.
func (f Flow5V1) Validate() error {
	if f.SchemaID != SchemaFlow5V1 {
		return fmt.Errorf("%w: %q", ErrSchema, f.SchemaID)
	}
	if err := ValidID(f.Link); err != nil {
		return invalid("link: %v", err)
	}
	if err := ValidAddr(f.Src); err != nil {
		return invalid("src: %v", err)
	}
	if err := ValidAddr(f.Dst); err != nil {
		return invalid("dst: %v", err)
	}
	if f.FirstSeen > f.LastSeen {
		return invalid("first_seen after last_seen")
	}
	for _, p := range [][2]uint64{
		{f.BytesABCumulative, f.BytesBACumulative},
		{f.PacketsABCumulative, f.PacketsBACumulative},
	} {
		if _, c := bits.Add64(p[0], p[1], 0); c != 0 {
			return fmt.Errorf("%w: a-to-b plus b-to-a overflows", ErrUnits)
		}
	}
	return validUnits(f.Units())
}

// With implements Leaf. first_seen and last_seen merge with other's as the
// earlier and the later, so both parties build the same bytes.
func (f Flow5V1) With(other Leaf, _, _ string, units []Unit) (Leaf, error) {
	if err := checkUnits(f.Units(), units); err != nil {
		return nil, err
	}
	n := f
	if o, ok := other.(Flow5V1); ok {
		n.FirstSeen = min(n.FirstSeen, o.FirstSeen)
		n.LastSeen = max(n.LastSeen, o.LastSeen)
	}
	n.BytesAB, n.BytesABCumulative = units[0].Delta, units[0].Cum
	n.BytesBA, n.BytesBACumulative = units[1].Delta, units[1].Cum
	n.PacketsAB, n.PacketsABCumulative = units[2].Delta, units[2].Cum
	n.PacketsBA, n.PacketsBACumulative = units[3].Delta, units[3].Cum
	return n, n.Validate()
}

// BgwV1 is a gateway-v1 leaf (new, bgateway R1.4; design 3.5). Every gateway-v1 leaf
// is egress: router to downstream.
type BgwV1 struct {
	Batches           uint64 `json:"batches"`
	BatchesCumulative uint64 `json:"batches_cumulative"`
	Bytes             uint64 `json:"bytes"`
	BytesCumulative   uint64 `json:"bytes_cumulative"`
	DstClass          string `json:"dst_class"`
	Packets           uint64 `json:"packets"`
	PacketsCumulative uint64 `json:"packets_cumulative"`
	PeriodEnd         string `json:"period_end"`
	PeriodStart       string `json:"period_start"`
	Policy            string `json:"policy"`
	Publisher         string `json:"publisher"`
	SchemaID          string `json:"schema"`
	Topic             string `json:"topic"`
}

// Schema implements Leaf.
func (b BgwV1) Schema() string { return SchemaBgwV1 }

// Subject implements Leaf: the publisher key.
func (b BgwV1) Subject() string { return b.Publisher }

// Direction implements Leaf: always egress.
func (b BgwV1) Direction() string { return DirEgress }

// Key implements Leaf: (dst_class, policy, publisher, topic).
func (b BgwV1) Key() []byte {
	return mustMarshal(struct {
		DstClass  string `json:"dst_class"`
		Policy    string `json:"policy"`
		Publisher string `json:"publisher"`
		Topic     string `json:"topic"`
	}{b.DstClass, b.Policy, b.Publisher, b.Topic})
}

// Period implements Leaf.
func (b BgwV1) Period() (string, string) { return b.PeriodStart, b.PeriodEnd }

// Units implements Leaf: batches, bytes, packets.
func (b BgwV1) Units() []Unit {
	return []Unit{
		{FieldBatches, b.Batches, b.BatchesCumulative},
		{FieldBytes, b.Bytes, b.BytesCumulative},
		{FieldPackets, b.Packets, b.PacketsCumulative},
	}
}

// Dims implements Leaf: egress.batches, egress.bytes, egress.packets (the
// dimensions are aggregate; per-topic pricing is lever 8.8).
func (b BgwV1) Dims() []Dim {
	us := b.Units()
	out := make([]Dim, len(us))
	for i, x := range us {
		out[i] = Dim{DirEgress + "." + x.Name, x.Cum}
	}
	return out
}

// Primary implements Leaf: inner bytes forwarded.
func (b BgwV1) Primary() (uint64, uint64, bool) { return b.Bytes, b.BytesCumulative, true }

// Encode implements Leaf.
func (b BgwV1) Encode() []byte { return mustMarshal(b) }

// Validate implements Leaf. The publisher key passes the strict gate
// (design 3.13).
func (b BgwV1) Validate() error {
	if b.SchemaID != SchemaBgwV1 {
		return fmt.Errorf("%w: %q", ErrSchema, b.SchemaID)
	}
	if _, err := keys.ParsePubKeyHex(b.Publisher); err != nil {
		return invalid("publisher: %v", err)
	}
	if err := ValidTopic(b.Topic); err != nil {
		return invalid("%v", err)
	}
	if err := ValidDstClass(b.DstClass); err != nil {
		return invalid("%v", err)
	}
	if err := canon.ValidHex(b.Policy, 32); err != nil {
		return invalid("policy: %v", err)
	}
	if err := validPeriod(b.PeriodStart, b.PeriodEnd); err != nil {
		return err
	}
	return validUnits(b.Units())
}

// With implements Leaf.
func (b BgwV1) With(_ Leaf, start, end string, units []Unit) (Leaf, error) {
	if err := checkUnits(b.Units(), units); err != nil {
		return nil, err
	}
	n := b
	n.PeriodStart, n.PeriodEnd = start, end
	n.Batches, n.BatchesCumulative = units[0].Delta, units[0].Cum
	n.Bytes, n.BytesCumulative = units[1].Delta, units[1].Cum
	n.Packets, n.PacketsCumulative = units[2].Delta, units[2].Cum
	return n, n.Validate()
}
