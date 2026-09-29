// Package canon is bflow's canonical JSON: the encoding every hashed or
// signed document uses (contract, rate schedule, usage summary, leaves, lane
// envelopes, descriptors). pay-per-flow DESIGN "Contract" gives the rules;
// bflow design 3.1 makes them exact:
//
//   - UTF-8, no BOM;
//   - object keys sorted by byte order at every level, no duplicate keys;
//   - no insignificant whitespace, no trailing commas;
//   - numbers are base-10 integers: an optional minus sign on negative values
//     only, no leading zeros, no fraction, no exponent, no negative zero, and
//     within [-2^63, 2^64-1];
//   - strings escape only `"`, `\` and the controls below 0x20, the controls
//     as `\u00xx` with lowercase hex; nothing else is escaped;
//   - hex payloads are lowercase without `0x` (ValidHex), timestamps are
//     RFC 3339 UTC with `Z` and whole seconds (ParseTime).
//
// Parse is a parse guard: it bounds the document's bytes before it reads
// anything, and its depth and member count before it allocates each level,
// refuses floats, duplicate keys and invalid UTF-8, and refuses any input that
// is not already canonical (it re-encodes and compares). Unmarshal adds a
// typed round trip: the bytes must equal the canonical encoding of the Go
// value they decode into, which refuses unknown keys, keys that differ only
// in case, and any field the type would not write back.
package canon

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"
	"unicode/utf8"
)

// Limits bounds a document before and while it is parsed.
type Limits struct {
	// MaxBytes bounds the whole document; checked before anything is read.
	MaxBytes int
	// MaxDepth bounds container nesting; the top-level value is depth 1.
	MaxDepth int
	// MaxMembers bounds the total number of object members and array
	// elements across the whole document.
	MaxMembers int
}

// DefaultDepth is design 3.1's depth bound.
const DefaultDepth = 8

// DefaultLimits suits small documents (a contract, a rate schedule, a
// descriptor). Each document type sets its own bound.
var DefaultLimits = Limits{MaxBytes: 64 << 10, MaxDepth: DefaultDepth, MaxMembers: 4096}

// Errors a caller may test for with errors.Is.
var (
	ErrTooLarge     = errors.New("canon: document exceeds its byte bound")
	ErrTooDeep      = errors.New("canon: document exceeds its depth bound")
	ErrTooMany      = errors.New("canon: document exceeds its member bound")
	ErrSyntax       = errors.New("canon: malformed JSON")
	ErrFloat        = errors.New("canon: number is not an integer")
	ErrRange        = errors.New("canon: integer out of range")
	ErrDuplicateKey = errors.New("canon: duplicate object key")
	ErrUTF8         = errors.New("canon: invalid UTF-8")
	ErrNotCanonical = errors.New("canon: document is not in canonical form")
	ErrRoundTrip    = errors.New("canon: document does not round-trip through its type (unknown or non-canonical field)")
	ErrLimits       = errors.New("canon: invalid limits")
)

// Kind is a JSON value's type.
type Kind uint8

// The JSON kinds.
const (
	Null Kind = iota
	Bool
	Number
	String
	Array
	Object
)

// Value is a parsed JSON value. Numbers keep their canonical decimal text in
// Text; strings keep their decoded text in Text.
type Value struct {
	Kind    Kind
	Bool    bool
	Text    string
	Elems   []Value
	Members []Member
}

// Member is one object member.
type Member struct {
	Key   string
	Value Value
}

// Get returns the member named key of an object.
func (v Value) Get(key string) (Value, bool) {
	if v.Kind != Object {
		return Value{}, false
	}
	for _, m := range v.Members {
		if m.Key == key {
			return m.Value, true
		}
	}
	return Value{}, false
}

// Uint64 returns a non-negative integer's value.
func (v Value) Uint64() (uint64, error) {
	if v.Kind != Number {
		return 0, fmt.Errorf("canon: %w: not a number", ErrSyntax)
	}
	n, err := strconv.ParseUint(v.Text, 10, 64)
	if err != nil {
		return 0, ErrRange
	}
	return n, nil
}

// Int64 returns an integer's value.
func (v Value) Int64() (int64, error) {
	if v.Kind != Number {
		return 0, fmt.Errorf("canon: %w: not a number", ErrSyntax)
	}
	n, err := strconv.ParseInt(v.Text, 10, 64)
	if err != nil {
		return 0, ErrRange
	}
	return n, nil
}

func (l Limits) check() error {
	if l.MaxBytes <= 0 || l.MaxDepth <= 0 || l.MaxMembers < 0 {
		return ErrLimits
	}
	return nil
}

// Parse parses a document that must already be canonical under lim.
func Parse(data []byte, lim Limits) (Value, error) {
	v, err := ParseLoose(data, lim)
	if err != nil {
		return Value{}, err
	}
	if !bytes.Equal(Encode(v), data) {
		return Value{}, ErrNotCanonical
	}
	return v, nil
}

// ParseLoose parses any JSON text within lim, whatever its whitespace, key
// order or escapes, but still refuses floats, out-of-range integers,
// duplicate keys, invalid UTF-8 and lone surrogate escapes. Encode of its
// result is the document's canonical form.
func ParseLoose(data []byte, lim Limits) (Value, error) {
	if err := lim.check(); err != nil {
		return Value{}, err
	}
	if len(data) > lim.MaxBytes {
		return Value{}, ErrTooLarge
	}
	if !utf8.Valid(data) {
		return Value{}, ErrUTF8
	}
	p := parser{data: data, lim: lim}
	p.skipSpace()
	v, err := p.value(1)
	if err != nil {
		return Value{}, err
	}
	p.skipSpace()
	if p.pos != len(p.data) {
		return Value{}, fmt.Errorf("%w: trailing bytes at offset %d", ErrSyntax, p.pos)
	}
	return v, nil
}

// Canonicalize returns the canonical form of any JSON text ParseLoose
// accepts. It is idempotent: Canonicalize of its output is the output.
func Canonicalize(data []byte, lim Limits) ([]byte, error) {
	v, err := ParseLoose(data, lim)
	if err != nil {
		return nil, err
	}
	return Encode(v), nil
}

// marshalLimits bounds the intermediate parse inside Marshal. Its input is
// produced by this process, not a peer, so only depth stays tight.
var marshalLimits = Limits{MaxBytes: 1 << 30, MaxDepth: DefaultDepth, MaxMembers: 1 << 24}

// Marshal encodes a Go value canonically. The value goes through
// encoding/json first, so json struct tags apply; a non-integral float, a
// NaN or an integer outside the canonical range is refused. bflow types carry
// no float fields at all: encoding/json writes an integral float as an
// integer, which this cannot see.
func Marshal(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("canon: %w", err)
	}
	return Canonicalize(raw, marshalLimits)
}

// Unmarshal decodes a canonical document into v and proves the round trip:
// the bytes must be canonical under lim, and the canonical encoding of the
// decoded v must equal them byte for byte.
func Unmarshal(data []byte, lim Limits, v any) error {
	if _, err := Parse(data, lim); err != nil {
		return err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("%w: %v", ErrRoundTrip, err)
	}
	again, err := Marshal(v)
	if err != nil {
		return err
	}
	if !bytes.Equal(again, data) {
		return ErrRoundTrip
	}
	return nil
}

// Encode writes v canonically. Object members are written in byte order of
// their keys whatever order v holds them in.
func Encode(v Value) []byte {
	var b bytes.Buffer
	encode(&b, v)
	return b.Bytes()
}

func encode(b *bytes.Buffer, v Value) {
	switch v.Kind {
	case Null:
		b.WriteString("null")
	case Bool:
		if v.Bool {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case Number:
		b.WriteString(v.Text)
	case String:
		encodeString(b, v.Text)
	case Array:
		b.WriteByte('[')
		for i, e := range v.Elems {
			if i > 0 {
				b.WriteByte(',')
			}
			encode(b, e)
		}
		b.WriteByte(']')
	case Object:
		ms := v.Members
		if !sort.SliceIsSorted(ms, func(i, j int) bool { return ms[i].Key < ms[j].Key }) {
			ms = append([]Member(nil), ms...)
			sort.Slice(ms, func(i, j int) bool { return ms[i].Key < ms[j].Key })
		}
		b.WriteByte('{')
		for i, m := range ms {
			if i > 0 {
				b.WriteByte(',')
			}
			encodeString(b, m.Key)
			b.WriteByte(':')
			encode(b, m.Value)
		}
		b.WriteByte('}')
	}
}

const hexDigits = "0123456789abcdef"

func encodeString(b *bytes.Buffer, s string) {
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case c < 0x20:
			b.WriteString(`\u00`)
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0xf])
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
}

// Hash is SHA-256 of a canonical document.
func Hash(doc []byte) [32]byte { return sha256.Sum256(doc) }

// HashHex is Hash as lowercase hex.
func HashHex(doc []byte) string {
	h := Hash(doc)
	return hex.EncodeToString(h[:])
}

// DomainHash is SHA-256(domain || doc): the digest a signature covers.
func DomainHash(domain string, doc []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write(doc)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// ValidHex checks s is lowercase hex without 0x encoding exactly n bytes, or
// any whole number of bytes when n is negative.
func ValidHex(s string, n int) error {
	if n >= 0 && len(s) != 2*n {
		return fmt.Errorf("canon: hex length %d, want %d", len(s), 2*n)
	}
	if len(s)%2 != 0 {
		return errors.New("canon: odd hex length")
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return fmt.Errorf("canon: hex is not lowercase hex at offset %d", i)
		}
	}
	return nil
}

// DecodeHex decodes lowercase hex of exactly n bytes (any length when n is
// negative), checking the form before it allocates.
func DecodeHex(s string, n int) ([]byte, error) {
	if err := ValidHex(s, n); err != nil {
		return nil, err
	}
	return hex.DecodeString(s)
}

// TimeLayout is the one timestamp form: RFC 3339, UTC, Z, whole seconds.
const TimeLayout = "2006-01-02T15:04:05Z"

// ParseTime reads a canonical timestamp and refuses any other spelling.
func ParseTime(s string) (time.Time, error) {
	if len(s) != len(TimeLayout) {
		return time.Time{}, fmt.Errorf("canon: timestamp %q is not RFC 3339 UTC with whole seconds", s)
	}
	t, err := time.Parse(TimeLayout, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("canon: timestamp %q: %w", s, err)
	}
	if t.Format(TimeLayout) != s {
		return time.Time{}, fmt.Errorf("canon: timestamp %q is not canonical", s)
	}
	return t, nil
}

// FormatTime writes t canonically (UTC, whole seconds, truncating).
func FormatTime(t time.Time) string { return t.UTC().Truncate(time.Second).Format(TimeLayout) }
