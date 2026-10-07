package canon

import (
	"fmt"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

type parser struct {
	data    []byte
	pos     int
	lim     Limits
	members int
}

func (p *parser) skipSpace() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *parser) errf(format string, args ...any) error {
	return fmt.Errorf("%w at offset %d: %s", ErrSyntax, p.pos, fmt.Sprintf(format, args...))
}

// member counts one more object member or array element against the bound,
// before the caller allocates room for it.
func (p *parser) member() error {
	p.members++
	if p.members > p.lim.MaxMembers {
		return ErrTooMany
	}
	return nil
}

func (p *parser) value(depth int) (Value, error) {
	if p.pos >= len(p.data) {
		return Value{}, p.errf("unexpected end")
	}
	switch c := p.data[p.pos]; {
	case c == '{':
		if depth > p.lim.MaxDepth {
			return Value{}, ErrTooDeep
		}
		return p.object(depth)
	case c == '[':
		if depth > p.lim.MaxDepth {
			return Value{}, ErrTooDeep
		}
		return p.array(depth)
	case c == '"':
		s, err := p.str()
		if err != nil {
			return Value{}, err
		}
		return Value{Kind: String, Text: s}, nil
	case c == '-' || c >= '0' && c <= '9':
		return p.number()
	case c == 't':
		return p.literal("true", Value{Kind: Bool, Bool: true})
	case c == 'f':
		return p.literal("false", Value{Kind: Bool})
	case c == 'n':
		return p.literal("null", Value{Kind: Null})
	default:
		return Value{}, p.errf("unexpected byte 0x%02x", c)
	}
}

func (p *parser) literal(word string, v Value) (Value, error) {
	if !strings.HasPrefix(string(p.data[p.pos:min(len(p.data), p.pos+len(word))]), word) {
		return Value{}, p.errf("bad literal")
	}
	p.pos += len(word)
	return v, nil
}

func (p *parser) object(depth int) (Value, error) {
	p.pos++ // '{'
	v := Value{Kind: Object}
	seen := map[string]struct{}{}
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == '}' {
		p.pos++
		return v, nil
	}
	for {
		p.skipSpace()
		if p.pos >= len(p.data) || p.data[p.pos] != '"' {
			return Value{}, p.errf("want object key")
		}
		key, err := p.str()
		if err != nil {
			return Value{}, err
		}
		if _, dup := seen[key]; dup {
			return Value{}, fmt.Errorf("%w: %q", ErrDuplicateKey, key)
		}
		p.skipSpace()
		if p.pos >= len(p.data) || p.data[p.pos] != ':' {
			return Value{}, p.errf("want ':'")
		}
		p.pos++
		p.skipSpace()
		if err := p.member(); err != nil {
			return Value{}, err
		}
		elem, err := p.value(depth + 1)
		if err != nil {
			return Value{}, err
		}
		seen[key] = struct{}{}
		v.Members = append(v.Members, Member{Key: key, Value: elem})
		p.skipSpace()
		if p.pos >= len(p.data) {
			return Value{}, p.errf("unterminated object")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
		case '}':
			p.pos++
			return v, nil
		default:
			return Value{}, p.errf("want ',' or '}'")
		}
	}
}

func (p *parser) array(depth int) (Value, error) {
	p.pos++ // '['
	v := Value{Kind: Array}
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == ']' {
		p.pos++
		return v, nil
	}
	for {
		p.skipSpace()
		if err := p.member(); err != nil {
			return Value{}, err
		}
		elem, err := p.value(depth + 1)
		if err != nil {
			return Value{}, err
		}
		v.Elems = append(v.Elems, elem)
		p.skipSpace()
		if p.pos >= len(p.data) {
			return Value{}, p.errf("unterminated array")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
		case ']':
			p.pos++
			return v, nil
		default:
			return Value{}, p.errf("want ',' or ']'")
		}
	}
}

// maxDigits bounds a number's digits before it is range-checked: 2^64-1 has
// 20 digits.
const maxDigits = 20

// number reads an integer and keeps its canonical text. A fraction or an
// exponent is ErrFloat; a leading zero or a "+" is malformed JSON. "-0" is
// kept as "0", so Canonicalize normalizes it and Parse, which compares the
// re-encoding with its input, refuses it.
func (p *parser) number() (Value, error) {
	start := p.pos
	neg := false
	if p.data[p.pos] == '-' {
		neg = true
		p.pos++
	}
	digitsStart := p.pos
	for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
		p.pos++
		if p.pos-digitsStart > maxDigits+1 {
			return Value{}, ErrRange
		}
	}
	digits := string(p.data[digitsStart:p.pos])
	if digits == "" {
		return Value{}, p.errf("want digits")
	}
	if p.pos < len(p.data) {
		switch p.data[p.pos] {
		case '.', 'e', 'E':
			return Value{}, ErrFloat
		}
	}
	if len(digits) > 1 && digits[0] == '0' {
		return Value{}, p.errf("leading zero in %q", string(p.data[start:p.pos]))
	}
	// Canonical text: strip a negative zero's sign.
	if digits == "0" {
		return Value{Kind: Number, Text: "0"}, nil
	}
	if !inRange(neg, digits) {
		return Value{}, ErrRange
	}
	if neg {
		return Value{Kind: Number, Text: "-" + digits}, nil
	}
	return Value{Kind: Number, Text: digits}, nil
}

// inRange reports whether the integer fits [-2^63, 2^64-1]. digits has no
// leading zero.
func inRange(neg bool, digits string) bool {
	limit := "18446744073709551615" // 2^64-1
	if neg {
		limit = "9223372036854775808" // 2^63
	}
	if len(digits) != len(limit) {
		return len(digits) < len(limit)
	}
	return digits <= limit
}

// str reads a string with full JSON escapes. Invalid UTF-8 was refused for
// the whole document before parsing began; an escaped lone surrogate is
// refused here.
func (p *parser) str() (string, error) {
	p.pos++ // opening quote
	start := p.pos
	// Fast path: no escapes.
	for p.pos < len(p.data) {
		c := p.data[p.pos]
		if c == '"' {
			s := string(p.data[start:p.pos])
			p.pos++
			return s, nil
		}
		if c == '\\' {
			break
		}
		if c < 0x20 {
			return "", p.errf("raw control byte in string")
		}
		p.pos++
	}
	var b strings.Builder
	b.Write(p.data[start:p.pos])
	for {
		if p.pos >= len(p.data) {
			return "", p.errf("unterminated string")
		}
		c := p.data[p.pos]
		switch {
		case c == '"':
			p.pos++
			return b.String(), nil
		case c < 0x20:
			return "", p.errf("raw control byte in string")
		case c != '\\':
			b.WriteByte(c)
			p.pos++
			continue
		}
		p.pos++ // backslash
		if p.pos >= len(p.data) {
			return "", p.errf("unterminated escape")
		}
		e := p.data[p.pos]
		p.pos++
		switch e {
		case '"', '\\', '/':
			b.WriteByte(e)
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'u':
			r, err := p.hex4()
			if err != nil {
				return "", err
			}
			if utf16.IsSurrogate(r) {
				if r >= 0xdc00 {
					return "", p.errf("lone low surrogate")
				}
				if p.pos+1 >= len(p.data) || p.data[p.pos] != '\\' || p.data[p.pos+1] != 'u' {
					return "", p.errf("lone high surrogate")
				}
				p.pos += 2
				r2, err := p.hex4()
				if err != nil {
					return "", err
				}
				r = utf16.DecodeRune(r, r2)
				if r == utf8.RuneError {
					return "", p.errf("bad surrogate pair")
				}
			}
			b.WriteRune(r)
		default:
			return "", p.errf("bad escape \\%c", e)
		}
	}
}

func (p *parser) hex4() (rune, error) {
	if p.pos+4 > len(p.data) {
		return 0, p.errf("short \\u escape")
	}
	var r rune
	for i := 0; i < 4; i++ {
		c := p.data[p.pos+i]
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			d = c - 'A' + 10
		default:
			return 0, p.errf("bad hex in \\u escape")
		}
		r = r<<4 | rune(d)
	}
	p.pos += 4
	return r, nil
}
