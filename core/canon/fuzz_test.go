package canon

import (
	"bytes"
	"os"
	"testing"
)

func addSeeds(f *testing.F) {
	for _, s := range []string{
		`{}`, `[]`, `0`, `-0`, `"x"`, `{"b":1,"a":[true,false,null]}`, `{ "a" : "é\n" }`,
		`[1.5]`, `{"a":1,"a":2}`, `"😀"`, `18446744073709551616`, `[[[[[[[[[]]]]]]]]]`,
	} {
		f.Add([]byte(s))
	}
	if raw, err := os.ReadFile("../../testdata/canon/vectors.json"); err == nil {
		f.Add(raw)
	}
}

// FuzzCanonicalize proves parse-then-canonicalise is idempotent: whatever
// Canonicalize accepts, its output parses strictly, re-encodes to itself, and
// canonicalises to itself.
func FuzzCanonicalize(f *testing.F) {
	addSeeds(f)
	f.Fuzz(func(t *testing.T, in []byte) {
		c, err := Canonicalize(in, DefaultLimits)
		if err != nil {
			return
		}
		v, err := Parse(c, DefaultLimits)
		if err != nil {
			t.Fatalf("canonical output %q refused by strict Parse: %v", c, err)
		}
		if !bytes.Equal(Encode(v), c) {
			t.Fatalf("Encode(Parse(c)) != c for %q", c)
		}
		c2, err := Canonicalize(c, DefaultLimits)
		if err != nil || !bytes.Equal(c2, c) {
			t.Fatalf("not idempotent: %q -> %q (%v)", c, c2, err)
		}
	})
}

// FuzzParse proves the strict parser accepts only canonical bytes: anything
// it accepts is its own canonical encoding.
func FuzzParse(f *testing.F) {
	addSeeds(f)
	f.Fuzz(func(t *testing.T, in []byte) {
		v, err := Parse(in, DefaultLimits)
		if err != nil {
			return
		}
		if !bytes.Equal(Encode(v), in) {
			t.Fatalf("strict Parse accepted non-canonical %q", in)
		}
	})
}
