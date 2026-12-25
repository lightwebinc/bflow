package canon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

type vector struct {
	Name   string `json:"name"`
	In     string `json:"in"`
	InHex  string `json:"in_hex"`
	Out    string `json:"out"`
	OutHex string `json:"out_hex"`
	Err    string `json:"err"`
}

type vectorFile struct {
	Canonicalize []vector `json:"canonicalize"`
	Refuse       []vector `json:"refuse"`
}

func loadVectors(t *testing.T) vectorFile {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/canon/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var f vectorFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Canonicalize) == 0 || len(f.Refuse) == 0 {
		t.Fatal("empty vector file")
	}
	return f
}

func bytesOf(t *testing.T, s, h string) []byte {
	t.Helper()
	if h != "" {
		b, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	return []byte(s)
}

var errNames = map[string]error{
	"syntax":        ErrSyntax,
	"not_canonical": ErrNotCanonical,
	"duplicate":     ErrDuplicateKey,
	"float":         ErrFloat,
	"range":         ErrRange,
	"utf8":          ErrUTF8,
	"too_deep":      ErrTooDeep,
	"too_many":      ErrTooMany,
	"too_large":     ErrTooLarge,
}

func TestGoldenCanonicalize(t *testing.T) {
	for _, v := range loadVectors(t).Canonicalize {
		t.Run(v.Name, func(t *testing.T) {
			in, want := bytesOf(t, v.In, v.InHex), bytesOf(t, v.Out, v.OutHex)
			got, err := Canonicalize(in, DefaultLimits)
			if err != nil {
				t.Fatalf("Canonicalize: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got %q, want %q", got, want)
			}
			if _, err := Parse(want, DefaultLimits); err != nil {
				t.Fatalf("strict Parse of the canonical form: %v", err)
			}
		})
	}
}

func TestGoldenRefuse(t *testing.T) {
	for _, v := range loadVectors(t).Refuse {
		t.Run(v.Name, func(t *testing.T) {
			want, ok := errNames[v.Err]
			if !ok {
				t.Fatalf("unknown error name %q", v.Err)
			}
			_, err := Parse(bytesOf(t, v.In, v.InHex), DefaultLimits)
			if !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
}

func TestLimits(t *testing.T) {
	lim := Limits{MaxBytes: 10, MaxDepth: 2, MaxMembers: 3}
	if _, err := Parse([]byte(`"0123456789"`), lim); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("byte bound: %v", err)
	}
	if _, err := Parse([]byte(`[1,2,3]`), lim); err != nil {
		t.Fatalf("three members within bound: %v", err)
	}
	if _, err := Parse([]byte(`[1,2,3,4]`), lim); !errors.Is(err, ErrTooMany) {
		t.Fatalf("member bound: %v", err)
	}
	if _, err := Parse([]byte(`{"a":[1]}`), lim); err != nil {
		t.Fatalf("depth two: %v", err)
	}
	if _, err := Parse([]byte(`[[[]]]`), lim); !errors.Is(err, ErrTooDeep) {
		t.Fatalf("depth bound: %v", err)
	}
	if _, err := Parse([]byte(`1`), Limits{}); !errors.Is(err, ErrLimits) {
		t.Fatalf("zero limits: %v", err)
	}
	// Members count across the whole document, not per container.
	if _, err := Parse([]byte(`[[1,2],[3]]`), Limits{MaxBytes: 100, MaxDepth: 3, MaxMembers: 4}); !errors.Is(err, ErrTooMany) {
		t.Fatalf("total member bound: %v", err)
	}
}

type doc struct {
	Name  string   `json:"name"`
	Count uint64   `json:"count"`
	Tags  []string `json:"tags"`
	Note  string   `json:"note,omitempty"`
}

func TestMarshalUnmarshal(t *testing.T) {
	in := doc{Name: "a<b>&c\n", Count: 18446744073709551615, Tags: []string{"z", "a"}}
	b, err := Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	want := "{\"count\":18446744073709551615,\"name\":\"a<b>&c\\u000a\",\"tags\":[\"z\",\"a\"]}"
	if string(b) != want {
		t.Fatalf("Marshal: got %s want %s", b, want)
	}
	var out doc
	if err := Unmarshal(b, DefaultLimits, &out); err != nil {
		t.Fatal(err)
	}
	if out.Name != in.Name || out.Count != in.Count || len(out.Tags) != 2 {
		t.Fatalf("round trip: %+v", out)
	}
	refuse := map[string]string{
		"unknown key":             `{"count":1,"extra":1,"name":"x","tags":[]}`,
		"key differing in case":   `{"Count":1,"name":"x","tags":[]}`,
		"omitempty field written": `{"count":1,"name":"x","note":"","tags":[]}`,
		"missing field":           `{"count":1,"tags":[]}`,
	}
	for name, s := range refuse {
		var d doc
		if err := Unmarshal([]byte(s), DefaultLimits, &d); !errors.Is(err, ErrRoundTrip) {
			t.Errorf("%s: got %v, want ErrRoundTrip", name, err)
		}
	}
	var d doc
	if err := Unmarshal([]byte(`{"count":-1,"name":"x","tags":[]}`), DefaultLimits, &d); !errors.Is(err, ErrRoundTrip) {
		t.Errorf("negative into uint64: %v", err)
	}
	if err := Unmarshal([]byte(`{"name":"x", "count":1,"tags":[]}`), DefaultLimits, &d); !errors.Is(err, ErrNotCanonical) {
		t.Errorf("non-canonical input: %v", err)
	}
	if _, err := Marshal(struct{ F float64 }{1.5}); !errors.Is(err, ErrFloat) {
		t.Errorf("float field: %v", err)
	}
}

func TestValueAccessors(t *testing.T) {
	v, err := Parse([]byte(`{"a":-5,"b":18446744073709551615}`), DefaultLimits)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := v.Get("a")
	if n, err := a.Int64(); err != nil || n != -5 {
		t.Fatalf("Int64: %d %v", n, err)
	}
	if _, err := a.Uint64(); err == nil {
		t.Fatal("Uint64 of a negative")
	}
	b, _ := v.Get("b")
	if n, err := b.Uint64(); err != nil || n != 18446744073709551615 {
		t.Fatalf("Uint64: %d %v", n, err)
	}
	if _, err := b.Int64(); err == nil {
		t.Fatal("Int64 above int64")
	}
	if _, ok := v.Get("c"); ok {
		t.Fatal("Get of an absent key")
	}
}

func TestHex(t *testing.T) {
	if err := ValidHex("00ff", 2); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"00FF", "0x00", "0g", "abc"} {
		if err := ValidHex(s, -1); err == nil {
			t.Errorf("ValidHex(%q) accepted", s)
		}
	}
	if err := ValidHex("00", 2); err == nil {
		t.Error("wrong length accepted")
	}
	if b, err := DecodeHex("0a0b", 2); err != nil || len(b) != 2 {
		t.Fatal(err)
	}
}

func TestTime(t *testing.T) {
	got, err := ParseTime("2026-09-28T12:00:00Z")
	if err != nil || !got.Equal(time.Date(2026, 9, 28, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("%v %v", got, err)
	}
	for _, s := range []string{
		"2026-09-28T12:00:00+00:00", "2026-09-28T12:00:00.5Z", "2026-09-28 12:00:00Z",
		"2026-09-28t12:00:00z", "2026-02-30T00:00:00Z", "2026-09-28T24:00:00Z", "2026-9-28T12:00:00Z",
	} {
		if _, err := ParseTime(s); err == nil {
			t.Errorf("ParseTime(%q) accepted", s)
		}
	}
	if s := FormatTime(time.Date(2026, 9, 28, 12, 0, 0, 999, time.FixedZone("x", 3600))); s != "2026-09-28T11:00:00Z" {
		t.Fatal(s)
	}
}

func TestDomainHash(t *testing.T) {
	a := DomainHash("channel-lane-v1", []byte("{}"))
	b := Hash([]byte("channel-lane-v1{}"))
	if a != b {
		t.Fatal("DomainHash is not SHA-256(domain || doc)")
	}
	if HashHex([]byte("")) != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Fatal("HashHex")
	}
}

func TestLargeFlatDocumentLinear(t *testing.T) {
	// 2,048 members parse within DefaultLimits-sized bounds.
	var sb strings.Builder
	sb.WriteByte('[')
	for i := 0; i < 2048; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("1")
	}
	sb.WriteByte(']')
	if _, err := Parse([]byte(sb.String()), DefaultLimits); err != nil {
		t.Fatal(err)
	}
}
