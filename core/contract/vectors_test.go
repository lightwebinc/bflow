package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"
)

// The BRC-287 contract vectors (testdata/vectors, copied unchanged from the
// specification's vectors): every accepted contract decodes, encodes back to
// the same bytes and hashes as given; every refused one is refused, for the
// kind of reason the vector names.
type contractVectors struct {
	AgreementDocuments []struct {
		Kind  string `json:"kind"`
		Bytes string `json:"bytes"`
		Ref   string `json:"ref"`
	} `json:"agreement_documents"`
	Accepted []struct {
		Name         string `json:"name"`
		Contract     string `json:"contract"`
		ContractHash string `json:"contract_hash"`
	} `json:"accepted"`
	Refused []struct {
		Name      string `json:"name"`
		Contract  string `json:"contract"`
		RefusedAs string `json:"refused_as"`
	} `json:"refused"`
}

func loadVectors(t *testing.T, name string) contractVectors {
	t.Helper()
	b, err := os.ReadFile("../../testdata/vectors/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var v contractVectors
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Accepted) == 0 || len(v.Refused) == 0 {
		t.Fatalf("%s: no vectors", name)
	}
	return v
}

func TestContractVectors(t *testing.T) {
	for _, tc := range []struct {
		file     string
		version  uint64
		accepted int
		refused  int
	}{
		{"d-contract-v4.json", Version4, 3, 11},
		{"d-contract-v5.json", Version5, 4, 26},
	} {
		v := loadVectors(t, tc.file)
		if len(v.Accepted) != tc.accepted || len(v.Refused) != tc.refused {
			t.Fatalf("%s: %d accepted, %d refused; want %d and %d", tc.file, len(v.Accepted), len(v.Refused), tc.accepted, tc.refused)
		}
		refs := map[string]string{}
		for _, d := range v.AgreementDocuments {
			raw, err := hex.DecodeString(d.Bytes)
			if err != nil {
				t.Fatal(err)
			}
			if h := sha256.Sum256(raw); hex.EncodeToString(h[:]) != d.Ref {
				t.Errorf("%s: agreement document %s: ref does not match its bytes", tc.file, d.Kind)
			}
			refs[d.Kind] = d.Ref
		}
		for _, a := range v.Accepted {
			c, err := Decode([]byte(a.Contract))
			if err != nil {
				t.Errorf("%s: %s: refused: %v", tc.file, a.Name, err)
				continue
			}
			if c.Version != tc.version {
				t.Errorf("%s: %s: version %d", tc.file, a.Name, c.Version)
			}
			b, err := c.Encode()
			if err != nil || string(b) != a.Contract {
				t.Errorf("%s: %s: does not encode back to its bytes (%v)", tc.file, a.Name, err)
			}
			if h, err := c.HashHex(); err != nil || h != a.ContractHash {
				t.Errorf("%s: %s: hash %s, want %s (%v)", tc.file, a.Name, h, a.ContractHash, err)
			}
			for _, term := range TermsOf(c) {
				if refs[term.Kind] != term.Ref {
					t.Errorf("%s: %s: terms %s names %s, not the vector's document", tc.file, a.Name, term.Kind, term.Ref)
				}
			}
			if _, ok := PartyLimitsOf(c); ok != (c.Version == Version5) {
				t.Errorf("%s: %s: party limits in the contract: %v", tc.file, a.Name, ok)
			}
		}
		for _, r := range v.Refused {
			_, err := Decode([]byte(r.Contract))
			if err == nil {
				t.Errorf("%s: %s: accepted, want refused as %s", tc.file, r.Name, r.RefusedAs)
				continue
			}
			// A term refused by its rules is ErrVersion or ErrInvalid; a
			// document that is not canonical, or carries a key no version
			// defines, is refused by the canonical parser before that.
			byRules := errors.Is(err, ErrVersion) || errors.Is(err, ErrInvalid)
			switch r.RefusedAs {
			case "canonical", "unknown key":
				if byRules {
					t.Errorf("%s: %s: refused by the contract's rules (%v), want by the parser", tc.file, r.Name, err)
				}
			case "version", "terms", "field":
				// Refused by the rules, or by the parser: a zero limit
				// (omitted when encoded), a member a terms entry does not
				// have and a string where an integer belongs do not round
				// trip through the contract's type.
			default:
				t.Errorf("%s: %s: unknown refusal kind %q", tc.file, r.Name, r.RefusedAs)
			}
		}
	}
}

// TestVersion5Terms: version 5 keys are refused in versions 3 and 4, and
// required in version 5.
func TestVersion5Terms(t *testing.T) {
	c := exampleContract()
	c.Version = Version5
	c.Enforcement.StaleWindows = 1
	if _, err := c.Encode(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("version 5 without terms or limits: %v", err)
	}
	SetDefaultPartyLimits(c)
	if _, err := c.Encode(); err != nil {
		t.Fatalf("version 5 with the recommended limits: %v", err)
	}
	if l, ok := PartyLimitsOf(c); !ok || l.ReanchorCapBp != 1_000 || l.MinRefundBlocks != 6 || l.HeaderStaleSec != 10_800 {
		t.Fatalf("limits %+v", l)
	}
	c.Version = Version4
	if _, err := c.Encode(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("version 4 with version 5 keys: %v", err)
	}
}
