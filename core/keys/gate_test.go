package keys

import (
	"errors"
	"math/big"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
)

var fieldP, _ = new(big.Int).SetString("fffffffffffffffffffffffffffffffffffffffffffffffffffffffefffffc2f", 16)

func be32(x *big.Int) []byte {
	b := make([]byte, 32)
	x.FillBytes(b)
	return b
}

// smallX finds the smallest x >= 1 that is (valid == true) or is not (valid
// == false) the x coordinate of a curve point. Any x below 2^32+977 has x+p
// below 2^256, so it also yields a 32-byte x >= p.
func smallX(t *testing.T, valid bool) *big.Int {
	t.Helper()
	for i := int64(1); i < 1000; i++ {
		x := big.NewInt(i)
		_, err := secp256k1.ParsePubKey(append([]byte{0x02}, be32(x)...))
		if (err == nil) == valid {
			return x
		}
	}
	t.Fatal("no small x found")
	return nil
}

func TestGateAcceptsCanonical(t *testing.T) {
	pub := LabKey("gate").PubKey()
	for _, b := range [][]byte{pub.Compressed()} {
		got, err := ParsePubKey(b)
		if err != nil {
			t.Fatal(err)
		}
		if !got.IsEqual(pub) {
			t.Fatal("gate changed the key")
		}
	}
	x := smallX(t, true)
	for _, prefix := range []byte{0x02, 0x03} {
		if _, err := ParsePubKey(append([]byte{prefix}, be32(x)...)); err != nil {
			t.Fatalf("prefix %x: %v", prefix, err)
		}
	}
	if _, err := ParsePubKeyHex(PubKeyHex(pub)); err != nil {
		t.Fatal(err)
	}
}

func TestGateRefusals(t *testing.T) {
	pub := LabKey("gate").PubKey()
	x := smallX(t, true)
	xPlusP := new(big.Int).Add(x, fieldP)
	nonCanonical := append([]byte{0x02}, be32(xPlusP)...)

	// The trap the gate exists for (design 1.8 fact 3): go-sdk through
	// v1.7.6 accepted x >= p; from v1.7.7 ec.ParsePubKey refuses it. The
	// gate stays, so a key's acceptance never rests on the SDK pin. If a
	// go-sdk change accepts x >= p again this pin fails.
	if _, err := ec.ParsePubKey(nonCanonical); err == nil {
		t.Fatal("go-sdk accepted x >= p: the pinned fact changed")
	}

	unc := pub.Uncompressed()
	hybrid := pub.Hybrid()
	offCurve := append([]byte{0x02}, be32(smallX(t, false))...)
	bad05 := append([]byte{0x05}, pub.Compressed()[1:]...)
	cases := []struct {
		name string
		in   []byte
		want error
	}{
		{"x >= p", nonCanonical, ErrKeyInvalid},
		{"uncompressed encoding of a valid point", unc, ErrKeyLength},
		{"hybrid encoding of a valid point", hybrid, ErrKeyLength},
		{"hybrid prefix at compressed length", append([]byte{hybrid[0]}, pub.Compressed()[1:]...), ErrKeyPrefix},
		{"uncompressed prefix at compressed length", append([]byte{0x04}, pub.Compressed()[1:]...), ErrKeyPrefix},
		{"bad prefix", bad05, ErrKeyPrefix},
		{"zero prefix", append([]byte{0x00}, pub.Compressed()[1:]...), ErrKeyPrefix},
		{"short", pub.Compressed()[:32], ErrKeyLength},
		{"long", append(pub.Compressed(), 0), ErrKeyLength},
		{"empty", nil, ErrKeyLength},
		{"off-curve x", offCurve, ErrKeyInvalid},
		{"x = 0", make([]byte, 33), ErrKeyPrefix},
		{"x = 0 with prefix", append([]byte{0x02}, make([]byte, 32)...), ErrKeyInvalid},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := ParsePubKey(c.in); !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
	// Decred alone is not a canonical gate: it accepts the 65-byte forms.
	if _, err := secp256k1.ParsePubKey(unc); err != nil {
		t.Fatalf("decred refused uncompressed: %v", err)
	}
	if _, err := secp256k1.ParsePubKey(hybrid); err != nil {
		t.Fatalf("decred refused hybrid: %v", err)
	}
	for _, s := range []string{
		PubKeyHex(pub)[:64], "0x" + PubKeyHex(pub)[2:],
		"02" + "ABCDEF" + PubKeyHex(pub)[8:],
	} {
		if _, err := ParsePubKeyHex(s); err == nil {
			t.Errorf("hex %q accepted", s)
		}
	}
}

func FuzzParsePubKey(f *testing.F) {
	f.Add(LabKey("gate").PubKey().Compressed())
	f.Add(LabKey("gate").PubKey().Uncompressed())
	f.Add([]byte{0x02})
	f.Fuzz(func(t *testing.T, in []byte) {
		pub, err := ParsePubKey(in)
		if err != nil {
			return
		}
		if string(pub.Compressed()) != string(in) {
			t.Fatalf("accepted %x, which re-encodes as %x", in, pub.Compressed())
		}
	})
}
