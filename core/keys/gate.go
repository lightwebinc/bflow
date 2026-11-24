// Package keys holds bflow's key rules: the strict public-key gate every
// externally supplied key passes before go-sdk sees it (design 3.13), the
// BRC-42/43 derivation triples and key ids (design 3.8), the Deriver seam a
// treasury or a BRC-100 wallet fills, lane and descriptor signatures, strict
// signature parsing, and deterministic lab keys.
package keys

import (
	"bytes"
	"errors"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"

	"github.com/lightwebinc/bflow/core/canon"
)

// PubKeyLen is the only accepted public key length: compressed SEC1.
const PubKeyLen = 33

// Gate refusals, testable with errors.Is.
var (
	ErrKeyLength       = errors.New("keys: public key is not 33 bytes")
	ErrKeyPrefix       = errors.New("keys: public key prefix is not 0x02 or 0x03")
	ErrKeyInvalid      = errors.New("keys: public key is not a valid secp256k1 point")
	ErrKeyNonCanonical = errors.New("keys: public key is not its own canonical encoding")
)

// ParsePubKey is the strict gate (design 3.13). A key is accepted only if
//
//  1. it is exactly 33 bytes;
//  2. its prefix is 0x02 or 0x03;
//  3. decred's secp256k1.ParsePubKey accepts it (refusing x >= p and points
//     off the curve; go-sdk's ec.ParsePubKey accepted x >= p through
//     v1.7.6, and the gate does not rest on the go-sdk pin);
//  4. decred's SerializeCompressed of the parsed key equals the input.
//
// Rules 1 and 2 refuse the uncompressed (0x04) and hybrid (0x06, 0x07)
// encodings decred accepts, and rule 4 pins one encoding per point, so
// anything keyed on key bytes cannot be confused. Only then is the key handed
// to go-sdk.
func ParsePubKey(b []byte) (*ec.PublicKey, error) {
	if len(b) != PubKeyLen {
		return nil, fmt.Errorf("%w: %d", ErrKeyLength, len(b))
	}
	if b[0] != 0x02 && b[0] != 0x03 {
		return nil, fmt.Errorf("%w: 0x%02x", ErrKeyPrefix, b[0])
	}
	k, err := secp256k1.ParsePubKey(b)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrKeyInvalid, err)
	}
	if !bytes.Equal(k.SerializeCompressed(), b) {
		return nil, ErrKeyNonCanonical
	}
	pub, err := ec.ParsePubKey(b)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrKeyInvalid, err)
	}
	return pub, nil
}

// ParsePubKeyHex gates a key written as 66 lowercase hex characters, the
// form contracts, envelopes, leaves and feeds carry.
func ParsePubKeyHex(s string) (*ec.PublicKey, error) {
	b, err := canon.DecodeHex(s, PubKeyLen)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrKeyLength, err)
	}
	return ParsePubKey(b)
}

// PubKeyHex writes a key in the gated form.
func PubKeyHex(pub *ec.PublicKey) string {
	return fmt.Sprintf("%x", pub.Compressed())
}
