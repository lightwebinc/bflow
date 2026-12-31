package keys

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	decredecdsa "github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"

	"github.com/lightwebinc/bflow/core/canon"
)

// Digest domains (frozen).
const (
	// LaneDomain prefixes the canonical lane envelope without its sig.
	LaneDomain = "channel-lane-v1"
	// DescDomain prefixes a canonical LegDescriptor or key window.
	DescDomain = "bflow-desc-v1"
	// CheckpointDomain prefixes the canonical head of a station's journal
	// checkpoint (not a protocol message: a station's own record).
	CheckpointDomain = "bflow-ckpt-v1"
)

// Signature refusals.
var (
	ErrSigEncoding = errors.New("keys: signature is not strict DER")
	ErrSigHighS    = errors.New("keys: signature S is not low")
	ErrSigInvalid  = errors.New("keys: signature does not verify")
)

// signLimits bounds what Sign will canonical-check: a lane frame is at most
// 1 MiB.
var signLimits = canon.Limits{MaxBytes: 1 << 20, MaxDepth: canon.DefaultDepth, MaxMembers: 1 << 16}

// ParseSignature accepts a strict DER signature with low S only (BIP-66 form,
// scalars in range, S at most n/2), then converts it for go-sdk.
func ParseSignature(der []byte) (*ec.Signature, error) {
	if len(der) > 72 {
		return nil, ErrSigEncoding
	}
	sig, err := decredecdsa.ParseDERSignature(der)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSigEncoding, err)
	}
	s := sig.S()
	if s.IsOverHalfOrder() {
		return nil, ErrSigHighS
	}
	r := sig.R()
	rb, sb := r.Bytes(), s.Bytes()
	return &ec.Signature{R: new(big.Int).SetBytes(rb[:]), S: new(big.Int).SetBytes(sb[:])}, nil
}

// SignLane signs the canonical lane envelope without its sig field, as the
// sender, under key id "<channel_id> lane", counterparty anyone, over
// SHA-256(LaneDomain || unsigned). It returns strict DER.
func SignLane(d Deriver, c ChannelID, unsigned []byte) ([]byte, error) {
	return sign(d, c, LaneDomain, unsigned)
}

// VerifyLane checks a lane signature from sender's identity key alone.
func VerifyLane(sender *ec.PublicKey, c ChannelID, unsigned, sigDER []byte) error {
	return verify(sender, c, LaneDomain, unsigned, sigDER)
}

// SignDescriptor signs a canonical LegDescriptor or key window as the payee
// identity, same key as the lane, domain DescDomain.
func SignDescriptor(d Deriver, c ChannelID, doc []byte) ([]byte, error) {
	return sign(d, c, DescDomain, doc)
}

// VerifyDescriptor checks a descriptor signature from the payee identity key.
func VerifyDescriptor(payee *ec.PublicKey, c ChannelID, doc, sigDER []byte) error {
	return verify(payee, c, DescDomain, doc, sigDER)
}

// SignCheckpoint signs the canonical head of a journal checkpoint as the
// station's identity, same key as the lane, domain CheckpointDomain.
func SignCheckpoint(d Deriver, c ChannelID, doc []byte) ([]byte, error) {
	return sign(d, c, CheckpointDomain, doc)
}

// VerifyCheckpoint checks a checkpoint signature from the signer's identity
// key.
func VerifyCheckpoint(signer *ec.PublicKey, c ChannelID, doc, sigDER []byte) error {
	return verify(signer, c, CheckpointDomain, doc, sigDER)
}

// LaneKey is sender's lane signing key for channel c, derivable by anyone
// from the identity key. Verifiers at volume cache it per (sender, channel):
// the derivation costs a scalar multiplication.
func LaneKey(sender *ec.PublicKey, c ChannelID) (*ec.PublicKey, error) {
	return AnyonePublicKey(sender, LaneKeyID(c))
}

// VerifyLaneWithKey checks a lane signature under an already derived lane key.
func VerifyLaneWithKey(laneKey *ec.PublicKey, unsigned, sigDER []byte) error {
	return verifyWithKey(laneKey, LaneDomain, unsigned, sigDER)
}

// VerifyDescriptorWithKey checks a descriptor signature under an already
// derived lane key.
func VerifyDescriptorWithKey(laneKey *ec.PublicKey, doc, sigDER []byte) error {
	return verifyWithKey(laneKey, DescDomain, doc, sigDER)
}

func sign(d Deriver, c ChannelID, domain string, doc []byte) ([]byte, error) {
	if d == nil {
		return nil, errors.New("keys: nil deriver")
	}
	if _, err := canon.Parse(doc, signLimits); err != nil {
		return nil, fmt.Errorf("keys: refusing to sign a non-canonical document: %w", err)
	}
	digest := canon.DomainHash(domain, doc)
	sig, err := d.SignDigest(LaneKeyID(c), Anyone(), digest[:])
	if err != nil {
		return nil, err
	}
	return sig.ToDER()
}

func verify(signer *ec.PublicKey, c ChannelID, domain string, doc, sigDER []byte) error {
	k, err := LaneKey(signer, c)
	if err != nil {
		return err
	}
	return verifyWithKey(k, domain, doc, sigDER)
}

func verifyWithKey(k *ec.PublicKey, domain string, doc, sigDER []byte) error {
	if k == nil {
		return errors.New("keys: nil verification key")
	}
	sig, err := ParseSignature(sigDER)
	if err != nil {
		return err
	}
	digest := canon.DomainHash(domain, doc)
	if !sig.Verify(digest[:], k) {
		return ErrSigInvalid
	}
	return nil
}

// LabKey is a deterministic private key for a label, for tests and goldens
// only: SHA-256("bflow-lab-key-v1" || label || counter), taking the
// first digest that is a valid nonzero scalar. Never use it for value.
func LabKey(label string) *ec.PrivateKey {
	for ctr := uint32(0); ; ctr++ {
		h := sha256.New()
		h.Write([]byte("bflow-lab-key-v1"))
		h.Write([]byte(label))
		var cb [4]byte
		binary.BigEndian.PutUint32(cb[:], ctr)
		h.Write(cb[:])
		d := h.Sum(nil)
		var s secp256k1.ModNScalar
		if overflow := s.SetByteSlice(d); overflow || s.IsZero() {
			continue
		}
		priv, _ := ec.PrivateKeyFromBytes(d)
		return priv
	}
}

// LabDeriver is a LocalDeriver over LabKey(label).
func LabDeriver(label string) *LocalDeriver {
	d, _ := NewLocalDeriver(LabKey(label))
	return d
}
