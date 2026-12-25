package settle

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bflow/core/keys"
)

// The MCH payload (design 3.10; frozen at first publish, design section 10
// item 11).
const (
	// PayloadLen is the payload's length: DESIGN's field list sums to 104,
	// and the field list is normative (design 3.12 R4, design decision F1).
	PayloadLen = 104
	// PayloadVersion is DESIGN's version byte.
	PayloadVersion = 0x03
	// TokenLockLen is the commitment token's lock: 0x21 <33-byte key>
	// OP_CHECKSIG OP_PUSHDATA1 0x68 <104 bytes> OP_DROP, 142 bytes.
	TokenLockLen = 1 + keys.PubKeyLen + 3 + PayloadLen + 1
	// SeqClose marks the close commitment (DESIGN "Close").
	SeqClose uint32 = 0xFFFFFFFF
	// MaxSeq is the largest ordinary commitment seq.
	MaxSeq uint32 = 0xFFFFFFFE
)

// PayloadTag is the protocol tag.
var PayloadTag = [3]byte{'M', 'C', 'H'}

// ErrPayload refuses a malformed payload or commitment token lock.
var ErrPayload = errors.New("settle: not an MCH payload")

// Payload is the settlement commitment carried in output 0, the commitment
// token.
type Payload struct {
	ContractHash [32]byte // active contract (current segment set)
	Seq          uint32   // 0xFFFFFFFF is close
	UsageRoot    [32]byte // Merkle root over the period's leaves (design 3.5)
	SummaryHash  [32]byte // SHA-256 of the canonical usage summary
}

// Bytes is the 104-byte payload: "MCH", 0x03, contract hash, seq big-endian,
// usage root, summary hash.
func (p Payload) Bytes() []byte {
	b := make([]byte, PayloadLen)
	copy(b[0:3], PayloadTag[:])
	b[3] = PayloadVersion
	copy(b[4:36], p.ContractHash[:])
	binary.BigEndian.PutUint32(b[36:40], p.Seq)
	copy(b[40:72], p.UsageRoot[:])
	copy(b[72:104], p.SummaryHash[:])
	return b
}

// TokenLock is the commitment token's locking script, a PushDrop lock
// (BRC-48, lock first, one field) that pays key and carries p:
//
//	0x21 <33-byte compressed key> OP_CHECKSIG OP_PUSHDATA1 0x68 <payload> OP_DROP
//
// The output's value is the payment. The holder of key spends it alone with
// <sig||0x41> (SignTokenInput).
func TokenLock(key *ec.PublicKey, p Payload) (*script.Script, error) {
	if key == nil {
		return nil, errors.New("settle: nil key")
	}
	b := make([]byte, 0, TokenLockLen)
	b = append(b, keys.PubKeyLen)
	b = append(b, key.Compressed()...)
	b = append(b, script.OpCHECKSIG, script.OpPUSHDATA1, PayloadLen)
	b = append(b, p.Bytes()...)
	b = append(b, script.OpDROP)
	s := script.Script(b)
	return &s, nil
}

// DecodePayload reads a 104-byte payload. Any other length, tag or version is
// refused.
func DecodePayload(b []byte) (Payload, error) {
	if len(b) != PayloadLen {
		return Payload{}, fmt.Errorf("%w: %d bytes, want %d", ErrPayload, len(b), PayloadLen)
	}
	if !bytes.Equal(b[0:3], PayloadTag[:]) {
		return Payload{}, fmt.Errorf("%w: tag %q", ErrPayload, b[0:3])
	}
	if b[3] != PayloadVersion {
		return Payload{}, fmt.Errorf("%w: version 0x%02x", ErrPayload, b[3])
	}
	var p Payload
	copy(p.ContractHash[:], b[4:36])
	p.Seq = binary.BigEndian.Uint32(b[36:40])
	copy(p.UsageRoot[:], b[40:72])
	copy(p.SummaryHash[:], b[72:104])
	return p, nil
}

// DecodeTokenLock reads a commitment token's locking script. Only the exact
// form of TokenLock is accepted: the length is checked before anything else
// is read, every opcode byte is compared, and the key goes through the
// strict key gate (keys.ParsePubKey).
func DecodeTokenLock(s []byte) (*ec.PublicKey, Payload, error) {
	if len(s) != TokenLockLen {
		return nil, Payload{}, fmt.Errorf("%w: lock is %d bytes, want %d", ErrPayload, len(s), TokenLockLen)
	}
	const k = 1 + keys.PubKeyLen // the payload's push form starts here
	if s[0] != keys.PubKeyLen || s[k] != script.OpCHECKSIG || s[k+1] != script.OpPUSHDATA1 || s[k+2] != PayloadLen || s[TokenLockLen-1] != script.OpDROP {
		return nil, Payload{}, fmt.Errorf("%w: not a commitment token lock", ErrPayload)
	}
	key, err := keys.ParsePubKey(s[1:k])
	if err != nil {
		return nil, Payload{}, fmt.Errorf("%w: %w", ErrPayload, err)
	}
	p, err := DecodePayload(s[k+3 : TokenLockLen-1])
	if err != nil {
		return nil, Payload{}, err
	}
	return key, p, nil
}
