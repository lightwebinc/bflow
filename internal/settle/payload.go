package settle

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/script"
)

// The PPF payload (design 3.10; frozen at first publish, design section 10
// item 11).
const (
	// PayloadLen is the payload's length. DESIGN's text says 105 bytes but
	// its field list sums to 104; the field list is normative (design 3.12
	// R4, owner ruling F1 of 2026-09-29).
	PayloadLen = 104
	// PayloadVersion is DESIGN's version byte.
	PayloadVersion = 0x02
	// PayloadScriptLen is OP_FALSE OP_RETURN OP_PUSHDATA1 0x68 <104 bytes>.
	PayloadScriptLen = 4 + PayloadLen
	// SeqClose marks the close commitment (DESIGN "Close").
	SeqClose uint32 = 0xFFFFFFFF
	// MaxSeq is the largest ordinary commitment seq.
	MaxSeq uint32 = 0xFFFFFFFE
)

// PayloadTag is the protocol tag.
var PayloadTag = [3]byte{'P', 'P', 'F'}

// ErrPayload refuses a malformed payload or payload script.
var ErrPayload = errors.New("settle: not a PPF payload")

// Payload is the settlement commitment carried in output 1.
type Payload struct {
	ContractHash [32]byte // active contract (current segment set)
	Seq          uint32   // 0xFFFFFFFF is close
	UsageRoot    [32]byte // Merkle root over the period's leaves (design 3.5)
	SummaryHash  [32]byte // SHA-256 of the canonical usage summary
}

// Bytes is the 104-byte payload: "PPF", 0x02, contract hash, seq big-endian,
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

// ScriptBytes is the locking script OP_FALSE OP_RETURN OP_PUSHDATA1 0x68
// <payload>, 108 bytes.
func (p Payload) ScriptBytes() []byte {
	b := make([]byte, 0, PayloadScriptLen)
	b = append(b, script.OpFALSE, script.OpRETURN, script.OpPUSHDATA1, PayloadLen)
	return append(b, p.Bytes()...)
}

// Script is ScriptBytes as a go-sdk script.
func (p Payload) Script() *script.Script {
	s := script.Script(p.ScriptBytes())
	return &s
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

// DecodePayloadScript reads a payload locking script. Only the exact form
// OP_FALSE OP_RETURN OP_PUSHDATA1 0x68 <104 bytes> is accepted; the length is
// checked before anything else is read.
func DecodePayloadScript(s []byte) (Payload, error) {
	if len(s) != PayloadScriptLen {
		return Payload{}, fmt.Errorf("%w: script is %d bytes, want %d", ErrPayload, len(s), PayloadScriptLen)
	}
	if s[0] != script.OpFALSE || s[1] != script.OpRETURN || s[2] != script.OpPUSHDATA1 || s[3] != PayloadLen {
		return Payload{}, fmt.Errorf("%w: push form % x", ErrPayload, s[0:4])
	}
	return DecodePayload(s[4:])
}
