package contract

import (
	"bytes"
	"errors"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
)

// Lane message types for the contract exchange (design 3.15; message names
// are not frozen, they give way to BRC-103).
const (
	TypePropose = "CONTRACT_PROPOSE"
	TypeAccept  = "CONTRACT_ACCEPT"
	TypeReject  = "CONTRACT_REJECT"
)

// BodyLimits bounds an exchange body: a contract plus its wrapper, or a
// rejection carrying a counter-proposal.
var BodyLimits = canon.Limits{MaxBytes: Limits.MaxBytes + 1024, MaxDepth: canon.DefaultDepth, MaxMembers: Limits.MaxMembers + 16}

// Role is a party's side of the contract.
type Role string

// The two roles.
const (
	RolePayer Role = "payer"
	RolePayee Role = "payee"
)

// ErrNotParty is returned when a key is neither party's identity.
var ErrNotParty = errors.New("contract: key is not a party to this contract")

// RoleOf reports which party pub is.
func (c *Contract) RoleOf(pub *ec.PublicKey) (Role, error) {
	if pub == nil {
		return "", ErrNotParty
	}
	payer, err := c.PayerKey()
	if err != nil {
		return "", err
	}
	payee, err := c.PayeeKey()
	if err != nil {
		return "", err
	}
	switch {
	case pub.IsEqual(payer):
		return RolePayer, nil
	case pub.IsEqual(payee):
		return RolePayee, nil
	}
	return "", ErrNotParty
}

// ProposeBody is CONTRACT_PROPOSE {contract}, signed by the proposer.
type ProposeBody struct {
	Contract Contract `json:"contract"`
}

// AcceptBody is CONTRACT_ACCEPT {contract_hash}, signed by the acceptor.
type AcceptBody struct {
	ContractHash string `json:"contract_hash"`
}

// RejectBody is CONTRACT_REJECT {contract_hash, reason, counter?}.
type RejectBody struct {
	ContractHash string    `json:"contract_hash"`
	Counter      *Contract `json:"counter,omitempty"`
	Reason       string    `json:"reason"`
}

// Propose validates c and wraps it.
func Propose(c *Contract) (*ProposeBody, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &ProposeBody{Contract: *c}, nil
}

// Encode returns the body's canonical bytes.
func (b *ProposeBody) Encode() ([]byte, error) {
	if err := b.Contract.Validate(); err != nil {
		return nil, err
	}
	return canon.Marshal(b)
}

// DecodePropose parses a CONTRACT_PROPOSE body and validates the contract.
func DecodePropose(data []byte) (*ProposeBody, error) {
	var b ProposeBody
	if err := canon.Unmarshal(data, BodyLimits, &b); err != nil {
		return nil, retiredKey(data, BodyLimits, err, "contract")
	}
	if err := b.Contract.Validate(); err != nil {
		return nil, err
	}
	return &b, nil
}

// Accept builds CONTRACT_ACCEPT for c.
func Accept(c *Contract) (*AcceptBody, error) {
	h, err := c.HashHex()
	if err != nil {
		return nil, err
	}
	return &AcceptBody{ContractHash: h}, nil
}

// Encode returns the body's canonical bytes.
func (b *AcceptBody) Encode() ([]byte, error) {
	if err := canon.ValidHex(b.ContractHash, 32); err != nil {
		return nil, invalid("contract_hash: %v", err)
	}
	return canon.Marshal(b)
}

// DecodeAccept parses a CONTRACT_ACCEPT body.
func DecodeAccept(data []byte) (*AcceptBody, error) {
	var b AcceptBody
	if err := canon.Unmarshal(data, canon.DefaultLimits, &b); err != nil {
		return nil, err
	}
	if err := canon.ValidHex(b.ContractHash, 32); err != nil {
		return nil, invalid("contract_hash: %v", err)
	}
	return &b, nil
}

// Accepts reports whether the acceptance is for exactly c.
func (b *AcceptBody) Accepts(c *Contract) error {
	h, err := c.HashHex()
	if err != nil {
		return err
	}
	if b.ContractHash != h {
		return invalid("acceptance is for contract %s, not %s", b.ContractHash, h)
	}
	return nil
}

// Reject builds CONTRACT_REJECT for c with a reason code and an optional
// counter-proposal. A counter keeps the channel id and the parties.
func Reject(c *Contract, reason string, counter *Contract) (*RejectBody, error) {
	h, err := c.HashHex()
	if err != nil {
		return nil, err
	}
	b := &RejectBody{ContractHash: h, Reason: reason, Counter: counter}
	if err := b.validate(); err != nil {
		return nil, err
	}
	if counter != nil && (counter.ChannelID != c.ChannelID || counter.Parties.Payer.IdentityKey != c.Parties.Payer.IdentityKey ||
		counter.Parties.Payee.IdentityKey != c.Parties.Payee.IdentityKey) {
		return nil, invalid("a counter-proposal keeps the channel id and the parties")
	}
	return b, nil
}

func (b *RejectBody) validate() error {
	if err := canon.ValidHex(b.ContractHash, 32); err != nil {
		return invalid("contract_hash: %v", err)
	}
	if !validReason(b.Reason) {
		return invalid("reason %q is not a reason code", b.Reason)
	}
	if b.Counter != nil {
		return b.Counter.Validate()
	}
	return nil
}

// Encode returns the body's canonical bytes.
func (b *RejectBody) Encode() ([]byte, error) {
	if err := b.validate(); err != nil {
		return nil, err
	}
	return canon.Marshal(b)
}

// DecodeReject parses a CONTRACT_REJECT body.
func DecodeReject(data []byte) (*RejectBody, error) {
	var b RejectBody
	if err := canon.Unmarshal(data, BodyLimits, &b); err != nil {
		return nil, retiredKey(data, BodyLimits, err, "counter")
	}
	if err := b.validate(); err != nil {
		return nil, err
	}
	return &b, nil
}

// SignAs signs a canonical lane envelope without its sig (the lane package
// builds it) as d, which must be a party to c: a contract message is signed
// by a party's identity under the lane triple of c's channel (design 3.8).
func SignAs(d keys.Deriver, c *Contract, unsigned []byte) ([]byte, error) {
	if d == nil {
		return nil, errors.New("contract: nil deriver")
	}
	if _, err := c.RoleOf(d.IdentityKey()); err != nil {
		return nil, err
	}
	ch, err := c.Channel()
	if err != nil {
		return nil, err
	}
	return keys.SignLane(d, ch, unsigned)
}

// VerifyParty gates sender (hex, as an envelope carries it) through the
// strict key gate, requires it to be a party to c, and verifies sig over the
// unsigned envelope under that identity. It returns the sender's role.
func VerifyParty(c *Contract, sender string, unsigned, sig []byte) (Role, error) {
	pub, err := keys.ParsePubKeyHex(sender)
	if err != nil {
		return "", err
	}
	role, err := c.RoleOf(pub)
	if err != nil {
		return "", err
	}
	ch, err := c.Channel()
	if err != nil {
		return "", err
	}
	if err := keys.VerifyLane(pub, ch, unsigned, sig); err != nil {
		return "", err
	}
	return role, nil
}

// CheckSegmentAppend checks that next is prev with exactly one segment
// appended, and that the new segment starts no earlier than
// reconciledThrough, the end of the latest reconciled period at acceptance
// (design 3.2: usage before effective_from is never repriced). The period
// boundary rule is part of Validate.
func CheckSegmentAppend(prev, next *Contract, reconciledThrough time.Time) error {
	if err := prev.Validate(); err != nil {
		return err
	}
	if err := next.Validate(); err != nil {
		return err
	}
	if len(next.Segments) != len(prev.Segments)+1 {
		return invalid("a segment change appends exactly one segment")
	}
	trimmed := *next
	trimmed.Segments = next.Segments[:len(next.Segments)-1]
	a, err := prev.Encode()
	if err != nil {
		return err
	}
	b, err := trimmed.Encode()
	if err != nil {
		return err
	}
	if !bytes.Equal(a, b) {
		return invalid("a segment change alters terms other than the appended segment")
	}
	t, _ := canon.ParseTime(next.Segments[len(next.Segments)-1].EffectiveFrom)
	if t.Before(reconciledThrough) {
		return invalid("segment effective_from %s is before the reconciled boundary %s", canon.FormatTime(t), canon.FormatTime(reconciledThrough))
	}
	return nil
}
