package lane

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
)

// Version is the envelope's v member.
const Version = 1

// NonceLen is the envelope nonce's length in bytes.
const NonceLen = 16

// MaxLaneSeq is the largest lane_seq an envelope may carry: 2^53 - 1, the
// largest integer every JSON implementation (including those with only
// float64 numbers) reads and writes exactly, so a canonical envelope signs
// and verifies the same everywhere.
const MaxLaneSeq = 1<<53 - 1

// TypeMeterSummary is METER_SUMMARY: a party's own view of a
// period, signed, exchanged both ways every period. Its body is a
// summary.MeterSummary.
const TypeMeterSummary = "METER_SUMMARY"

// Types is every message type the lane carries. Names are not
// frozen: they give way to BRC-103 general messages.
var Types = map[string]bool{
	contract.TypePropose:          true,
	contract.TypeAccept:           true,
	contract.TypeReject:           true,
	channel.TypeOpen:              true,
	channel.TypeOpenAck:           true,
	channel.TypeFunded:            true,
	TypeMeterSummary:              true,
	channel.TypeCommitment:        true,
	channel.TypeCommitmentResult:  true,
	channel.TypeSettleIntent:      true,
	channel.TypeLegSettled:        true,
	channel.TypeCreditReturned:    true,
	channel.TypeClose:             true,
	channel.TypeReanchorPropose:   true,
	channel.TypeReanchorSigned:    true,
	channel.TypeReanchorComplete:  true,
	channel.TypeReanchorRefused:   true,
	channel.TypeNetSettlement:     true,
	channel.TypeNetAck:            true,
	channel.TypeNetRefused:        true,
	channel.TypeNetCreditOwed:     true,
	channel.TypeNetCreditReturned: true,
}

// envelopeOverhead is what the envelope adds around its body at most:
// members, a 33-byte sender, a 72-byte signature, a nonce, a channel id and
// a timestamp, well under 1 KiB.
const envelopeOverhead = 1024

// EnvelopeLimits bounds an envelope before and while it is parsed. Depth
// allows a contract body (core/contract BodyLimits) inside the envelope.
var EnvelopeLimits = canon.Limits{MaxBytes: DefaultMaxFrame, MaxDepth: canon.DefaultDepth + 2, MaxMembers: 1 << 17}

// Envelope errors, testable with errors.Is.
var (
	ErrEnvelope = errors.New("lane: invalid envelope")
	ErrSender   = errors.New("lane: envelope sender refused")
	ErrSig      = errors.New("lane: envelope signature does not verify")
)

// Envelope is one lane message.
type Envelope struct {
	Body      json.RawMessage `json:"body"`
	ChannelID string          `json:"channel_id"`
	LaneSeq   uint64          `json:"lane_seq"`
	Nonce     string          `json:"nonce"`
	Sender    string          `json:"sender"`
	Sig       string          `json:"sig"`
	TS        string          `json:"ts"`
	Type      string          `json:"type"`
	V         uint64          `json:"v"`
}

// unsigned is the envelope without its sig: what the signature covers.
type unsigned struct {
	Body      json.RawMessage `json:"body"`
	ChannelID string          `json:"channel_id"`
	LaneSeq   uint64          `json:"lane_seq"`
	Nonce     string          `json:"nonce"`
	Sender    string          `json:"sender"`
	TS        string          `json:"ts"`
	Type      string          `json:"type"`
	V         uint64          `json:"v"`
}

// Unsigned is the canonical envelope without sig.
func (e *Envelope) Unsigned() ([]byte, error) {
	return canon.Marshal(unsigned{
		Body: e.Body, ChannelID: e.ChannelID, LaneSeq: e.LaneSeq, Nonce: e.Nonce,
		Sender: e.Sender, TS: e.TS, Type: e.Type, V: e.V,
	})
}

// Encode is the envelope's canonical bytes, sig included: what goes in a
// frame, and what a dispute carries as evidence.
func (e *Envelope) Encode() ([]byte, error) { return canon.Marshal(e) }

// Channel is the envelope's channel id.
func (e *Envelope) Channel() (keys.ChannelID, error) { return keys.ParseChannelID(e.ChannelID) }

// SenderKey passes the sender through the strict key gate.
func (e *Envelope) SenderKey() (*ec.PublicKey, error) {
	pub, err := keys.ParsePubKeyHex(e.Sender)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSender, err)
	}
	return pub, nil
}

// Time is the envelope's timestamp.
func (e *Envelope) Time() (time.Time, error) { return canon.ParseTime(e.TS) }

// Decode parses a frame as an envelope: canonical JSON within EnvelopeLimits
// (bytes first), every member present and nothing else (a typed round trip),
// a known type, v 1, a channel id, a lane_seq from 1 to MaxLaneSeq, a 16-byte nonce,
// a canonical timestamp, a sender of 33 bytes (the strict gate runs in
// SenderKey, where the key is needed), a signature of at most 72 bytes, and
// a body that is a JSON object. Signature verification is separate
// (Verifier), so a caller can order cheap checks first.
func Decode(frame []byte, maxFrame int) (*Envelope, error) {
	lim := EnvelopeLimits
	if maxFrame > 0 && maxFrame < lim.MaxBytes {
		lim.MaxBytes = maxFrame
	}
	if len(frame) > lim.MaxBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrEnvelope, len(frame))
	}
	var e Envelope
	if err := canon.Unmarshal(frame, lim, &e); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrEnvelope, err)
	}
	if err := e.validate(); err != nil {
		return nil, err
	}
	return &e, nil
}

func (e *Envelope) validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrEnvelope, fmt.Sprintf(format, args...))
	}
	switch {
	case e.V != Version:
		return bad("v %d", e.V)
	case !Types[e.Type]:
		return bad("type %.32q", e.Type)
	case e.LaneSeq == 0:
		return bad("lane_seq 0")
	case e.LaneSeq > MaxLaneSeq:
		return bad("lane_seq above 2^53-1")
	case len(e.Body) < 2 || e.Body[0] != '{':
		return bad("body is not an object")
	}
	if err := canon.ValidHex(e.ChannelID, 32); err != nil {
		return bad("channel_id: %v", err)
	}
	if err := canon.ValidHex(e.Nonce, NonceLen); err != nil {
		return bad("nonce: %v", err)
	}
	if err := canon.ValidHex(e.Sender, keys.PubKeyLen); err != nil {
		return bad("sender: %v", err)
	}
	if len(e.Sig) > 2*channel.MaxSigBytes || len(e.Sig) == 0 {
		return bad("sig length %d", len(e.Sig))
	}
	if err := canon.ValidHex(e.Sig, -1); err != nil {
		return bad("sig: %v", err)
	}
	if _, err := canon.ParseTime(e.TS); err != nil {
		return bad("ts: %v", err)
	}
	return nil
}

// Signer signs lane envelopes as one identity. A keys.Deriver does it
// directly (DeriverSigner); in bound mode a claim service's sign API is the
// treasury seam that implements it for a payee that holds no key.
type Signer interface {
	IdentityKey() *ec.PublicKey
	SignLane(ch keys.ChannelID, unsigned []byte) ([]byte, error)
}

// DeriverSigner signs with a keys.Deriver.
type DeriverSigner struct{ D keys.Deriver }

// IdentityKey implements Signer.
func (s DeriverSigner) IdentityKey() *ec.PublicKey { return s.D.IdentityKey() }

// SignLane implements Signer.
func (s DeriverSigner) SignLane(ch keys.ChannelID, unsigned []byte) ([]byte, error) {
	return keys.SignLane(s.D, ch, unsigned)
}

// Seal builds and signs an envelope: body must be canonical JSON of an
// object, laneSeq the sender's next lane sequence for the channel.
func Seal(s Signer, ch keys.ChannelID, typ string, laneSeq uint64, ts time.Time, body []byte) (*Envelope, error) {
	if s == nil {
		return nil, errors.New("lane: nil signer")
	}
	if !Types[typ] {
		return nil, fmt.Errorf("%w: type %q", ErrEnvelope, typ)
	}
	if len(body) > EnvelopeLimits.MaxBytes-envelopeOverhead {
		return nil, fmt.Errorf("%w: body of %d bytes", ErrEnvelope, len(body))
	}
	if _, err := canon.Parse(body, canon.Limits{MaxBytes: EnvelopeLimits.MaxBytes, MaxDepth: canon.DefaultDepth + 1, MaxMembers: EnvelopeLimits.MaxMembers}); err != nil {
		return nil, fmt.Errorf("%w: body is not canonical: %v", ErrEnvelope, err)
	}
	var nonce [NonceLen]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	e := &Envelope{
		Body: append(json.RawMessage(nil), body...), ChannelID: ch.String(), LaneSeq: laneSeq,
		Nonce: hex.EncodeToString(nonce[:]), Sender: keys.PubKeyHex(s.IdentityKey()),
		TS: canon.FormatTime(ts), Type: typ, V: Version,
	}
	u, err := e.Unsigned()
	if err != nil {
		return nil, err
	}
	sig, err := s.SignLane(ch, u)
	if err != nil {
		return nil, err
	}
	e.Sig = hex.EncodeToString(sig)
	return e, e.validate()
}

// Verifier checks envelope signatures, caching each (sender, channel) lane
// key: its derivation costs a scalar multiplication (core/keys LaneKey).
// Safe for concurrent use; the cache is bounded.
type Verifier struct {
	mu    sync.Mutex
	cache map[string]*ec.PublicKey
}

// maxLaneKeys bounds the lane key cache; a full cache is dropped whole.
const maxLaneKeys = 4096

// Verify checks e's signature under its sender's identity key, which passes
// the strict gate first. It returns the sender key.
func (v *Verifier) Verify(e *Envelope) (*ec.PublicKey, error) {
	pub, err := e.SenderKey()
	if err != nil {
		return nil, err
	}
	ch, err := e.Channel()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrEnvelope, err)
	}
	k, err := v.laneKey(e.Sender+e.ChannelID, pub, ch)
	if err != nil {
		return nil, err
	}
	sig, err := hex.DecodeString(e.Sig)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSig, err)
	}
	u, err := e.Unsigned()
	if err != nil {
		return nil, err
	}
	if err := keys.VerifyLaneWithKey(k, u, sig); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSig, err)
	}
	return pub, nil
}

func (v *Verifier) laneKey(id string, pub *ec.PublicKey, ch keys.ChannelID) (*ec.PublicKey, error) {
	v.mu.Lock()
	k := v.cache[id]
	v.mu.Unlock()
	if k != nil {
		return k, nil
	}
	k, err := keys.LaneKey(pub, ch)
	if err != nil {
		return nil, err
	}
	v.mu.Lock()
	if v.cache == nil || len(v.cache) >= maxLaneKeys {
		v.cache = map[string]*ec.PublicKey{}
	}
	v.cache[id] = k
	v.mu.Unlock()
	return k, nil
}
