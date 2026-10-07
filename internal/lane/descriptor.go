package lane

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/labchain"
)

// Descriptor document types (design 3.8; PoC names, not frozen: the
// descriptor signature triple is frozen, design section 10 item 3).
const (
	TypeLegDescriptor = "LEG_DESCRIPTOR"
	TypeKeyWindow     = "KEY_WINDOW"
)

// Descriptor bounds (PoC parameters, design section 7).
const (
	// DefaultKeyWindow is how many settlement keys one window carries.
	DefaultKeyWindow = 1024
	// MaxKeyWindow bounds a window's keys.
	MaxKeyWindow = 4096
	// MaxDescriptorBytes bounds a signed descriptor document.
	MaxDescriptorBytes = MaxKeyWindow*70 + 1024
)

// DescriptorLimits bounds a descriptor before and while it is parsed.
var DescriptorLimits = canon.Limits{MaxBytes: MaxDescriptorBytes, MaxDepth: 4, MaxMembers: MaxKeyWindow + 64}

// ErrDescriptor refuses a descriptor: malformed, for another channel or leg,
// a counter that does not advance, or a signature that does not verify under
// the pinned payee identity.
var ErrDescriptor = errors.New("lane: descriptor refused")

// LegKeysDoc is a leg's four public keys, compressed hex.
type LegKeysDoc struct {
	PayeeFund   string `json:"payee_fund"`
	PayerChange string `json:"payer_change"`
	PayerFund   string `json:"payer_fund"`
	PayerRefund string `json:"payer_refund"`
}

// LegDescriptor is a funded leg as the payee key holder vouches for it to a
// verify-only agent (design 3.8, 3.12 R2). All public.
type LegDescriptor struct {
	ChannelID      string     `json:"channel_id"`
	Counter        uint64     `json:"counter"`
	DepositSat     uint64     `json:"deposit_sat"`
	FundingTxid    string     `json:"funding_txid"` // display order
	FundingVout    uint32     `json:"funding_vout"`
	Keys           LegKeysDoc `json:"keys"`
	Leg            uint32     `json:"leg"`
	RefundLockTime uint32     `json:"refund_locktime"`
	SettleFeeSat   uint64     `json:"settle_fee_sat"`
	SettledBase    uint64     `json:"settled_base"`
	Type           string     `json:"type"`
}

// KeyWindow is a run of the payee's settlement keys "<channel_id> <seq>" for
// seqs FirstSeq, FirstSeq+1, ..., and its close key "<channel_id> close":
// what a verify-only agent needs to rebuild a commitment's sighash, the
// close's included (design decision F9), without the payee's private key.
// Every window carries the close key, so an agent that has any window can
// verify a close.
type KeyWindow struct {
	ChannelID string   `json:"channel_id"`
	CloseKey  string   `json:"close_key"`
	Counter   uint64   `json:"counter"`
	FirstSeq  uint32   `json:"first_seq"`
	Keys      []string `json:"keys"`
	Type      string   `json:"type"`
}

// SignedDoc is a descriptor document and the payee identity's signature over
// it, domain "bflow-desc-v1".
type SignedDoc struct {
	Doc json.RawMessage `json:"doc"`
	Sig string          `json:"sig"`
}

// NewLegDescriptor describes l for channel ch.
func NewLegDescriptor(ch keys.ChannelID, counter uint64, l channel.Leg) *LegDescriptor {
	return &LegDescriptor{
		ChannelID: ch.String(), Counter: counter, DepositSat: l.DepositSat,
		FundingTxid: l.Outpoint.Txid.String(), FundingVout: l.Outpoint.Index,
		Keys: LegKeysDoc{
			PayeeFund: keys.PubKeyHex(l.Keys.PayeeFund), PayerChange: keys.PubKeyHex(l.Keys.PayerChange),
			PayerFund: keys.PubKeyHex(l.Keys.PayerFund), PayerRefund: keys.PubKeyHex(l.Keys.PayerRefund),
		},
		Leg: l.Index, RefundLockTime: l.RefundLockTime, SettleFeeSat: l.SettleFeeSat, SettledBase: l.SettledBase,
		Type: TypeLegDescriptor,
	}
}

// SignDoc signs a descriptor document (a *LegDescriptor or *KeyWindow) as the
// payee identity d.
func SignDoc(d keys.Deriver, ch keys.ChannelID, doc any) (*SignedDoc, error) {
	b, err := canon.Marshal(doc)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxDescriptorBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrDescriptor, len(b))
	}
	sig, err := keys.SignDescriptor(d, ch, b)
	if err != nil {
		return nil, err
	}
	return &SignedDoc{Doc: b, Sig: hex.EncodeToString(sig)}, nil
}

// DescVerifier checks descriptors for one channel under the pinned payee
// identity (configured, through the strict gate), with one monotonic push
// counter across both document types. Safe for concurrent use.
type DescVerifier struct {
	mu       sync.Mutex
	payee    *ec.PublicKey
	lane     *ec.PublicKey
	ch       keys.ChannelID
	counter  uint64
	closeKey *ec.PublicKey // pinned by the first window accepted
}

// NewDescVerifier pins the payee identity for channel ch.
func NewDescVerifier(payee *ec.PublicKey, ch keys.ChannelID) (*DescVerifier, error) {
	if payee == nil {
		return nil, fmt.Errorf("%w: no pinned payee", ErrDescriptor)
	}
	lk, err := keys.LaneKey(payee, ch)
	if err != nil {
		return nil, err
	}
	return &DescVerifier{payee: payee, lane: lk, ch: ch}, nil
}

// Counter is the last accepted push counter.
func (v *DescVerifier) Counter() uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.counter
}

// SetCounter restores a persisted counter.
func (v *DescVerifier) SetCounter(n uint64) {
	v.mu.Lock()
	v.counter = n
	v.mu.Unlock()
}

// open parses and authenticates a signed document of type typ into dst,
// checking the channel and that the counter advances. It returns the
// counter, committed by the caller only once the document's contents check.
func (v *DescVerifier) open(sd *SignedDoc, typ string, dst any) (uint64, error) {
	if sd == nil || len(sd.Doc) == 0 || len(sd.Doc) > MaxDescriptorBytes || len(sd.Sig) > 2*channel.MaxSigBytes {
		return 0, fmt.Errorf("%w: missing or oversized", ErrDescriptor)
	}
	sig, err := canon.DecodeHex(sd.Sig, -1)
	if err != nil {
		return 0, fmt.Errorf("%w: sig: %v", ErrDescriptor, err)
	}
	if err := canon.Unmarshal(sd.Doc, DescriptorLimits, dst); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrDescriptor, err)
	}
	var head struct {
		ChannelID string `json:"channel_id"`
		Counter   uint64 `json:"counter"`
		Type      string `json:"type"`
	}
	if err := json.Unmarshal(sd.Doc, &head); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrDescriptor, err)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	switch {
	case head.Type != typ:
		return 0, fmt.Errorf("%w: type %.32q, want %s", ErrDescriptor, head.Type, typ)
	case head.ChannelID != v.ch.String():
		return 0, fmt.Errorf("%w: channel %.64s", ErrDescriptor, head.ChannelID)
	case head.Counter <= v.counter:
		return 0, fmt.Errorf("%w: counter %d does not advance past %d", ErrDescriptor, head.Counter, v.counter)
	}
	// The signature last: the cheap checks above cost no ECDSA.
	if err := keys.VerifyDescriptorWithKey(v.lane, sd.Doc, sig); err != nil {
		return 0, fmt.Errorf("%w: %w", ErrDescriptor, err)
	}
	return head.Counter, nil
}

func (v *DescVerifier) commit(n uint64) {
	v.mu.Lock()
	if n > v.counter {
		v.counter = n
	}
	v.mu.Unlock()
}

// VerifyLeg authenticates a LegDescriptor and returns its leg, every key
// through the strict gate. The counter advances only on success.
func (v *DescVerifier) VerifyLeg(sd *SignedDoc) (channel.Leg, error) {
	var d LegDescriptor
	n, err := v.open(sd, TypeLegDescriptor, &d)
	if err != nil {
		return channel.Leg{}, err
	}
	var lk keys.LegKeys
	for _, k := range []struct {
		hex string
		dst **ec.PublicKey
	}{{d.Keys.PayerFund, &lk.PayerFund}, {d.Keys.PayeeFund, &lk.PayeeFund}, {d.Keys.PayerChange, &lk.PayerChange}, {d.Keys.PayerRefund, &lk.PayerRefund}} {
		pub, err := keys.ParsePubKeyHex(k.hex)
		if err != nil {
			return channel.Leg{}, fmt.Errorf("%w: leg key: %w", ErrDescriptor, err)
		}
		*k.dst = pub
	}
	if err := canon.ValidHex(d.FundingTxid, 32); err != nil {
		return channel.Leg{}, fmt.Errorf("%w: funding_txid: %v", ErrDescriptor, err)
	}
	txid, err := chainhash.NewHashFromHex(d.FundingTxid)
	if err != nil {
		return channel.Leg{}, fmt.Errorf("%w: funding_txid: %v", ErrDescriptor, err)
	}
	switch {
	case d.Leg == 0:
		return channel.Leg{}, fmt.Errorf("%w: leg 0", ErrDescriptor)
	case d.DepositSat < 1 || d.DepositSat > contract.MaxMoneySat || d.SettleFeeSat >= d.DepositSat:
		return channel.Leg{}, fmt.Errorf("%w: deposit %d fee %d", ErrDescriptor, d.DepositSat, d.SettleFeeSat)
	case d.RefundLockTime == 0 || d.RefundLockTime >= labchain.LockTimeThreshold:
		return channel.Leg{}, fmt.Errorf("%w: refund lock time %d", ErrDescriptor, d.RefundLockTime)
	case d.SettledBase > contract.MaxMoneySat:
		return channel.Leg{}, fmt.Errorf("%w: settled base", ErrDescriptor)
	}
	v.commit(n)
	return channel.Leg{
		Index: d.Leg, Keys: lk, Outpoint: transaction.Outpoint{Txid: *txid, Index: d.FundingVout},
		DepositSat: d.DepositSat, SettleFeeSat: d.SettleFeeSat, RefundLockTime: d.RefundLockTime, SettledBase: d.SettledBase,
	}, nil
}

// VerifyWindow authenticates a KeyWindow and returns its settlement keys by
// seq and its close key, every key through the strict gate. It refuses a
// window whose close key is one of its settlement keys, or differs from the
// close key of a window accepted before (one close key per channel). The
// counter advances only on success.
func (v *DescVerifier) VerifyWindow(sd *SignedDoc) (map[uint32]*ec.PublicKey, *ec.PublicKey, error) {
	var w KeyWindow
	n, err := v.open(sd, TypeKeyWindow, &w)
	if err != nil {
		return nil, nil, err
	}
	if w.FirstSeq == 0 || len(w.Keys) == 0 || len(w.Keys) > MaxKeyWindow || uint64(w.FirstSeq)+uint64(len(w.Keys)) > 0xFFFFFFFF {
		return nil, nil, fmt.Errorf("%w: window of %d from seq %d", ErrDescriptor, len(w.Keys), w.FirstSeq)
	}
	closeKey, err := keys.ParsePubKeyHex(w.CloseKey)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: close key: %w", ErrDescriptor, err)
	}
	out := make(map[uint32]*ec.PublicKey, len(w.Keys))
	for i, h := range w.Keys {
		pub, err := keys.ParsePubKeyHex(h)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: key %d: %w", ErrDescriptor, i, err)
		}
		if h == w.CloseKey {
			return nil, nil, fmt.Errorf("%w: key %d is the close key", ErrDescriptor, i)
		}
		out[w.FirstSeq+uint32(i)] = pub
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closeKey != nil && !v.closeKey.IsEqual(closeKey) {
		return nil, nil, fmt.Errorf("%w: close key differs from the channel's", ErrDescriptor)
	}
	v.closeKey = closeKey
	if n > v.counter {
		v.counter = n
	}
	return out, closeKey, nil
}

// NewKeyWindow derives count settlement keys from first, and the close key,
// as the payee d (the key holder: claim in bound mode).
func NewKeyWindow(d keys.Deriver, payer *ec.PublicKey, ch keys.ChannelID, counter uint64, first uint32, count int) (*KeyWindow, error) {
	if first == 0 || count < 1 || count > MaxKeyWindow || uint64(first)+uint64(count) > 0xFFFFFFFF {
		return nil, fmt.Errorf("%w: window of %d from %d", ErrDescriptor, count, first)
	}
	ck, err := keys.PayeeCloseKey(d, payer, ch)
	if err != nil {
		return nil, err
	}
	w := &KeyWindow{ChannelID: ch.String(), CloseKey: keys.PubKeyHex(ck), Counter: counter, FirstSeq: first, Type: TypeKeyWindow, Keys: make([]string, count)}
	for i := range count {
		k, err := keys.PayeeSettlementKey(d, payer, ch, first+uint32(i))
		if err != nil {
			return nil, err
		}
		w.Keys[i] = keys.PubKeyHex(k)
	}
	return w, nil
}
