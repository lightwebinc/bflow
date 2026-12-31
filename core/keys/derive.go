package keys

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/pushdrop"

	"github.com/lightwebinc/bflow/core/canon"
)

// ProtocolName is the BRC-43 protocol name (docs/protocol.md "Payment
// addresses"; frozen at first publish).
const ProtocolName = "metered channel"

// Protocol is the BRC-43 protocol id [2, "metered channel"].
var Protocol = wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryAppAndCounterparty, Protocol: ProtocolName}

// Invoice is the BRC-43 invoice number for keyID: "2-metered channel-<keyID>".
func Invoice(keyID string) string { return "2-" + ProtocolName + "-" + keyID }

// ChannelID is 32 random bytes chosen by the proposer. Every key
// id and lane replay counter is scoped by it, so it must be unique per
// counterparty; the registry that enforces that belongs to internal/channel.
type ChannelID [32]byte

// NewChannelID draws a channel id from crypto/rand.
func NewChannelID() (ChannelID, error) {
	var c ChannelID
	if _, err := rand.Read(c[:]); err != nil {
		return ChannelID{}, fmt.Errorf("keys: channel id: %w", err)
	}
	return c, nil
}

// ParseChannelID reads 64 lowercase hex characters.
func ParseChannelID(s string) (ChannelID, error) {
	b, err := canon.DecodeHex(s, 32)
	if err != nil {
		return ChannelID{}, fmt.Errorf("keys: channel id: %w", err)
	}
	var c ChannelID
	copy(c[:], b)
	return c, nil
}

// String is the channel id's lowercase hex.
func (c ChannelID) String() string { return fmt.Sprintf("%x", c[:]) }

// Key ids (frozen). Integers are decimal without leading zeros.

// SettlementKeyID is "<channel_id> <seq>": the payee's key for settlement
// output 0. seq is 1 to 0xFFFFFFFE; close (0xFFFFFFFF) pays
// CloseKeyID's key.
func SettlementKeyID(c ChannelID, seq uint32) string {
	return c.String() + " " + strconv.FormatUint(uint64(seq), 10)
}

// CloseKeyID is "<channel_id> close": the payee's key for the close
// commitment's output 0 (seq 0xFFFFFFFF). The close pays a freshly derived
// key, never a fixed output (the operator_output contract v3 no longer
// carries), so no address is reused. It is never a settlement key id, whose
// last word is a decimal seq.
func CloseKeyID(c ChannelID) string { return c.String() + " close" }

// FundKeyID is "<channel_id> fund <leg>": each party's 2-of-2 key, on its own
// base key.
func FundKeyID(c ChannelID, leg uint32) string {
	return c.String() + " fund " + strconv.FormatUint(uint64(leg), 10)
}

// ChangeKeyID is "<channel_id> change <leg>": the payer's commitment output 1.
func ChangeKeyID(c ChannelID, leg uint32) string {
	return c.String() + " change " + strconv.FormatUint(uint64(leg), 10)
}

// RefundKeyID is "<channel_id> refund <leg>": the payer's refund output.
func RefundKeyID(c ChannelID, leg uint32) string {
	return c.String() + " refund " + strconv.FormatUint(uint64(leg), 10)
}

// CreditKeyID is "<channel_id> credit <leg>": the payee's own key for the
// change of a credit refund it makes when it settles leg (the payer's
// unused prepaid credit goes back to the payer's own "<channel_id>
// credit-refund <leg>" key, CreditRefundKeyID). Its own word "credit" keeps
// it apart from every other key id.
func CreditKeyID(c ChannelID, leg uint32) string {
	return c.String() + " credit " + strconv.FormatUint(uint64(leg), 10)
}

// CreditRefundKeyID is "<channel_id> credit-refund <leg>": the payer's key
// for the unused prepaid credit a payee returns when it settles leg.
// It is not the leg's deposit refund key (RefundKeyID): a leg ended with
// nothing settled on it has both its deposit refund and a credit refund on
// chain, and no transaction but a credit refund ever pays this key.
func CreditRefundKeyID(c ChannelID, leg uint32) string {
	return c.String() + " credit-refund " + strconv.FormatUint(uint64(leg), 10)
}

// CreditOwedKeyID is "<channel_id> credit-owed <leg> <n>": the payer's key
// for the n-th return (n from 1) of prepaid credit of leg that the payee
// could not return when it settled the leg (no credit is kept for
// good). Only an owed credit return pays it, and each n pays one return:
// neither the deposit refund key nor the credit refund key is ever one.
func CreditOwedKeyID(c ChannelID, leg, n uint32) string {
	return c.String() + " credit-owed " + strconv.FormatUint(uint64(leg), 10) + " " + strconv.FormatUint(uint64(n), 10)
}

// CreditOwedChangeKeyID is "<channel_id> credit-owed-change <leg> <n>": the
// payee's key for its change of the n-th owed credit return of leg.
func CreditOwedChangeKeyID(c ChannelID, leg, n uint32) string {
	return c.String() + " credit-owed-change " + strconv.FormatUint(uint64(leg), 10) + " " + strconv.FormatUint(uint64(n), 10)
}

// CreditOwedBumpKeyID is "<channel_id> credit-owed-bump <leg> <n>": the
// payee's key for output 0 of the child that bumps the n-th owed credit
// return of leg (it spends that return's change).
func CreditOwedBumpKeyID(c ChannelID, leg, n uint32) string {
	return c.String() + " credit-owed-bump " + strconv.FormatUint(uint64(leg), 10) + " " + strconv.FormatUint(uint64(n), 10)
}

// PayerOwedKey is the payer's own key for the n-th owed credit return of
// leg (CreditOwedKeyID).
func PayerOwedKey(payer Deriver, payee *ec.PublicKey, c ChannelID, leg, n uint32) (*ec.PublicKey, error) {
	if payee == nil {
		return nil, errors.New("keys: nil payee key")
	}
	return payer.DerivePublicKey(CreditOwedKeyID(c, leg, n), Other(payee), true)
}

// PayerOwedKeyByPayee is that key as the payee computes it.
func PayerOwedKeyByPayee(payee Deriver, payer *ec.PublicKey, c ChannelID, leg, n uint32) (*ec.PublicKey, error) {
	if payer == nil {
		return nil, errors.New("keys: nil payer key")
	}
	return payee.DerivePublicKey(CreditOwedKeyID(c, leg, n), Other(payer), false)
}

// NetKeyID is "<channel_id> net <period>": the net payee's key for a net
// settlement's output 0 (sovereign net-settle, docs/protocol.md "Net
// settlement (sovereign)"), the channel id being the net payer's own
// half-channel. Its own word "net" keeps it apart from every settlement key
// id (whose last word is a decimal seq) and from the close, fund, change and
// refund key ids, and the period makes it new every period: no address is
// reused.
func NetKeyID(c ChannelID, period uint64) string {
	return c.String() + " net " + strconv.FormatUint(period, 10)
}

// MaxNetTries bounds the tries (coins) of one net period: the first and
// at most three re-pays (docs/protocol.md "Net settlement (sovereign)").
const MaxNetTries = 4

// NetTryKeyID is the net payee's key for output 0 of try t of a net period:
// NetKeyID for the first try (t 0 or 1), "<channel_id> net <period> <t>"
// for a re-pay (t 2 to MaxNetTries), so two tries that both mine never pay
// one address.
func NetTryKeyID(c ChannelID, period uint64, t int) string {
	if t <= 1 {
		return NetKeyID(c, period)
	}
	return NetKeyID(c, period) + " " + strconv.Itoa(t)
}

// NetReturnKeyID is "<channel_id> net-return <n>": the owed station's key
// for the n-th return (n from 1) of credit still open after a version 5
// channel's final period, the channel id being that of the half on which
// the owed station pays. Only a credit return pays it.
func NetReturnKeyID(c ChannelID, n uint32) string {
	return c.String() + " net-return " + strconv.FormatUint(uint64(n), 10)
}

// NetReturnKey is the owed station's own key of return n (NetReturnKeyID).
func NetReturnKey(owed Deriver, owing *ec.PublicKey, c ChannelID, n uint32) (*ec.PublicKey, error) {
	if owing == nil {
		return nil, errors.New("keys: nil owing key")
	}
	return owed.DerivePublicKey(NetReturnKeyID(c, n), Other(owing), true)
}

// NetReturnKeyByOwing is that key as the owing station computes it.
func NetReturnKeyByOwing(owing Deriver, owed *ec.PublicKey, c ChannelID, n uint32) (*ec.PublicKey, error) {
	if owed == nil {
		return nil, errors.New("keys: nil owed key")
	}
	return owing.DerivePublicKey(NetReturnKeyID(c, n), Other(owed), false)
}

// LaneKeyID is "<channel_id> lane": the sender's lane and descriptor signing
// key, counterparty anyone.
func LaneKeyID(c ChannelID) string { return c.String() + " lane" }

// Other names a specific counterparty.
func Other(pub *ec.PublicKey) wallet.Counterparty {
	return wallet.Counterparty{Type: wallet.CounterpartyTypeOther, Counterparty: pub}
}

// Anyone is the BRC-42 "anyone" counterparty (private key 1), which makes a
// derived key computable from the owner's identity key alone: bcommon's
// pushdrop.Anyone, the one explicit form (a zero-value Counterparty is
// defaulted differently by go-sdk).
func Anyone() wallet.Counterparty { return pushdrop.Anyone() }

// Deriver is the extension point where private keys live: a lab key in
// tests, a treasury signer or a BRC-100 wallet in production (its
// createSignature with hashToDirectlySign fits SignDigest). Every derivation
// is under Protocol. Implementations must be safe for concurrent use: the
// stations of a host share one, and a station derives key windows off its
// own lock.
type Deriver interface {
	// IdentityKey is the party's long-lived identity key; never on-chain.
	IdentityKey() *ec.PublicKey
	// DerivePublicKey derives under keyID with counterparty: forSelf true
	// gives this party's own derived key, false the counterparty's derived
	// key as this party computes it.
	DerivePublicKey(keyID string, counterparty wallet.Counterparty, forSelf bool) (*ec.PublicKey, error)
	// SignDigest signs a 32-byte digest with this party's key derived under
	// keyID and counterparty. The signature is low-S.
	SignDigest(keyID string, counterparty wallet.Counterparty, digest []byte) (*ec.Signature, error)
}

// LocalDeriver holds a root private key in process: the test lab key
// holder and the station's own key in sovereign mode.
type LocalDeriver struct {
	root *ec.PrivateKey
	kd   *wallet.KeyDeriver
}

var _ Deriver = (*LocalDeriver)(nil)

// NewLocalDeriver wraps root. A nil root is refused: go-sdk would silently
// substitute the public "anyone" key.
func NewLocalDeriver(root *ec.PrivateKey) (*LocalDeriver, error) {
	if root == nil {
		return nil, errors.New("keys: nil root key")
	}
	return &LocalDeriver{root: root, kd: wallet.NewKeyDeriver(root)}, nil
}

// SessionWallet is the identity as go-sdk's wallet.Interface over the same
// root key (go-sdk's CompletedProtoWallet): what a BRC-103 session signs and
// checks its handshake and messages with. It is not part of Deriver; a
// station whose deriver lacks it cannot hold a BRC-103 session.
func (d *LocalDeriver) SessionWallet() (wallet.Interface, error) {
	return wallet.NewCompletedProtoWallet(d.root)
}

// IdentityKey implements Deriver.
func (d *LocalDeriver) IdentityKey() *ec.PublicKey { return d.kd.IdentityKey() }

// DerivePublicKey implements Deriver.
func (d *LocalDeriver) DerivePublicKey(keyID string, counterparty wallet.Counterparty, forSelf bool) (*ec.PublicKey, error) {
	return d.kd.DerivePublicKey(Protocol, keyID, counterparty, forSelf)
}

// DerivePrivateKey derives this party's private key under keyID. Only a
// holder of the root key can call it; it is not part of Deriver.
func (d *LocalDeriver) DerivePrivateKey(keyID string, counterparty wallet.Counterparty) (*ec.PrivateKey, error) {
	return d.kd.DerivePrivateKey(Protocol, keyID, counterparty)
}

// SignDigest implements Deriver.
func (d *LocalDeriver) SignDigest(keyID string, counterparty wallet.Counterparty, digest []byte) (*ec.Signature, error) {
	if len(digest) != 32 {
		return nil, fmt.Errorf("keys: digest is %d bytes, want 32", len(digest))
	}
	priv, err := d.DerivePrivateKey(keyID, counterparty)
	if err != nil {
		return nil, err
	}
	return priv.Sign(digest)
}

// AnyonePublicKey derives owner's key under keyID with counterparty anyone,
// from owner's identity key alone: what a verifier holding no private key
// computes (BRC-42 with the anyone private key 1). It is bcommon's
// pushdrop.Derivation.ExpectedLockingKey under Protocol, bcommon's
// reader-side derivation, which equals what owner's own deriver produces
// with counterparty anyone and forSelf. owner must already have passed
// ParsePubKey (every caller's key comes from the wire through the gate).
func AnyonePublicKey(owner *ec.PublicKey, keyID string) (*ec.PublicKey, error) {
	if owner == nil {
		return nil, errors.New("keys: nil owner key")
	}
	return pushdrop.Derivation{Protocol: Protocol, KeyID: keyID}.ExpectedLockingKey(owner)
}

// LegKeys are one funding leg's four public keys.
type LegKeys struct {
	PayerFund   *ec.PublicKey // first key of the 2-of-2
	PayeeFund   *ec.PublicKey // second key of the 2-of-2
	PayerChange *ec.PublicKey // commitment output 1
	PayerRefund *ec.PublicKey // refund output
	// PayerCredit is the payer's credit refund key (CreditRefundKeyID).
	PayerCredit *ec.PublicKey
}

// PayerLegKeys derives a leg's keys on the payer's side.
func PayerLegKeys(payer Deriver, payee *ec.PublicKey, c ChannelID, leg uint32) (LegKeys, error) {
	return legKeys(payer, payee, c, leg, true)
}

// PayeeLegKeys derives a leg's keys on the payee's side.
func PayeeLegKeys(payee Deriver, payer *ec.PublicKey, c ChannelID, leg uint32) (LegKeys, error) {
	return legKeys(payee, payer, c, leg, false)
}

func legKeys(self Deriver, other *ec.PublicKey, c ChannelID, leg uint32, selfIsPayer bool) (LegKeys, error) {
	if other == nil {
		return LegKeys{}, errors.New("keys: nil counterparty key")
	}
	cp := Other(other)
	// payerOwned derives a key on the payer's base key: forSelf on the payer's
	// side, the counterparty's key on the payee's side.
	payerOwned := func(id string) (*ec.PublicKey, error) { return self.DerivePublicKey(id, cp, selfIsPayer) }
	payeeOwned := func(id string) (*ec.PublicKey, error) { return self.DerivePublicKey(id, cp, !selfIsPayer) }
	var k LegKeys
	var err error
	if k.PayerFund, err = payerOwned(FundKeyID(c, leg)); err != nil {
		return LegKeys{}, err
	}
	if k.PayeeFund, err = payeeOwned(FundKeyID(c, leg)); err != nil {
		return LegKeys{}, err
	}
	if k.PayerChange, err = payerOwned(ChangeKeyID(c, leg)); err != nil {
		return LegKeys{}, err
	}
	if k.PayerRefund, err = payerOwned(RefundKeyID(c, leg)); err != nil {
		return LegKeys{}, err
	}
	if k.PayerCredit, err = payerOwned(CreditRefundKeyID(c, leg)); err != nil {
		return LegKeys{}, err
	}
	return k, nil
}

// PayeeSettlementKeyByPayer is the payee's settlement key for seq as the
// payer computes it (the sender derives the recipient's key).
func PayeeSettlementKeyByPayer(payer Deriver, payee *ec.PublicKey, c ChannelID, seq uint32) (*ec.PublicKey, error) {
	if payee == nil {
		return nil, errors.New("keys: nil payee key")
	}
	return payer.DerivePublicKey(SettlementKeyID(c, seq), Other(payee), false)
}

// PayeeSettlementKey is the payee's own settlement key for seq.
func PayeeSettlementKey(payee Deriver, payer *ec.PublicKey, c ChannelID, seq uint32) (*ec.PublicKey, error) {
	if payer == nil {
		return nil, errors.New("keys: nil payer key")
	}
	return payee.DerivePublicKey(SettlementKeyID(c, seq), Other(payer), true)
}

// PayeeNetKeyByPayer is the net payee's key "<channel_id> net <period>" as
// the net payer computes it.
func PayeeNetKeyByPayer(payer Deriver, payee *ec.PublicKey, c ChannelID, period uint64) (*ec.PublicKey, error) {
	if payee == nil {
		return nil, errors.New("keys: nil payee key")
	}
	return payer.DerivePublicKey(NetKeyID(c, period), Other(payee), false)
}

// PayeeNetTryKeyByPayer is the net payee's key of try t (NetTryKeyID) as
// the net payer computes it.
func PayeeNetTryKeyByPayer(payer Deriver, payee *ec.PublicKey, c ChannelID, period uint64, t int) (*ec.PublicKey, error) {
	if payee == nil {
		return nil, errors.New("keys: nil payee key")
	}
	return payer.DerivePublicKey(NetTryKeyID(c, period, t), Other(payee), false)
}

// PayeeNetTryKey is the net payee's own key of try t (NetTryKeyID).
func PayeeNetTryKey(payee Deriver, payer *ec.PublicKey, c ChannelID, period uint64, t int) (*ec.PublicKey, error) {
	if payer == nil {
		return nil, errors.New("keys: nil payer key")
	}
	return payee.DerivePublicKey(NetTryKeyID(c, period, t), Other(payer), true)
}

// PayeeNetKey is the net payee's own key "<channel_id> net <period>".
func PayeeNetKey(payee Deriver, payer *ec.PublicKey, c ChannelID, period uint64) (*ec.PublicKey, error) {
	if payer == nil {
		return nil, errors.New("keys: nil payer key")
	}
	return payee.DerivePublicKey(NetKeyID(c, period), Other(payer), true)
}

// PayeeCloseKeyByPayer is the payee's close key "<channel_id> close" as the
// payer computes it.
func PayeeCloseKeyByPayer(payer Deriver, payee *ec.PublicKey, c ChannelID) (*ec.PublicKey, error) {
	if payee == nil {
		return nil, errors.New("keys: nil payee key")
	}
	return payer.DerivePublicKey(CloseKeyID(c), Other(payee), false)
}

// PayeeCloseKey is the payee's own close key "<channel_id> close".
func PayeeCloseKey(payee Deriver, payer *ec.PublicKey, c ChannelID) (*ec.PublicKey, error) {
	if payer == nil {
		return nil, errors.New("keys: nil payer key")
	}
	return payee.DerivePublicKey(CloseKeyID(c), Other(payer), true)
}
