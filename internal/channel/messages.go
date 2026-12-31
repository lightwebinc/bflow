package channel

import (
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
)

// Lane message types this package owns (names are not frozen,
// they give way to BRC-103).
const (
	TypeOpen             = "CHANNEL_OPEN"
	TypeOpenAck          = "CHANNEL_OPEN_ACK"
	TypeFunded           = "CHANNEL_FUNDED"
	TypeCommitment       = "COMMITMENT"
	TypeCommitmentResult = "COMMITMENT_RESULT"
	TypeSettleIntent     = "SETTLE_INTENT"
	TypeLegSettled       = "LEG_SETTLED"
	TypeClose            = "CLOSE"
	// TypeCreditReturned names a later return of prepaid credit the payee
	// could not return when it settled a leg (CREDIT_RETURNED).
	TypeCreditReturned = "CREDIT_RETURNED"
	// TypeNetSettlement and TypeNetAck carry a sovereign net settlement
	// (contract v4 discipline net-settle): the net payer sends its mined
	// net transaction with its Merkle proof on its own half-channel's lane,
	// and the net payee acknowledges it once the proof checks against its
	// own headers and the period is on file as paid. NET_REFUSED is the net
	// payee's word that a proof does not check, or no longer does: the net
	// payer sends the current one.
	TypeNetSettlement = "NET_SETTLEMENT"
	TypeNetAck        = "NET_ACK"
	TypeNetRefused    = "NET_REFUSED"
	// TypeNetCreditOwed and TypeNetCreditReturned settle credit still open
	// once a version 5 channel's final period is final: the station that
	// owes it states what it owes (a signed statement the owed station
	// keeps as evidence) and returns it on chain to the owed station's
	// "<channel_id> net-return <n>" key, announcing each return once mined
	// to depth.
	TypeNetCreditOwed     = "NET_CREDIT_OWED"
	TypeNetCreditReturned = "NET_CREDIT_RETURNED"
)

// NetCreditOwed is NET_CREDIT_OWED {final_period, credit_sat, used_sat,
// returned_sat}: all the credit the sender counted for the receiver, what
// the receiver's payments used of it, and what the sender returned on
// chain. The rest is open.
type NetCreditOwed struct {
	FinalPeriod uint64
	CreditSat   uint64
	UsedSat     uint64
	ReturnedSat uint64
}

// NetCreditReturned is NET_CREDIT_RETURNED {n, txid, return_sat}: return n
// of open credit, mined to depth, pays return_sat at output 0.
type NetCreditReturned struct {
	N         uint32
	Txid      chainhash.Hash
	ReturnSat uint64
}

// Open is CHANNEL_OPEN (the protocol's, plus leg and settle_fee_sat): the
// payer's proposal of a funding leg. The funding transaction is signed but
// not broadcast; its txid is final, so the refund can spend it.
type Open struct {
	ContractHash    [32]byte
	Leg             uint32
	FundingOutpoint transaction.Outpoint
	DepositSat      uint64
	RefundLockTime  uint32
	RefundTx        []byte // unsigned refund transaction
	PayerRefundSig  []byte // strict DER over the refund's sighash, no sighash byte
	SettleFeeSat    uint64
	// ReanchorOf, when not 0, says the leg is output 1 of that leg's
	// re-anchor settlement (docs/protocol.md "Cooperative re-anchor"): the
	// funding outpoint is that settlement's, and no funding transaction is
	// sent.
	ReanchorOf uint32
}

// OpenAck is CHANNEL_OPEN_ACK: the payee's refund signature, after which the
// payer may broadcast the funding transaction.
type OpenAck struct {
	Leg            uint32
	PayeeRefundSig []byte
}

// Funded is CHANNEL_FUNDED: the funding transaction as Atomic BEEF, which the
// payee SPV-verifies with depth before it counts any commitment on the leg.
type Funded struct {
	Leg        uint32
	AtomicBEEF []byte
}

// Commitment is COMMITMENT (the protocol's fields plus leg). It carries
// no transaction: both sides rebuild it with BuildCommitmentTx.
type Commitment struct {
	Channel       keys.ChannelID
	Leg           uint32
	Seq           uint32
	CumulativeSat uint64
	SummaryHash   [32]byte
	PayerSig      []byte // strict DER, low S, no sighash byte (SIGHASH_ALL|FORKID)
}

// ResultAccepted is the COMMITMENT_RESULT reason of an accepted commitment.
const ResultAccepted = "accepted"

// CommitmentResult is COMMITMENT_RESULT: ResultAccepted or the refusal
// reason (Reason).
type CommitmentResult struct {
	Seq    uint32
	Reason string
}

// SettleIntent is SETTLE_INTENT: a trigger fired on leg.
type SettleIntent struct {
	Leg uint32
}

// LegSettled is LEG_SETTLED. Seq 0 with a zero Txid
// says the leg was frozen with nothing to settle (the payer's refund covers
// its deposit). RefundSat, when not 0, is the unused prepaid credit the
// payee returned with the settlement, paid to the payer's "<channel_id>
// credit-refund <leg>" key by RefundTxid: the payer counts the leg settled
// once both are on chain, at the settlement less the refund. With seq 0 the
// refund returns credit an earlier roll carried as this leg's base (a payer
// gone before it signed on the leg): the leg ends at its base less the
// refund. LateSat, when not 0, is what the payee took off the credit due
// back for late owed returns (CREDIT_RETURNED late: returned already while
// this leg's base still counted them).
type LegSettled struct {
	Leg        uint32
	Seq        uint32
	Txid       chainhash.Hash
	RefundTxid chainhash.Hash
	RefundSat  uint64
	LateSat    uint64
}

// CreditReturned is CREDIT_RETURNED {leg, n, refund_txid, refund_sat}: the
// payee returned refund_sat of prepaid credit it still owed on leg (credit
// it could not return when it settled the leg, CreditRec.OwedSat) in the
// transaction refund_txid, its n-th such return on the leg, which pays the
// payer's "<channel_id> credit-owed <leg> <n>" key. The payee sends it only
// once that transaction is mined to the contract's confirmation depth, and
// again on every new connection; the transaction on chain is what counts.
// Late: the return was mined only after the payee counter-signed the next
// leg on the old base (it waited past its bound): the payee keeps
// the leg's net where it is and takes the return off the next credit due
// back (LegSettled.LateSat), and the payer does the same.
type CreditReturned struct {
	Leg        uint32
	N          uint32
	RefundTxid chainhash.Hash
	RefundSat  uint64
	Late       bool
}

// NetSettlement is NET_SETTLEMENT {period, beef}: period's net
// transaction as Atomic BEEF (BRC-95) carrying its Merkle proof.
type NetSettlement struct {
	Period uint64
	Beef   []byte
}

// NetAck is NET_ACK {period, txid, credit_sat}: the net payee holds period
// as paid by the mined net transaction txid; or, with CreditSat, holds
// txid, a further try of a period already paid, as that much credit of the
// net payer, used against its later payments.
type NetAck struct {
	Period    uint64
	Txid      chainhash.Hash
	CreditSat uint64
}

// NetRefused is NET_REFUSED {period, txid, reason}: the net payee does not
// hold period as paid by txid: its proof does not check, or the block it
// named is no longer in the payee's headers. A hint only: only a proof
// moves the payee toward paid.
type NetRefused struct {
	Period uint64
	Txid   chainhash.Hash
	Reason string
}

// NET_REFUSED reasons. A net payer stops sending a transaction refused
// with a final reason (NetRefusalFinal); underpaid is the one that is not.
const (
	NetMalformed     = "malformed"        // step 1, 3 or 4 fails
	NetProofFailed   = "proof_failed"     // step 2 fails
	NetNotThisPeriod = "not_this_period"  // step 5 fails
	NetUnderpaid     = "underpaid"        // step 6 fails
	NetPaidByThisTry = "paid_by_this_try" // a credit proof of a version of the try that paid
	NetNotHeld       = "not_held"         // a credit proof past the period's evidence retention
	NetTryCredited   = "try_credited"     // a credit proof of another transaction of a credited try
)

// NetRefusalFinal reports whether reason is final: the payer stops sending
// the transaction. A reason outside the table is not final.
func NetRefusalFinal(reason string) bool {
	switch reason {
	case NetMalformed, NetProofFailed, NetNotThisPeriod, NetPaidByThisTry, NetNotHeld, NetTryCredited:
		return true
	}
	return false
}

// Close is CLOSE {reason}. On a net-settle half-channel a
// CLOSE with FinalPeriod set is a sovereign close notice: the payer closes
// once every period through FinalPeriod is paid, and the peer adopts that
// final period (station net.go). FinalPeriod 0 (absent on the wire) is the
// close itself.
type Close struct {
	Reason      string
	FinalPeriod uint64
}
