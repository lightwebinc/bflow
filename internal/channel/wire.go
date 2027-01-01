package channel

import (
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
)

// Body bounds (not frozen). Every decoder checks the document's
// length before it parses, and each hex field's length before it decodes.
const (
	// MaxRefundTxBytes bounds an unsigned refund (one input, one output:
	// about 85 bytes).
	MaxRefundTxBytes = 512
	// MaxSigBytes is the longest strict DER signature.
	MaxSigBytes = 72
	// MaxReasonLen bounds a CLOSE or COMMITMENT_RESULT reason.
	MaxReasonLen = 64
)

var (
	smallLimits  = canon.Limits{MaxBytes: 2048, MaxDepth: 2, MaxMembers: 16}
	fundedLimits = canon.Limits{MaxBytes: 2*settle.MaxBEEFBytes + 256, MaxDepth: 2, MaxMembers: 8}
)

func wireErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrWire, fmt.Sprintf(format, args...))
}

// hexField decodes a hex field of at most max bytes (exactly n when n >= 0).
func hexField(name, s string, n, max int) ([]byte, error) {
	if max >= 0 && len(s) > 2*max {
		return nil, wireErr("%s above %d bytes", name, max)
	}
	b, err := canon.DecodeHex(s, n)
	if err != nil {
		return nil, wireErr("%s: %v", name, err)
	}
	return b, nil
}

func hash32(name, s string) ([32]byte, error) {
	var h [32]byte
	b, err := hexField(name, s, 32, 32)
	if err != nil {
		return h, err
	}
	copy(h[:], b)
	return h, nil
}

// txid fields are in display order (reversed), as block explorers and ARC
// write them.
func txidField(name, s string) (chainhash.Hash, error) {
	if err := canon.ValidHex(s, 32); err != nil {
		return chainhash.Hash{}, wireErr("%s: %v", name, err)
	}
	h, err := chainhash.NewHashFromHex(s)
	if err != nil {
		return chainhash.Hash{}, wireErr("%s: %v", name, err)
	}
	return *h, nil
}

func sigField(name, s string) ([]byte, error) {
	b, err := hexField(name, s, -1, MaxSigBytes)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 {
		return nil, wireErr("%s is empty", name)
	}
	return b, nil
}

// validReason: [a-z0-9_-], 1 to MaxReasonLen bytes, starting with a letter.
func validReason(s string) bool {
	if len(s) == 0 || len(s) > MaxReasonLen || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// ReasonToken is text as a CLOSE may carry it: an operator's words, or a
// station's own, in the token's letters (validReason).
func ReasonToken(text string) string {
	b := make([]byte, 0, len(text))
	for _, c := range []byte(strings.ToLower(text)) {
		ok := c >= 'a' && c <= 'z' || len(b) > 0 && (c >= '0' && c <= '9' || c == '_' || c == '-')
		if !ok && (len(b) == 0 || b[len(b)-1] == '_') {
			continue
		}
		if !ok {
			c = '_'
		}
		b = append(b, c)
	}
	t := strings.TrimRight(string(b[:min(len(b), MaxReasonLen)]), "_")
	if t == "" {
		return "closed"
	}
	return t
}

type openWire struct {
	ContractHash   string `json:"contract_hash"`
	DepositSat     uint64 `json:"deposit_sat"`
	FundingTxid    string `json:"funding_txid"`
	FundingVout    uint32 `json:"funding_vout"`
	Leg            uint32 `json:"leg"`
	PayerRefundSig string `json:"payer_refund_sig"`
	ReanchorOf     uint32 `json:"reanchor_of"`
	RefundLocktime uint32 `json:"refund_locktime"`
	RefundTx       string `json:"refund_tx"`
	SettleFeeSat   uint64 `json:"settle_fee_sat"`
}

// Encode writes CHANNEL_OPEN's canonical body.
func (o *Open) Encode() ([]byte, error) {
	if len(o.RefundTx) > MaxRefundTxBytes || len(o.PayerRefundSig) > MaxSigBytes {
		return nil, wireErr("open field above its bound")
	}
	return canon.Marshal(openWire{
		ContractHash: fmt.Sprintf("%x", o.ContractHash[:]), DepositSat: o.DepositSat,
		FundingTxid: o.FundingOutpoint.Txid.String(), FundingVout: o.FundingOutpoint.Index,
		Leg: o.Leg, PayerRefundSig: fmt.Sprintf("%x", o.PayerRefundSig), ReanchorOf: o.ReanchorOf, RefundLocktime: o.RefundLockTime,
		RefundTx: fmt.Sprintf("%x", o.RefundTx), SettleFeeSat: o.SettleFeeSat,
	})
}

// DecodeOpen reads a canonical CHANNEL_OPEN body.
func DecodeOpen(b []byte) (*Open, error) {
	var w openWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("open: %v", err)
	}
	o := &Open{DepositSat: w.DepositSat, Leg: w.Leg, RefundLockTime: w.RefundLocktime, SettleFeeSat: w.SettleFeeSat, ReanchorOf: w.ReanchorOf}
	if o.ReanchorOf != 0 && (o.Leg != o.ReanchorOf+1 || w.FundingVout != ReanchorVout) {
		return nil, wireErr("reanchor_of %d with leg %d and funding_vout %d", o.ReanchorOf, o.Leg, w.FundingVout)
	}
	var err error
	if o.ContractHash, err = hash32("contract_hash", w.ContractHash); err != nil {
		return nil, err
	}
	txid, err := txidField("funding_txid", w.FundingTxid)
	if err != nil {
		return nil, err
	}
	o.FundingOutpoint = transaction.Outpoint{Txid: txid, Index: w.FundingVout}
	if o.PayerRefundSig, err = sigField("payer_refund_sig", w.PayerRefundSig); err != nil {
		return nil, err
	}
	if o.RefundTx, err = hexField("refund_tx", w.RefundTx, -1, MaxRefundTxBytes); err != nil {
		return nil, err
	}
	return o, nil
}

type openAckWire struct {
	Leg            uint32 `json:"leg"`
	PayeeRefundSig string `json:"payee_refund_sig"`
}

// Encode writes CHANNEL_OPEN_ACK's canonical body.
func (a *OpenAck) Encode() ([]byte, error) {
	if len(a.PayeeRefundSig) > MaxSigBytes {
		return nil, wireErr("signature above its bound")
	}
	return canon.Marshal(openAckWire{Leg: a.Leg, PayeeRefundSig: fmt.Sprintf("%x", a.PayeeRefundSig)})
}

// DecodeOpenAck reads a canonical CHANNEL_OPEN_ACK body.
func DecodeOpenAck(b []byte) (*OpenAck, error) {
	var w openAckWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("open ack: %v", err)
	}
	sig, err := sigField("payee_refund_sig", w.PayeeRefundSig)
	if err != nil {
		return nil, err
	}
	return &OpenAck{Leg: w.Leg, PayeeRefundSig: sig}, nil
}

type fundedWire struct {
	AtomicBEEF string `json:"atomic_beef"`
	Leg        uint32 `json:"leg"`
}

// Encode writes CHANNEL_FUNDED's canonical body.
func (f *Funded) Encode() ([]byte, error) {
	if len(f.AtomicBEEF) > settle.MaxBEEFBytes {
		return nil, wireErr("atomic_beef above %d bytes", settle.MaxBEEFBytes)
	}
	return canon.Marshal(fundedWire{AtomicBEEF: fmt.Sprintf("%x", f.AtomicBEEF), Leg: f.Leg})
}

// DecodeFunded reads a canonical CHANNEL_FUNDED body.
func DecodeFunded(b []byte) (*Funded, error) {
	var w fundedWire
	if err := canon.Unmarshal(b, fundedLimits, &w); err != nil {
		return nil, wireErr("funded: %v", err)
	}
	beef, err := hexField("atomic_beef", w.AtomicBEEF, -1, settle.MaxBEEFBytes)
	if err != nil {
		return nil, err
	}
	return &Funded{Leg: w.Leg, AtomicBEEF: beef}, nil
}

type commitmentWire struct {
	ChannelID        string `json:"channel_id"`
	CumulativeSat    uint64 `json:"cumulative_sat"`
	Leg              uint32 `json:"leg"`
	PayerSig         string `json:"payer_sig"`
	Seq              uint32 `json:"seq"`
	UsageSummaryHash string `json:"usage_summary_hash"`
}

// Encode writes COMMITMENT's canonical body.
func (c *Commitment) Encode() ([]byte, error) {
	if len(c.PayerSig) > MaxSigBytes {
		return nil, wireErr("signature above its bound")
	}
	return canon.Marshal(commitmentWire{
		ChannelID: c.Channel.String(), CumulativeSat: c.CumulativeSat, Leg: c.Leg,
		PayerSig: fmt.Sprintf("%x", c.PayerSig), Seq: c.Seq, UsageSummaryHash: fmt.Sprintf("%x", c.SummaryHash[:]),
	})
}

// DecodeCommitment reads a canonical COMMITMENT body.
func DecodeCommitment(b []byte) (*Commitment, error) {
	var w commitmentWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("commitment: %v", err)
	}
	id, err := keys.ParseChannelID(w.ChannelID)
	if err != nil {
		return nil, wireErr("channel_id: %v", err)
	}
	c := &Commitment{Channel: id, CumulativeSat: w.CumulativeSat, Leg: w.Leg, Seq: w.Seq}
	if c.SummaryHash, err = hash32("usage_summary_hash", w.UsageSummaryHash); err != nil {
		return nil, err
	}
	if c.PayerSig, err = sigField("payer_sig", w.PayerSig); err != nil {
		return nil, err
	}
	return c, nil
}

type resultWire struct {
	Reason string `json:"reason"`
	Seq    uint32 `json:"seq"`
}

// Encode writes COMMITMENT_RESULT's canonical body.
func (r *CommitmentResult) Encode() ([]byte, error) {
	if !validReason(r.Reason) {
		return nil, wireErr("reason %q", r.Reason)
	}
	return canon.Marshal(resultWire{Reason: r.Reason, Seq: r.Seq})
}

// DecodeCommitmentResult reads a canonical COMMITMENT_RESULT body.
func DecodeCommitmentResult(b []byte) (*CommitmentResult, error) {
	var w resultWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("result: %v", err)
	}
	if !validReason(w.Reason) {
		return nil, wireErr("reason is not a token")
	}
	return &CommitmentResult{Seq: w.Seq, Reason: w.Reason}, nil
}

// ResultOf is the COMMITMENT_RESULT for an Accept outcome.
func ResultOf(seq uint32, err error) *CommitmentResult {
	if err == nil {
		return &CommitmentResult{Seq: seq, Reason: ResultAccepted}
	}
	r := Reason(err)
	if r == "" {
		r = "invalid"
	}
	return &CommitmentResult{Seq: seq, Reason: r}
}

type settleIntentWire struct {
	Leg uint32 `json:"leg"`
}

// Encode writes SETTLE_INTENT's canonical body.
func (s *SettleIntent) Encode() ([]byte, error) { return canon.Marshal(settleIntentWire{Leg: s.Leg}) }

// DecodeSettleIntent reads a canonical SETTLE_INTENT body.
func DecodeSettleIntent(b []byte) (*SettleIntent, error) {
	var w settleIntentWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("settle intent: %v", err)
	}
	return &SettleIntent{Leg: w.Leg}, nil
}

type legSettledWire struct {
	Leg        uint32 `json:"leg"`
	Seq        uint32 `json:"seq"`
	Txid       string `json:"txid"`
	RefundTxid string `json:"refund_txid,omitempty"`
	RefundSat  uint64 `json:"refund_sat,omitempty"`
	LateSat    uint64 `json:"late_sat,omitempty"`
}

// Encode writes LEG_SETTLED's canonical body.
func (s *LegSettled) Encode() ([]byte, error) {
	w := legSettledWire{Leg: s.Leg, Seq: s.Seq, Txid: s.Txid.String(), LateSat: s.LateSat}
	if s.RefundSat != 0 {
		w.RefundTxid, w.RefundSat = s.RefundTxid.String(), s.RefundSat
	}
	return canon.Marshal(w)
}

// DecodeLegSettled reads a canonical LEG_SETTLED body.
func DecodeLegSettled(b []byte) (*LegSettled, error) {
	var w legSettledWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("leg settled: %v", err)
	}
	txid, err := txidField("txid", w.Txid)
	if err != nil {
		return nil, err
	}
	if (w.Seq == 0) != (txid == chainhash.Hash{}) {
		return nil, wireErr("seq 0 goes with a zero txid, and only it")
	}
	if w.LateSat > contract.MaxMoneySat {
		return nil, wireErr("leg settled: late_sat above the money supply")
	}
	m := &LegSettled{Leg: w.Leg, Seq: w.Seq, Txid: txid, LateSat: w.LateSat}
	if w.RefundSat != 0 || w.RefundTxid != "" {
		if m.RefundTxid, err = txidField("refund_txid", w.RefundTxid); err != nil {
			return nil, err
		}
		if w.RefundSat == 0 || m.RefundTxid == (chainhash.Hash{}) || w.RefundSat > contract.MaxMoneySat {
			return nil, wireErr("a credit refund names a transaction and an amount, on a settlement")
		}
		m.RefundSat = w.RefundSat
	}
	return m, nil
}

type creditReturnedWire struct {
	Leg        uint32 `json:"leg"`
	N          uint32 `json:"n"`
	RefundTxid string `json:"refund_txid"`
	RefundSat  uint64 `json:"refund_sat"`
	Late       bool   `json:"late,omitempty"`
}

// Encode writes CREDIT_RETURNED's canonical body.
func (c *CreditReturned) Encode() ([]byte, error) {
	return canon.Marshal(creditReturnedWire{Leg: c.Leg, N: c.N, RefundTxid: c.RefundTxid.String(), RefundSat: c.RefundSat, Late: c.Late})
}

// DecodeCreditReturned reads a canonical CREDIT_RETURNED body.
func DecodeCreditReturned(b []byte) (*CreditReturned, error) {
	var w creditReturnedWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("credit returned: %v", err)
	}
	txid, err := txidField("refund_txid", w.RefundTxid)
	if err != nil {
		return nil, err
	}
	if w.Leg == 0 || w.N == 0 || txid == (chainhash.Hash{}) || w.RefundSat == 0 || w.RefundSat > contract.MaxMoneySat {
		return nil, wireErr("credit returned names a leg, a return number, a transaction and an amount")
	}
	return &CreditReturned{Leg: w.Leg, N: w.N, RefundTxid: txid, RefundSat: w.RefundSat, Late: w.Late}, nil
}

type closeWire struct {
	FinalPeriod uint64 `json:"final_period,omitempty"`
	Reason      string `json:"reason"`
}

// Encode writes CLOSE's canonical body.
func (c *Close) Encode() ([]byte, error) {
	if !validReason(c.Reason) {
		return nil, wireErr("reason %q", c.Reason)
	}
	return canon.Marshal(closeWire{Reason: c.Reason, FinalPeriod: c.FinalPeriod})
}

// DecodeClose reads a canonical CLOSE body.
func DecodeClose(b []byte) (*Close, error) {
	var w closeWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("close: %v", err)
	}
	if !validReason(w.Reason) {
		return nil, wireErr("reason is not a token")
	}
	return &Close{Reason: w.Reason, FinalPeriod: w.FinalPeriod}, nil
}

// MaxNetBEEFBytes bounds a NET_SETTLEMENT's Atomic BEEF: the transaction
// (64 wallet inputs fit well within half of it) and its Merkle proof.
const MaxNetBEEFBytes = 64 << 10

var netLimits = canon.Limits{MaxBytes: 2*MaxNetBEEFBytes + 256, MaxDepth: 2, MaxMembers: 8}

type netSettlementWire struct {
	Beef   string `json:"beef"`
	Period uint64 `json:"period"`
}

// Encode writes NET_SETTLEMENT's canonical body.
func (n *NetSettlement) Encode() ([]byte, error) {
	if n.Period < 1 || len(n.Beef) == 0 || len(n.Beef) > MaxNetBEEFBytes {
		return nil, wireErr("net settlement period %d, %d bytes", n.Period, len(n.Beef))
	}
	return canon.Marshal(netSettlementWire{Period: n.Period, Beef: hex.EncodeToString(n.Beef)})
}

// DecodeNetSettlement reads a canonical NET_SETTLEMENT body.
func DecodeNetSettlement(b []byte) (*NetSettlement, error) {
	var w netSettlementWire
	if err := canon.Unmarshal(b, netLimits, &w); err != nil {
		return nil, wireErr("net settlement: %v", err)
	}
	if w.Period < 1 {
		return nil, wireErr("net settlement period 0")
	}
	beef, err := hexField("beef", w.Beef, -1, MaxNetBEEFBytes)
	if err != nil {
		return nil, err
	}
	if len(beef) == 0 {
		return nil, wireErr("net settlement without BEEF")
	}
	return &NetSettlement{Period: w.Period, Beef: beef}, nil
}

type netAckWire struct {
	CreditSat uint64 `json:"credit_sat,omitempty"`
	Period    uint64 `json:"period"`
	Txid      string `json:"txid"`
}

// Encode writes NET_ACK's canonical body (credit_sat absent when 0).
func (n *NetAck) Encode() ([]byte, error) {
	return canon.Marshal(netAckWire{CreditSat: n.CreditSat, Period: n.Period, Txid: n.Txid.String()})
}

// DecodeNetAck reads a canonical NET_ACK body.
func DecodeNetAck(b []byte) (*NetAck, error) {
	var w netAckWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("net ack: %v", err)
	}
	txid, err := txidField("txid", w.Txid)
	if err != nil {
		return nil, err
	}
	if w.Period < 1 {
		return nil, wireErr("net ack period 0")
	}
	if w.CreditSat > contract.MaxMoneySat {
		return nil, wireErr("net ack credit_sat above the money supply")
	}
	return &NetAck{Period: w.Period, Txid: txid, CreditSat: w.CreditSat}, nil
}

// MaxNetRefusedReason bounds NET_REFUSED's reason (UTF-8 bytes).
const MaxNetRefusedReason = 256

type netRefusedWire struct {
	Period uint64 `json:"period"`
	Reason string `json:"reason"`
	Txid   string `json:"txid"`
}

// Encode writes NET_REFUSED's canonical body; a reason past
// MaxNetRefusedReason bytes is cut there.
func (n *NetRefused) Encode() ([]byte, error) {
	if n.Period < 1 {
		return nil, wireErr("net refused period 0")
	}
	r := n.Reason
	if len(r) > MaxNetRefusedReason {
		r = strings.ToValidUTF8(r[:MaxNetRefusedReason], "")
	}
	return canon.Marshal(netRefusedWire{Period: n.Period, Reason: r, Txid: n.Txid.String()})
}

// DecodeNetRefused reads a canonical NET_REFUSED body.
func DecodeNetRefused(b []byte) (*NetRefused, error) {
	var w netRefusedWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("net refused: %v", err)
	}
	txid, err := txidField("txid", w.Txid)
	if err != nil {
		return nil, err
	}
	if w.Period < 1 {
		return nil, wireErr("net refused period 0")
	}
	if len(w.Reason) > MaxNetRefusedReason || !utf8.ValidString(w.Reason) {
		return nil, wireErr("net refused reason")
	}
	return &NetRefused{Period: w.Period, Txid: txid, Reason: w.Reason}, nil
}

type netCreditOwedWire struct {
	CreditSat   uint64 `json:"credit_sat"`
	FinalPeriod uint64 `json:"final_period"`
	ReturnedSat uint64 `json:"returned_sat"`
	UsedSat     uint64 `json:"used_sat"`
}

// Encode writes NET_CREDIT_OWED's canonical body.
func (n *NetCreditOwed) Encode() ([]byte, error) {
	return canon.Marshal(netCreditOwedWire{CreditSat: n.CreditSat, FinalPeriod: n.FinalPeriod, ReturnedSat: n.ReturnedSat, UsedSat: n.UsedSat})
}

// DecodeNetCreditOwed reads a canonical NET_CREDIT_OWED body: used and
// returned together are at most the credit.
func DecodeNetCreditOwed(b []byte) (*NetCreditOwed, error) {
	var w netCreditOwedWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("net credit owed: %v", err)
	}
	if w.FinalPeriod < 1 || w.CreditSat > contract.MaxMoneySat || w.UsedSat > w.CreditSat || w.ReturnedSat > w.CreditSat-w.UsedSat {
		return nil, wireErr("net credit owed: a final period, and used and returned within the credit")
	}
	return &NetCreditOwed{FinalPeriod: w.FinalPeriod, CreditSat: w.CreditSat, UsedSat: w.UsedSat, ReturnedSat: w.ReturnedSat}, nil
}

type netCreditReturnedWire struct {
	N         uint32 `json:"n"`
	ReturnSat uint64 `json:"return_sat"`
	Txid      string `json:"txid"`
}

// Encode writes NET_CREDIT_RETURNED's canonical body.
func (n *NetCreditReturned) Encode() ([]byte, error) {
	return canon.Marshal(netCreditReturnedWire{N: n.N, ReturnSat: n.ReturnSat, Txid: n.Txid.String()})
}

// DecodeNetCreditReturned reads a canonical NET_CREDIT_RETURNED body.
func DecodeNetCreditReturned(b []byte) (*NetCreditReturned, error) {
	var w netCreditReturnedWire
	if err := canon.Unmarshal(b, smallLimits, &w); err != nil {
		return nil, wireErr("net credit returned: %v", err)
	}
	txid, err := txidField("txid", w.Txid)
	if err != nil {
		return nil, err
	}
	if w.N == 0 || txid == (chainhash.Hash{}) || w.ReturnSat == 0 || w.ReturnSat > contract.MaxMoneySat {
		return nil, wireErr("net credit returned names a return number, a transaction and an amount")
	}
	return &NetCreditReturned{N: w.N, Txid: txid, ReturnSat: w.ReturnSat}, nil
}
