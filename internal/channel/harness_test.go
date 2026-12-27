package channel

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/settle"
)

func TestMain(m *testing.M) {
	// Commitments are verified at volume on the payee side: the native
	// backend where it is compiled in (-tags bdk), the pure-Go path otherwise.
	sigbackend.InstallBest()
	m.Run()
}

// Every number below is a labeled lab example, not a commercial term.
const (
	exDeposit   = 100_000
	exSettleFee = 300
	exRefundFee = 200
	exCap       = 10_000
)

func h32(s string) [32]byte { return sha256.Sum256([]byte(s)) }

// exampleContract is a bound-mode contract between the lab payer and the
// lab payee with an example prepay cap and the given confirmation depth.
func exampleContract(label string, depth uint64) *contract.Contract {
	id := h32("bflow lab channel " + label)
	ref := h32("example lab schedule")
	return &contract.Contract{
		Version:   contract.Version3,
		ChannelID: fmt.Sprintf("%x", id[:]),
		Arrangement: contract.Arrangement{
			Mode: contract.ModeBound, Discipline: contract.DisciplinePrepay,
			MeteredDirections: []string{contract.DirEgress, contract.DirIngress},
			BilledDirections:  []string{contract.DirEgress},
			LeafSchema:        contract.SchemaUsageV1, Subjects: []string{"cu_lab000000001"},
		},
		Parties: contract.Parties{
			Payer: contract.Party{IdentityKey: keys.PubKeyHex(keys.LabKey("payer").PubKey()), Role: "consumer"},
			Payee: contract.Party{IdentityKey: keys.PubKeyHex(keys.LabKey("payee").PubKey()), Role: "operator"},
		},
		Pricing: contract.Pricing{
			RateScheduleRef:      fmt.Sprintf("%x", ref[:]),
			RateScheduleSummary:  json.RawMessage(`{"example":"lab example rates, not commercial terms"}`),
			MinimumSettlementSat: 546, Rounding: contract.RoundingCeil,
		},
		Settlement: contract.Settlement{
			IntervalSec: 60, IntervalJitterPct: 20, LookaheadPeriods: 1, MaxUnsettledPeriods: 3,
			ConfirmationDepth: depth, ReconciliationToleranceBp: 100, PrepayCapSat: exCap,
		},
		Enforcement:   contract.Enforcement{LapseAction: contract.LapseThrottle, DelinquencyAction: "suspend", DisputeWindowSec: 3600},
		Segments:      []contract.Segment{},
		EffectiveFrom: "2026-09-28T00:00:00Z",
		ExpiresAt:     "2026-10-28T00:00:00Z",
	}
}

// summary is a stand-in for a reconciled usage summary n with rated floor
// (internal/summary produces and rates the real ones).
func summary(n int, floor uint64) Summary {
	return Summary{Hash: h32(fmt.Sprintf("summary %d", n)), UsageRoot: h32(fmt.Sprintf("root %d", n)), FloorSat: floor}
}

// emptySummary is the opening summary: no leaves, zero cumulatives.
func emptySummary() Summary { return summary(0, 0) }

type lab struct {
	t              *testing.T
	ctx            context.Context
	chain          *labchain.Chain
	c              *contract.Contract
	payerD, payeeD *keys.LocalDeriver
	payer          *Payer
	payee          *Payee
	clock          time.Time
	wallets        int
}

func newLab(t *testing.T, depth uint64) *lab {
	t.Helper()
	chain, err := labchain.New(labchain.Options{Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	l := &lab{
		t: t, ctx: context.Background(), chain: chain, c: exampleContract("1", depth),
		payerD: keys.LabDeriver("payer"), payeeD: keys.LabDeriver("payee"),
		clock: time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC),
	}
	if l.payer, err = NewPayer(l.c, l.payerD); err != nil {
		t.Fatal(err)
	}
	if l.payee, err = NewPayee(l.c, nil, l.payeeD, PayeePolicy{Now: l.now, Height: l.chain.Height}); err != nil {
		t.Fatal(err)
	}
	return l
}

func (l *lab) now() time.Time { return l.clock }

// wallet mints a lab UTXO for the payer's wallet.
func (l *lab) wallet(sats uint64) settle.WalletInput {
	l.t.Helper()
	l.wallets++
	id := fmt.Sprintf("lab wallet %d", l.wallets)
	pub, err := l.payerD.DerivePublicKey(id, keys.Anyone(), true)
	if err != nil {
		l.t.Fatal(err)
	}
	tx, err := l.chain.FundKey(pub, sats)
	if err != nil {
		l.t.Fatal(err)
	}
	return settle.WalletInput{Tx: tx, Vout: 0, KeyID: id, Counterparty: keys.Anyone()}
}

func (l *lab) openParams(lockAhead uint32) OpenParams {
	change, _ := settle.P2PKH(keys.LabKey("payer wallet change").PubKey())
	return OpenParams{
		DepositSat: exDeposit, SettleFeeSat: exSettleFee, RefundFeeSat: exRefundFee, FundingFeeSat: 100,
		RefundLockTime: l.chain.Height() + lockAhead, Inputs: []settle.WalletInput{l.wallet(exDeposit + 1_000)},
		ChangeLock: change,
	}
}

// open runs a leg's open handshake: CHANNEL_OPEN, CHANNEL_OPEN_ACK, then the
// payer broadcasts and mines the funding, and both sides check it at depth.
func (l *lab) open(lockAhead uint32) uint32 {
	l.t.Helper()
	o, err := l.payer.OpenLeg(l.openParams(lockAhead))
	if err != nil {
		l.t.Fatal(err)
	}
	ack, err := l.payee.AckOpen(o, l.chain.Height())
	if err != nil {
		l.t.Fatal(err)
	}
	if err := l.payer.HandleOpenAck(ack); err != nil {
		l.t.Fatal(err)
	}
	l.fund(o.Leg)
	return o.Leg
}

func (l *lab) fund(leg uint32) {
	l.t.Helper()
	ftx, err := l.payer.FundingTx(leg)
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := l.chain.SubmitAndMine(ftx); err != nil {
		l.t.Fatal(err)
	}
	if d := l.c.Settlement.ConfirmationDepth; d > 1 {
		_ = l.chain.MineEmpty(int(d - 1))
	}
	beef, err := l.chain.AtomicBEEF(*ftx.TxID())
	if err != nil {
		l.t.Fatal(err)
	}
	f, err := l.payer.MarkFunded(l.ctx, leg, beef, l.chain.Tracker())
	if err != nil {
		l.t.Fatal(err)
	}
	if err := l.payee.Funded(l.ctx, f, l.chain.Tracker()); err != nil {
		l.t.Fatal(err)
	}
}

// commit has the payer sign and the payee accept, failing the test on any
// refusal.
func (l *lab) commit(cum uint64, s Summary) *Commitment {
	l.t.Helper()
	cm, err := l.payer.Commit(cum, s)
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := l.payee.Accept(cm, s, nil); err != nil {
		l.t.Fatalf("accept seq %d: %v", cm.Seq, err)
	}
	l.clock = l.clock.Add(time.Minute)
	return cm
}

// forge signs an arbitrary commitment with the payer's real funding key,
// bypassing the Payer's own bounds, so a refusal test isolates one check.
func (l *lab) forge(leg Leg, seq uint32, cum uint64, s Summary) *Commitment {
	l.t.Helper()
	t, _ := TermsOf(l.c)
	var key *ec.PublicKey
	if seq == settle.SeqClose {
		key, _ = keys.PayeeCloseKeyByPayer(l.payerD, t.Payee, t.Channel)
	} else {
		key, _ = keys.PayeeSettlementKeyByPayer(l.payerD, t.Payee, t.Channel, seq)
	}
	cm, _ := l.forgeTo(leg, seq, cum, s, key, nil)
	return cm
}

// forgeTo signs a commitment with the payer's real funding key whose output
// 0 pays key, or the locking script lock when it is non-nil, and returns it
// with the transaction the payer signed.
func (l *lab) forgeTo(leg Leg, seq uint32, cum uint64, s Summary, key *ec.PublicKey, lock *script.Script) (*Commitment, *transaction.Transaction) {
	l.t.Helper()
	t, _ := TermsOf(l.c)
	if key == nil {
		key = keys.LabKey("placeholder").PubKey()
	}
	tx, err := BuildCommitmentTx(&t, &leg, seq, cum, s, key)
	if err != nil {
		l.t.Fatalf("forge: %v", err)
	}
	if lock != nil {
		tx.Outputs[0].LockingScript = lock
	}
	sig, err := signFund(l.payerD, t.Payee, t.Channel, leg.Index, tx)
	if err != nil {
		l.t.Fatal(err)
	}
	return &Commitment{Channel: t.Channel, Leg: leg.Index, Seq: seq, CumulativeSat: cum, SummaryHash: s.Hash, PayerSig: sig}, tx
}

// payerLeg returns a copy of the payer's view of leg.
func (l *lab) payerLegCopy(leg uint32) Leg {
	l.payer.mu.Lock()
	defer l.payer.mu.Unlock()
	return l.payer.legs[leg].Leg
}

func (l *lab) mine(tx *transaction.Transaction) {
	l.t.Helper()
	if _, err := l.chain.SubmitAndMine(tx); err != nil {
		l.t.Fatal(err)
	}
}

// settleAtBest settles leg at its best commitment, returning nothing.
func settleAtBest(p *Payee, leg uint32) (*Accepted, error) {
	var seq uint32
	if b := p.BestOnLeg(leg); b != nil {
		seq = b.Commitment.Seq
	}
	return p.SettleLeg(leg, seq, 0)
}
