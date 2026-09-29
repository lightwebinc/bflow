package channel

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/internal/settle"
)

func sampleOpen() *Open {
	return &Open{
		ContractHash: h32("contract"), Leg: 1,
		FundingOutpoint: transaction.Outpoint{Txid: chainhash.Hash(h32("funding")), Index: 0},
		DepositSat:      100_000, RefundLockTime: 1_050, RefundTx: bytes.Repeat([]byte{0xab}, 85),
		PayerRefundSig: bytes.Repeat([]byte{0x30}, 70), SettleFeeSat: 300,
	}
}

func sampleCommitment() *Commitment {
	return &Commitment{
		Channel: h32("channel"), Leg: 2, Seq: 17, CumulativeSat: 123_456,
		SummaryHash: h32("summary"), PayerSig: bytes.Repeat([]byte{0x30}, 71),
	}
}

func TestWireRoundTrips(t *testing.T) {
	type codec struct {
		v      any
		encode func() ([]byte, error)
		decode func([]byte) (any, error)
	}
	o, a, f, cm := sampleOpen(), &OpenAck{Leg: 3, PayeeRefundSig: []byte{0x30, 0x06}}, &Funded{Leg: 1, AtomicBEEF: []byte{1, 1, 1, 1, 9}}, sampleCommitment()
	r, si, ls, cl := &CommitmentResult{Seq: 17, Reason: ResultAccepted}, &SettleIntent{Leg: 4}, &LegSettled{Leg: 4, Seq: 99, Txid: chainhash.Hash(h32("tx"))}, &Close{Reason: "contract_end"}
	for name, c := range map[string]codec{
		"open":       {o, o.Encode, func(b []byte) (any, error) { return DecodeOpen(b) }},
		"ack":        {a, a.Encode, func(b []byte) (any, error) { return DecodeOpenAck(b) }},
		"funded":     {f, f.Encode, func(b []byte) (any, error) { return DecodeFunded(b) }},
		"commitment": {cm, cm.Encode, func(b []byte) (any, error) { return DecodeCommitment(b) }},
		"result":     {r, r.Encode, func(b []byte) (any, error) { return DecodeCommitmentResult(b) }},
		"intent":     {si, si.Encode, func(b []byte) (any, error) { return DecodeSettleIntent(b) }},
		"settled":    {ls, ls.Encode, func(b []byte) (any, error) { return DecodeLegSettled(b) }},
		"close":      {cl, cl.Encode, func(b []byte) (any, error) { return DecodeClose(b) }},
	} {
		b, err := c.encode()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, err := c.decode(b)
		if err != nil {
			t.Fatalf("%s: decode %v\n%s", name, err, b)
		}
		if !reflect.DeepEqual(got, c.v) {
			t.Fatalf("%s: round trip\n got %+v\nwant %+v", name, got, c.v)
		}
	}
	b, _ := ls.Encode()
	if !strings.Contains(string(b), ls.Txid.String()) {
		t.Fatal("txid is not in display order")
	}
	b, _ = cm.Encode()
	want := `{"channel_id":"` + cm.Channel.String() + `","cumulative_sat":123456,"leg":2,"payer_sig":"` +
		strings.Repeat("30", 71) + `","seq":17,"usage_summary_hash":"`
	if !strings.HasPrefix(string(b), want) {
		t.Fatalf("commitment body %s", b)
	}
	if r := ResultOf(3, ErrAboveCap); r.Reason != "above_prepay_cap" {
		t.Fatalf("result reason %q", r.Reason)
	}
	if r := ResultOf(3, errors.New("x")); r.Reason != "invalid" {
		t.Fatalf("result reason %q", r.Reason)
	}
}

func TestWireRefusals(t *testing.T) {
	good, _ := sampleCommitment().Encode()
	s := string(good)
	for name, b := range map[string]string{
		"whitespace":     strings.Replace(s, `"leg":2`, `"leg": 2`, 1),
		"unknown member": strings.Replace(s, `{"channel_id"`, `{"a":1,"channel_id"`, 1),
		"missing member": strings.Replace(s, `"leg":2,`, ``, 1),
		"uppercase hex":  strings.Replace(s, `"payer_sig":"30`, `"payer_sig":"3A`, 1),
		"long sig":       strings.Replace(s, `"payer_sig":"`, `"payer_sig":"3030`, 1),
		"empty sig":      strings.Replace(s, `"payer_sig":"`+strings.Repeat("30", 71)+`"`, `"payer_sig":""`, 1),
		"seq overflow":   strings.Replace(s, `"seq":17`, `"seq":4294967296`, 1),
		"negative":       strings.Replace(s, `"leg":2`, `"leg":-2`, 1),
		"float":          strings.Replace(s, `"leg":2`, `"leg":2.0`, 1),
		"short channel":  strings.Replace(s, `"channel_id":"`, `"channel_id":"00`, 1),
		"oversized":      s + strings.Repeat(" ", 4096),
	} {
		if _, err := DecodeCommitment([]byte(b)); !errors.Is(err, ErrWire) {
			t.Errorf("%s: %v", name, err)
		}
	}
	zero, _ := (&LegSettled{Leg: 1}).Encode()
	if _, err := DecodeLegSettled(zero); err != nil {
		t.Fatalf("frozen-empty leg settled: %v", err)
	}
	bad, _ := (&LegSettled{Leg: 1, Seq: 3}).Encode()
	if _, err := DecodeLegSettled(bad); !errors.Is(err, ErrWire) {
		t.Fatalf("seq without txid: %v", err)
	}
	if _, err := (&Close{Reason: "Bad Reason"}).Encode(); !errors.Is(err, ErrWire) {
		t.Fatalf("close reason: %v", err)
	}
	o := sampleOpen()
	o.RefundTx = make([]byte, MaxRefundTxBytes+1)
	if _, err := o.Encode(); !errors.Is(err, ErrWire) {
		t.Fatalf("oversized refund encoded: %v", err)
	}
	f := &Funded{Leg: 1, AtomicBEEF: make([]byte, settle.MaxBEEFBytes+1)}
	if _, err := f.Encode(); !errors.Is(err, ErrWire) {
		t.Fatalf("oversized BEEF encoded: %v", err)
	}
	if _, err := DecodeFunded(make([]byte, 2*settle.MaxBEEFBytes+257)); !errors.Is(err, ErrWire) {
		t.Fatalf("oversized funded body: %v", err)
	}
}

// fuzzRoundTrip: whatever a decoder accepts re-encodes to the same bytes.
func fuzzRoundTrip[T interface{ Encode() ([]byte, error) }](t *testing.T, b []byte, decode func([]byte) (T, error)) {
	v, err := decode(b)
	if err != nil {
		return
	}
	again, err := v.Encode()
	if err != nil {
		t.Fatalf("accepted body does not encode: %v", err)
	}
	if !bytes.Equal(again, b) {
		t.Fatalf("accepted body does not round-trip\n in %s\nout %s", b, again)
	}
}

func FuzzDecodeCommitment(f *testing.F) {
	b, _ := sampleCommitment().Encode()
	f.Add(b)
	f.Fuzz(func(t *testing.T, b []byte) { fuzzRoundTrip(t, b, DecodeCommitment) })
}

func FuzzDecodeOpen(f *testing.F) {
	b, _ := sampleOpen().Encode()
	f.Add(b)
	f.Fuzz(func(t *testing.T, b []byte) { fuzzRoundTrip(t, b, DecodeOpen) })
}

func FuzzDecodeFunded(f *testing.F) {
	b, _ := (&Funded{Leg: 1, AtomicBEEF: []byte{1, 1, 1, 1}}).Encode()
	f.Add(b)
	f.Fuzz(func(t *testing.T, b []byte) { fuzzRoundTrip(t, b, DecodeFunded) })
}

func FuzzDecodeLegSettled(f *testing.F) {
	b, _ := (&LegSettled{Leg: 1, Seq: 2, Txid: chainhash.Hash{1}}).Encode()
	f.Add(b)
	f.Fuzz(func(t *testing.T, b []byte) { fuzzRoundTrip(t, b, DecodeLegSettled) })
}
