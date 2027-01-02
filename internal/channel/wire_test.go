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
	ns, na := &NetSettlement{Period: 7, Beef: []byte{1, 0, 0, 0}}, &NetAck{Period: 7, Txid: chainhash.Hash(h32("net"))}
	cn := &Close{Reason: "link_end", FinalPeriod: 12}
	nc := &NetAck{Period: 7, Txid: chainhash.Hash(h32("net")), CreditSat: 600}
	nr := &NetRefused{Period: 7, Txid: chainhash.Hash(h32("net")), Reason: "the chain refuses it"}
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
		"close note": {cn, cn.Encode, func(b []byte) (any, error) { return DecodeClose(b) }},
		"net":        {ns, ns.Encode, func(b []byte) (any, error) { return DecodeNetSettlement(b) }},
		"net ack":    {na, na.Encode, func(b []byte) (any, error) { return DecodeNetAck(b) }},
		"net credit": {nc, nc.Encode, func(b []byte) (any, error) { return DecodeNetAck(b) }},
		"net refuse": {nr, nr.Encode, func(b []byte) (any, error) { return DecodeNetRefused(b) }},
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
	for name, n := range map[string]*NetSettlement{
		"period 0": {Period: 0, Beef: []byte{1}}, "no beef": {Period: 1}, "oversized": {Period: 1, Beef: make([]byte, MaxNetBEEFBytes+1)},
	} {
		if _, err := n.Encode(); !errors.Is(err, ErrWire) {
			t.Errorf("net settlement %s encoded: %v", name, err)
		}
	}
	if _, err := DecodeNetSettlement([]byte(`{"beef":"01","period":0}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("net settlement period 0: %v", err)
	}
	if _, err := DecodeNetAck([]byte(`{"period":0,"txid":"` + strings.Repeat("00", 32) + `"}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("net ack period 0: %v", err)
	}
	if b, _ := (&NetAck{Period: 1}).Encode(); strings.Contains(string(b), "credit_sat") {
		t.Fatalf("a plain net ack names credit_sat: %s", b)
	}
	if _, err := DecodeNetAck([]byte(`{"credit_sat":2100000000000001,"period":1,"txid":"` + strings.Repeat("00", 32) + `"}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("net ack credit above the money supply: %v", err)
	}
	if _, err := DecodeNetRefused([]byte(`{"period":0,"reason":"","txid":"` + strings.Repeat("00", 32) + `"}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("net refused period 0: %v", err)
	}
	if b, err := (&NetRefused{Period: 1, Reason: strings.Repeat("x", 300)}).Encode(); err != nil {
		t.Fatal(err)
	} else if m, err := DecodeNetRefused(b); err != nil || len(m.Reason) != MaxNetRefusedReason {
		t.Fatalf("long reason: %v %d", err, len(m.Reason))
	}
	if _, err := (&Close{Reason: "Bad Reason"}).Encode(); !errors.Is(err, ErrWire) {
		t.Fatalf("close reason: %v", err)
	}
	// A close notice's final period is absent when 0, never written as 0.
	if b, _ := (&Close{Reason: "x"}).Encode(); string(b) != `{"reason":"x"}` {
		t.Fatalf("plain close: %s", b)
	}
	if _, err := DecodeClose([]byte(`{"final_period":0,"reason":"x"}`)); !errors.Is(err, ErrWire) {
		t.Fatalf("close notice period 0: %v", err)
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

// TestNetCreditWire: NET_CREDIT_OWED and NET_CREDIT_RETURNED round-trip
// and refuse what cannot be: used and returned above the credit, a
// return of no number, transaction or amount.
func TestNetCreditWire(t *testing.T) {
	o := &NetCreditOwed{FinalPeriod: 9, CreditSat: 600, UsedSat: 100, ReturnedSat: 500}
	b, err := o.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeNetCreditOwed(b); err != nil || *got != *o {
		t.Fatalf("owed: %+v %v", got, err)
	}
	for _, bad := range []NetCreditOwed{{FinalPeriod: 0, CreditSat: 1}, {FinalPeriod: 1, CreditSat: 10, UsedSat: 11}, {FinalPeriod: 1, CreditSat: 10, UsedSat: 5, ReturnedSat: 6}} {
		b, _ := bad.Encode()
		if _, err := DecodeNetCreditOwed(b); err == nil {
			t.Fatalf("%+v decodes", bad)
		}
	}
	r := &NetCreditReturned{N: 1, ReturnSat: 500}
	r.Txid[0] = 1
	b, err = r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeNetCreditReturned(b); err != nil || *got != *r {
		t.Fatalf("returned: %+v %v", got, err)
	}
	for _, bad := range []NetCreditReturned{{N: 0, ReturnSat: 1, Txid: r.Txid}, {N: 1, ReturnSat: 0, Txid: r.Txid}, {N: 1, ReturnSat: 1}} {
		b, _ := bad.Encode()
		if _, err := DecodeNetCreditReturned(b); err == nil {
			t.Fatalf("%+v decodes", bad)
		}
	}
}

func TestReasonToken(t *testing.T) {
	for in, want := range map[string]string{
		"operator": "operator", "payee_requested": "payee_requested", "": "closed", "  ": "closed", "42": "closed",
		"End of term, 2027": "end_of_term_2027", "the payee asked: operator": "the_payee_asked_operator",
		"caf\u00e9 closed": "caf_closed", strings.Repeat("a b", 40): strings.Repeat("a_b", 21) + "a",
	} {
		got := ReasonToken(in)
		if got != want || !validReason(got) {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}
