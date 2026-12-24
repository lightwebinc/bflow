package contract

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/keys"
)

var update = flag.Bool("update", false, "rewrite golden files")

const (
	goldenContract = "../../testdata/contract/contract-v3.json"
	goldenHash     = "../../testdata/contract/contract-v3.sha256"
)

// exampleScheduleRef is SHA-256 of an EXAMPLE lab schedule (bflow-rates-v1,
// a stand-in for the rating catalog's snapshot). The rates are examples, not
// commercial terms.
func exampleScheduleRef(example string) string {
	h := sha256.Sum256([]byte(`{"prices":{"egress.bytes.tx":{"per":1000,"sat":` + example + `}},"rounding":"ceil","schema":"bflow-rates-v1"}`))
	return fmt.Sprintf("%x", h[:])
}

// exampleContract is a bound-mode usage-v1 contract between the lab payer and
// the lab payee. Every number in it is a labeled example, not a term.
func exampleContract() *Contract {
	c := sha256.Sum256([]byte("bflow lab channel 1"))
	return &Contract{
		Version:   Version3,
		ChannelID: fmt.Sprintf("%x", c[:]),
		Arrangement: Arrangement{
			Mode:              ModeBound,
			Discipline:        DisciplinePrepay,
			MeteredDirections: []string{DirEgress, DirIngress},
			BilledDirections:  []string{DirEgress},
			LeafSchema:        SchemaUsageV1,
			Subjects:          []string{"cu_lab000000001", "cu_lab000000002"},
		},
		Parties: Parties{
			Payer: Party{IdentityKey: keys.PubKeyHex(keys.LabKey("payer").PubKey()), Role: "consumer"},
			Payee: Party{IdentityKey: keys.PubKeyHex(keys.LabKey("payee").PubKey()), Role: "operator"},
		},
		Pricing: Pricing{
			RateScheduleRef:      exampleScheduleRef("1"),
			RateScheduleSummary:  json.RawMessage(`{"example":"lab example rates, not commercial terms"}`),
			MinimumSettlementSat: 546,
			Rounding:             RoundingCeil,
		},
		Settlement: Settlement{
			IntervalSec: 60, IntervalJitterPct: 20, LookaheadPeriods: 1, MaxUnsettledPeriods: 3,
			ConfirmationDepth: 1, ReconciliationToleranceBp: 100, AmountThresholdSat: 0, UnitsThreshold: 0,
			PrepayCapSat: 10_000,
		},
		Enforcement:   Enforcement{LapseAction: LapseThrottle, DelinquencyAction: "suspend", DisputeWindowSec: 3600},
		Segments:      []Segment{},
		EffectiveFrom: "2026-09-28T00:00:00Z",
		ExpiresAt:     "2026-10-28T00:00:00Z",
	}
}

func TestGolden(t *testing.T) {
	c := exampleContract()
	b, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	h, _ := c.HashHex()
	if *update {
		if err := os.WriteFile(goldenContract, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(goldenHash, []byte(h+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(goldenContract)
	if err != nil {
		t.Fatalf("%v (run go test ./core/contract -update)", err)
	}
	want = bytes.TrimSuffix(want, []byte("\n"))
	if !bytes.Equal(b, want) {
		t.Fatalf("contract golden changed:\n%s", b)
	}
	wantHash, _ := os.ReadFile(goldenHash)
	if strings.TrimSpace(string(wantHash)) != h {
		t.Fatalf("contract hash changed: %s", h)
	}
	back, err := Decode(want)
	if err != nil {
		t.Fatal(err)
	}
	if h2, _ := back.HashHex(); h2 != h {
		t.Fatal("decode changed the hash")
	}
	if !strings.Contains(string(want), `"version":3`) {
		t.Fatal("golden is not version 3")
	}
}

// mutate returns the canonical encoding of the example after f, bypassing
// validation, so Decode's refusals can be driven.
func mutate(t *testing.T, f func(c *Contract)) []byte {
	t.Helper()
	c := exampleContract()
	f(c)
	b, err := canon.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDecodeRefusals(t *testing.T) {
	nonCanonicalKey := "02" + strings.Repeat("f", 56) + "fffffc2f" // x == p, never a valid key
	cases := map[string]func(c *Contract){
		"version 2":             func(c *Contract) { c.Version = 2 },
		"uppercase channel id":  func(c *Contract) { c.ChannelID = strings.ToUpper(c.ChannelID) },
		"short channel id":      func(c *Contract) { c.ChannelID = c.ChannelID[:62] },
		"net-settle discipline": func(c *Contract) { c.Arrangement.Discipline = "net-settle" },
		"postpaid discipline":   func(c *Contract) { c.Arrangement.Discipline = "postpaid" },
		"unknown mode":          func(c *Contract) { c.Arrangement.Mode = "hybrid" },
		"unsorted metered":      func(c *Contract) { c.Arrangement.MeteredDirections = []string{DirIngress, DirEgress} },
		"billed not metered":    func(c *Contract) { c.Arrangement.MeteredDirections = []string{DirIngress} },
		"no billed":             func(c *Contract) { c.Arrangement.BilledDirections = []string{} },
		"unknown schema":        func(c *Contract) { c.Arrangement.LeafSchema = "usage-v2" },
		"no subjects":           func(c *Contract) { c.Arrangement.Subjects = []string{} },
		"duplicate subjects":    func(c *Contract) { c.Arrangement.Subjects = []string{"a", "a"} },
		"unsorted subjects":     func(c *Contract) { c.Arrangement.Subjects = []string{"b", "a"} },
		"subject with space":    func(c *Contract) { c.Arrangement.Subjects = []string{"a b"} },
		"65 subjects":           func(c *Contract) { c.Arrangement.Subjects = manySubjects(65) },
		"bgw subject not a key": func(c *Contract) { c.Arrangement.LeafSchema = SchemaBgwV1 },
		"bgw subject non-canonical": func(c *Contract) {
			c.Arrangement.LeafSchema = SchemaBgwV1
			c.Arrangement.Subjects = []string{nonCanonicalKey}
		},
		"payer key x >= p":            func(c *Contract) { c.Parties.Payer.IdentityKey = nonCanonicalKey },
		"payer key uppercase":         func(c *Contract) { c.Parties.Payer.IdentityKey = strings.ToUpper(c.Parties.Payer.IdentityKey) },
		"same parties":                func(c *Contract) { c.Parties.Payer.IdentityKey = c.Parties.Payee.IdentityKey },
		"role not a token":            func(c *Contract) { c.Parties.Payer.Role = "Consumer" },
		"rounding floor":              func(c *Contract) { c.Pricing.Rounding = "floor" },
		"summary not an object":       func(c *Contract) { c.Pricing.RateScheduleSummary = json.RawMessage(`[1]`) },
		"zero interval":               func(c *Contract) { c.Settlement.IntervalSec = 0 },
		"jitter 100":                  func(c *Contract) { c.Settlement.IntervalJitterPct = 100 },
		"zero prepay cap":             func(c *Contract) { c.Settlement.PrepayCapSat = 0 },
		"zero confirmation depth":     func(c *Contract) { c.Settlement.ConfirmationDepth = 0 },
		"tolerance above 100 percent": func(c *Contract) { c.Settlement.ReconciliationToleranceBp = 10_001 },
		"lapse suspend":               func(c *Contract) { c.Enforcement.LapseAction = "suspend" },
		"expires before start":        func(c *Contract) { c.ExpiresAt = c.EffectiveFrom },
		"fractional timestamp":        func(c *Contract) { c.EffectiveFrom = "2026-09-28T00:00:00.5Z" },
		"null segments":               func(c *Contract) { c.Segments = nil },
		"segment off boundary":        func(c *Contract) { c.Segments = []Segment{{"2026-09-28T00:00:30Z", exampleScheduleRef("2")}} },
		"segment at start":            func(c *Contract) { c.Segments = []Segment{{c.EffectiveFrom, exampleScheduleRef("2")}} },
		"segment after expiry":        func(c *Contract) { c.Segments = []Segment{{"2026-10-29T00:00:00Z", exampleScheduleRef("2")}} },
		"segments out of order": func(c *Contract) {
			c.Segments = []Segment{{"2026-09-28T02:00:00Z", exampleScheduleRef("2")}, {"2026-09-28T01:00:00Z", exampleScheduleRef("3")}}
		},
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(mutate(t, f)); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	good := mutate(t, func(*Contract) {})
	for name, b := range map[string][]byte{
		"unknown key":         bytes.Replace(good, []byte(`"version":3`), []byte(`"version":3,"zz":1`), 1),
		"unknown nested key":  bytes.Replace(good, []byte(`"rounding":"ceil"`), []byte(`"rounding":"ceil","x":1`), 1),
		"whitespace":          bytes.Replace(good, []byte(`"version":3`), []byte(`"version": 3`), 1),
		"key in another case": bytes.Replace(good, []byte(`"version":3`), []byte(`"Version":3`), 1),
		"float version":       bytes.Replace(good, []byte(`"version":3`), []byte(`"version":3.0`), 1),
		"oversized":           append(good[:len(good)-1], []byte(`,"zzz":"`+strings.Repeat("a", Limits.MaxBytes)+`"}`)...),
	} {
		if _, err := Decode(b); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := Decode(mutate(t, func(c *Contract) { c.Version = 2 })); !errors.Is(err, ErrVersion) {
		t.Errorf("version error: %v", err)
	}
}

func manySubjects(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("cu_%04d", i)
	}
	return out
}

func TestBgwSubjects(t *testing.T) {
	c := exampleContract()
	c.Arrangement.LeafSchema = SchemaBgwV1
	a, b := keys.PubKeyHex(keys.LabKey("pub-a").PubKey()), keys.PubKeyHex(keys.LabKey("pub-b").PubKey())
	if a > b {
		a, b = b, a
	}
	c.Arrangement.Subjects = []string{a, b}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestSegments(t *testing.T) {
	c := exampleContract()
	ref2 := exampleScheduleRef("2")
	next := *c
	next.Segments = []Segment{{"2026-09-28T01:00:00Z", ref2}}
	if err := next.Validate(); err != nil {
		t.Fatal(err)
	}
	boundary, _ := canon.ParseTime("2026-09-28T01:00:00Z")
	if err := CheckSegmentAppend(c, &next, boundary); err != nil {
		t.Fatal(err)
	}
	if err := CheckSegmentAppend(c, &next, boundary.Add(time.Minute)); err == nil {
		t.Fatal("segment before the reconciled boundary accepted")
	}
	changed := next
	changed.Settlement.PrepayCapSat++
	if err := CheckSegmentAppend(c, &changed, boundary); err == nil {
		t.Fatal("segment change altering other terms accepted")
	}
	if err := CheckSegmentAppend(c, c, boundary); err == nil {
		t.Fatal("no appended segment accepted")
	}
	for at, want := range map[string]string{
		"2026-09-28T00:00:00Z": c.Pricing.RateScheduleRef,
		"2026-09-28T00:59:59Z": c.Pricing.RateScheduleRef,
		"2026-09-28T01:00:00Z": ref2,
		"2026-10-01T00:00:00Z": ref2,
	} {
		tm, _ := canon.ParseTime(at)
		if got, _, _ := next.ActiveSegment(tm); got != want {
			t.Errorf("ActiveSegment(%s) = %s", at, got)
		}
	}
	if h1, _ := c.HashHex(); func() bool { h2, _ := next.HashHex(); return h1 == h2 }() {
		t.Fatal("a segment did not change the contract hash")
	}
}

func TestExchange(t *testing.T) {
	c := exampleContract()
	payer, payee := keys.LabDeriver("payer"), keys.LabDeriver("payee")

	p, err := Propose(c)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := p.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePropose(pb)
	if err != nil {
		t.Fatal(err)
	}
	h, _ := c.HashHex()
	if gh, _ := got.Contract.HashHex(); gh != h {
		t.Fatal("proposal round trip changed the contract")
	}

	a, err := Accept(&got.Contract)
	if err != nil {
		t.Fatal(err)
	}
	ab, _ := a.Encode()
	if string(ab) != `{"contract_hash":"`+h+`"}` {
		t.Fatalf("accept body %s", ab)
	}
	a2, err := DecodeAccept(ab)
	if err != nil {
		t.Fatal(err)
	}
	if err := a2.Accepts(c); err != nil {
		t.Fatal(err)
	}
	other := exampleContract()
	other.Settlement.PrepayCapSat = 1
	if err := a2.Accepts(other); err == nil {
		t.Fatal("acceptance matched a different contract")
	}

	counter := exampleContract()
	counter.Settlement.PrepayCapSat = 20_000
	r, err := Reject(c, "prepay_cap_too_low", counter)
	if err != nil {
		t.Fatal(err)
	}
	rb, _ := r.Encode()
	r2, err := DecodeReject(rb)
	if err != nil || r2.Counter == nil || r2.Counter.Settlement.PrepayCapSat != 20_000 {
		t.Fatalf("reject round trip: %v", err)
	}
	if _, err := Reject(c, "Bad Reason", nil); err == nil {
		t.Fatal("reason not a code accepted")
	}
	stranger := exampleContract()
	stranger.Parties.Payer.IdentityKey = keys.PubKeyHex(keys.LabKey("stranger").PubKey())
	if _, err := Reject(c, "no", stranger); err == nil {
		t.Fatal("counter with other parties accepted")
	}

	// Signatures by identity keys, over the envelope the lane will carry
	// (stood in for here by a canonical document with the body inside).
	envelope := func(typ string, body []byte, sender string) []byte {
		b, err := canon.Canonicalize([]byte(`{"body":`+string(body)+`,"channel_id":"`+c.ChannelID+`","lane_seq":1,"nonce":"00000000000000000000000000000000","sender":"`+sender+`","type":"`+typ+`","v":1}`), BodyLimits)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	payerHex, payeeHex := c.Parties.Payer.IdentityKey, c.Parties.Payee.IdentityKey
	propEnv := envelope(TypePropose, pb, payerHex)
	sig, err := SignAs(payer, c, propEnv)
	if err != nil {
		t.Fatal(err)
	}
	if role, err := VerifyParty(c, payerHex, propEnv, sig); err != nil || role != RolePayer {
		t.Fatalf("proposer: %v %v", role, err)
	}
	accEnv := envelope(TypeAccept, ab, payeeHex)
	asig, err := SignAs(payee, c, accEnv)
	if err != nil {
		t.Fatal(err)
	}
	if role, err := VerifyParty(c, payeeHex, accEnv, asig); err != nil || role != RolePayee {
		t.Fatalf("acceptor: %v %v", role, err)
	}
	// Claimed by the wrong party, signed by a stranger, or sent under a
	// non-canonical key: refused.
	if _, err := VerifyParty(c, payeeHex, propEnv, sig); err == nil {
		t.Fatal("payer's signature verified as the payee's")
	}
	if _, err := SignAs(keys.LabDeriver("stranger"), c, propEnv); !errors.Is(err, ErrNotParty) {
		t.Fatalf("stranger signed: %v", err)
	}
	strangerSig, _ := keys.SignLane(keys.LabDeriver("stranger"), keys.ChannelID{}, propEnv)
	if _, err := VerifyParty(c, keys.PubKeyHex(keys.LabKey("stranger").PubKey()), propEnv, strangerSig); !errors.Is(err, ErrNotParty) {
		t.Fatalf("stranger verified: %v", err)
	}
	if _, err := VerifyParty(c, "02"+strings.Repeat("f", 56)+"fffffc2f", propEnv, sig); !errors.Is(err, keys.ErrKeyInvalid) {
		t.Fatalf("non-canonical sender: %v", err)
	}
}

func FuzzDecode(f *testing.F) {
	if b, err := exampleContract().Encode(); err == nil {
		f.Add(b)
	}
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, in []byte) {
		c, err := Decode(in)
		if err != nil {
			return
		}
		out, err := c.Encode()
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("decoded contract does not re-encode to its input: %v", err)
		}
	})
}

func FuzzDecodeBodies(f *testing.F) {
	c := exampleContract()
	if p, err := Propose(c); err == nil {
		if b, err := p.Encode(); err == nil {
			f.Add(b)
		}
	}
	if r, err := Reject(c, "no", c); err == nil {
		if b, err := r.Encode(); err == nil {
			f.Add(b)
		}
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		if p, err := DecodePropose(in); err == nil {
			if out, err := p.Encode(); err != nil || !bytes.Equal(out, in) {
				t.Fatal("propose body does not round-trip")
			}
		}
		if r, err := DecodeReject(in); err == nil {
			if out, err := r.Encode(); err != nil || !bytes.Equal(out, in) {
				t.Fatal("reject body does not round-trip")
			}
		}
		if a, err := DecodeAccept(in); err == nil {
			if out, err := a.Encode(); err != nil || !bytes.Equal(out, in) {
				t.Fatal("accept body does not round-trip")
			}
		}
	})
}

// TestOperatorOutputRetired: operator_output is not a contract v3 key (design
// decision F9: close pays the payee's derived "<channel_id> close" key). A v3
// contract carrying it on either party is refused as an unknown key, in a
// contract file, a proposal and a reject's counter, and the refusal names
// the key and why.
func TestOperatorOutputRetired(t *testing.T) {
	good := mutate(t, func(*Contract) {})
	c := exampleContract()
	with := func(side string) []byte {
		p := c.Parties.Payee
		if side == "payer" {
			p = c.Parties.Payer
		}
		from := []byte(`"identity_key":"` + p.IdentityKey + `","role"`)
		to := []byte(`"identity_key":"` + p.IdentityKey + `","operator_output":"76a914000000000000000000000000000000000000000088ac","role"`)
		b := bytes.Replace(good, from, to, 1)
		if bytes.Equal(b, good) {
			t.Fatalf("%s: mutation did not apply", side)
		}
		if _, err := canon.Parse(b, Limits); err != nil {
			t.Fatalf("%s: mutated document is not canonical: %v", side, err)
		}
		return b
	}
	h, _ := c.HashHex()
	for _, side := range []string{"payee", "payer"} {
		doc := with(side)
		for name, tc := range map[string]struct {
			decode func() error
			path   string
		}{
			"contract": {func() error { _, err := Decode(doc); return err }, "parties." + side + ".operator_output"},
			"proposal": {func() error {
				_, err := DecodePropose(append(append([]byte(`{"contract":`), doc...), '}'))
				return err
			}, "contract.parties." + side + ".operator_output"},
			"counter": {func() error {
				_, err := DecodeReject(append(append([]byte(`{"contract_hash":"`+h+`","counter":`), doc...), []byte(`,"reason":"rate_schedule_not_held"}`)...))
				return err
			}, "counter.parties." + side + ".operator_output"},
		} {
			err := tc.decode()
			if !errors.Is(err, canon.ErrRoundTrip) {
				t.Fatalf("%s, %s: not refused as an unknown key: %v", side, name, err)
			}
			if msg := err.Error(); !strings.Contains(msg, tc.path) || !strings.Contains(msg, "F9") {
				t.Fatalf("%s, %s: refusal does not name the retired key: %v", side, name, err)
			}
		}
	}
	// Any other unknown key keeps the plain refusal.
	other := bytes.Replace(good, []byte(`"role":"operator"`), []byte(`"role":"operator","zz":1`), 1)
	if err := func() error { _, err := Decode(other); return err }(); !errors.Is(err, canon.ErrRoundTrip) || strings.Contains(err.Error(), "operator_output") {
		t.Fatalf("another unknown key: %v", err)
	}
}

// Version 4 adds enforcement.stale_windows (1 to 4, required); version 3
// documents keep decoding unchanged and refuse the version 4 key.
func TestVersion4StaleWindows(t *testing.T) {
	v4 := func(c *Contract) { c.Version, c.Enforcement.StaleWindows = Version4, 2 }
	b := mutate(t, v4)
	c, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"stale_windows":2`) || StaleWindowsOf(c) != 2 {
		t.Fatalf("v4 stale windows: %s", b)
	}
	v3, err := Decode(mutate(t, func(*Contract) {}))
	if err != nil || StaleWindowsOf(v3) != 1 {
		t.Fatalf("v3: %v", err)
	}
	for name, f := range map[string]func(c *Contract){
		"v4 without stale_windows": func(c *Contract) { c.Version = Version4 },
		"v4 stale_windows 5":       func(c *Contract) { c.Version, c.Enforcement.StaleWindows = Version4, 5 },
		"v3 with stale_windows":    func(c *Contract) { c.Enforcement.StaleWindows = 1 },
		"version 5":                func(c *Contract) { c.Version, c.Enforcement.StaleWindows = 5, 1 },
	} {
		if _, err := Decode(mutate(t, f)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Version 4 adds enforcement.settle_blocks (1 to 144, optional, default 6);
// version 3 refuses it.
func TestVersion4SettleBlocks(t *testing.T) {
	b := mutate(t, func(c *Contract) { c.Version, c.Enforcement.StaleWindows, c.Enforcement.SettleBlocks = Version4, 1, 12 })
	c, err := Decode(b)
	if err != nil || !strings.Contains(string(b), `"settle_blocks":12`) || SettleBlocksOf(c) != 12 {
		t.Fatalf("v4 settle blocks: %v %s", err, b)
	}
	c, err = Decode(mutate(t, func(c *Contract) { c.Version, c.Enforcement.StaleWindows = Version4, 1 }))
	if err != nil || SettleBlocksOf(c) != DefaultSettleBlocks {
		t.Fatalf("v4 default: %v", err)
	}
	for name, f := range map[string]func(c *Contract){
		"v4 settle_blocks 145": func(c *Contract) {
			c.Version, c.Enforcement.StaleWindows, c.Enforcement.SettleBlocks = Version4, 1, 145
		},
		"v3 with settle_blocks": func(c *Contract) { c.Enforcement.SettleBlocks = 6 },
	} {
		if _, err := Decode(mutate(t, f)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Net-settle is a version 4 discipline of sovereign contracts only.
func TestNetSettleDiscipline(t *testing.T) {
	sov := func(c *Contract) {
		c.Version, c.Enforcement.StaleWindows = Version4, 1
		c.Arrangement.Mode, c.Arrangement.Discipline = ModeSovereign, DisciplineNetSettle
	}
	c, err := Decode(mutate(t, sov))
	if err != nil || !c.NetSettle() {
		t.Fatalf("v4 sovereign net-settle: %v", err)
	}
	for name, f := range map[string]func(c *Contract){
		"bound": func(c *Contract) { sov(c); c.Arrangement.Mode = ModeBound },
		"v3": func(c *Contract) {
			sov(c)
			c.Version, c.Enforcement.StaleWindows = Version3, 0
		},
	} {
		if _, err := Decode(mutate(t, f)); err == nil {
			t.Errorf("%s net-settle accepted", name)
		}
	}
	// Version 4 prepay, bound or sovereign, decodes.
	if _, err := Decode(mutate(t, func(c *Contract) { c.Version, c.Enforcement.StaleWindows = Version4, 4 })); err != nil {
		t.Fatal(err)
	}
}
