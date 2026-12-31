package keys

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"os"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/util"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/pushdrop"
)

var update = flag.Bool("update", false, "rewrite golden files")

const derivationGolden = "../../testdata/keys/derivation.json"

func labChannel() ChannelID { return ChannelID(sha256.Sum256([]byte("bflow lab channel 1"))) }

type derivedKey struct {
	KeyID   string `json:"key_id"`
	Owner   string `json:"owner"`
	Purpose string `json:"purpose"`
	Pub     string `json:"pub"`
}

type derivationFile struct {
	Comment   string       `json:"comment"`
	Protocol  []any        `json:"protocol"`
	ChannelID string       `json:"channel_id"`
	Payer     string       `json:"payer_identity"`
	Payee     string       `json:"payee_identity"`
	Keys      []derivedKey `json:"keys"`
}

// buildVectors derives every key id from both sides and
// requires the two sides to agree before writing a vector.
func buildVectors(t *testing.T) derivationFile {
	t.Helper()
	payer, payee := LabDeriver("payer"), LabDeriver("payee")
	payerID, payeeID := payer.IdentityKey(), payee.IdentityKey()
	c := labChannel()
	f := derivationFile{
		Comment:   "bflow derivation vectors: lab keys LabKey(\"payer\"), LabKey(\"payee\"); every pub is derived on both sides and must agree.",
		Protocol:  []any{2, ProtocolName},
		ChannelID: c.String(),
		Payer:     PubKeyHex(payerID),
		Payee:     PubKeyHex(payeeID),
	}
	add := func(keyID, owner, purpose string, a, b *ec.PublicKey) {
		t.Helper()
		if !a.IsEqual(b) {
			t.Fatalf("%s (%s): the two sides disagree", keyID, purpose)
		}
		f.Keys = append(f.Keys, derivedKey{KeyID: keyID, Owner: owner, Purpose: purpose, Pub: PubKeyHex(a)})
	}
	for _, leg := range []uint32{1, 2} {
		pk, err := PayerLegKeys(payer, payeeID, c, leg)
		if err != nil {
			t.Fatal(err)
		}
		ek, err := PayeeLegKeys(payee, payerID, c, leg)
		if err != nil {
			t.Fatal(err)
		}
		add(FundKeyID(c, leg), "payer", "2-of-2 first key", pk.PayerFund, ek.PayerFund)
		add(FundKeyID(c, leg), "payee", "2-of-2 second key", pk.PayeeFund, ek.PayeeFund)
		add(ChangeKeyID(c, leg), "payer", "commitment output 1", pk.PayerChange, ek.PayerChange)
		add(RefundKeyID(c, leg), "payer", "refund output", pk.PayerRefund, ek.PayerRefund)
		add(CreditRefundKeyID(c, leg), "payer", "credit refund output", pk.PayerCredit, ek.PayerCredit)
		for _, n := range []uint32{1, 2} {
			a, err := PayerOwedKey(payer, payeeID, c, leg, n)
			if err != nil {
				t.Fatal(err)
			}
			b, err := PayerOwedKeyByPayee(payee, payerID, c, leg, n)
			if err != nil {
				t.Fatal(err)
			}
			add(CreditOwedKeyID(c, leg, n), "payer", "owed credit return output", a, b)
		}
	}
	for _, seq := range []uint32{1, 2, 4294967294} {
		a, err := PayeeSettlementKeyByPayer(payer, payeeID, c, seq)
		if err != nil {
			t.Fatal(err)
		}
		b, err := PayeeSettlementKey(payee, payerID, c, seq)
		if err != nil {
			t.Fatal(err)
		}
		add(SettlementKeyID(c, seq), "payee", "settlement output 0", a, b)
	}
	a, err := PayeeCloseKeyByPayer(payer, payeeID, c)
	if err != nil {
		t.Fatal(err)
	}
	b, err := PayeeCloseKey(payee, payerID, c)
	if err != nil {
		t.Fatal(err)
	}
	add(CloseKeyID(c), "payee", "close output 0", a, b)
	for _, who := range []struct {
		name string
		d    *LocalDeriver
	}{{"payer", payer}, {"payee", payee}} {
		self, err := who.d.DerivePublicKey(LaneKeyID(c), Anyone(), true)
		if err != nil {
			t.Fatal(err)
		}
		pub, err := LaneKey(who.d.IdentityKey(), c)
		if err != nil {
			t.Fatal(err)
		}
		add(LaneKeyID(c), who.name, "lane and descriptor signatures, counterparty anyone", self, pub)
	}
	return f
}

func TestDerivationVectors(t *testing.T) {
	f := buildVectors(t)
	got, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	if *update {
		if err := os.WriteFile(derivationGolden, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(derivationGolden)
	if err != nil {
		t.Fatalf("%v (run go test ./core/keys -update to create it)", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("derivation vectors changed; if intended, run go test ./core/keys -update\n%s", got)
	}
}

// TestPayerDerivesPayeeKey checks with go-sdk directly that the payer's
// GetPublicKey for the payee equals the payee's own forSelf key, and the
// payee's PrivateKey.DeriveChild with the BRC-43 invoice gives the same point.
func TestPayerDerivesPayeeKey(t *testing.T) {
	ctx := context.Background()
	payerKey, payeeKey := LabKey("payer"), LabKey("payee")
	pw, err := wallet.NewProtoWallet(wallet.ProtoWalletArgs{Type: wallet.ProtoWalletArgsTypePrivateKey, PrivateKey: payerKey})
	if err != nil {
		t.Fatal(err)
	}
	ew, err := wallet.NewProtoWallet(wallet.ProtoWalletArgs{Type: wallet.ProtoWalletArgsTypePrivateKey, PrivateKey: payeeKey})
	if err != nil {
		t.Fatal(err)
	}
	keyID := SettlementKeyID(labChannel(), 1)
	a, err := pw.GetPublicKey(ctx, wallet.GetPublicKeyArgs{
		EncryptionArgs: wallet.EncryptionArgs{ProtocolID: Protocol, KeyID: keyID, Counterparty: Other(payeeKey.PubKey())},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	b, err := ew.GetPublicKey(ctx, wallet.GetPublicKeyArgs{
		EncryptionArgs: wallet.EncryptionArgs{ProtocolID: Protocol, KeyID: keyID, Counterparty: Other(payerKey.PubKey())},
		ForSelf:        util.BoolPtr(true),
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	child, err := payeeKey.DeriveChild(payerKey.PubKey(), Invoice(keyID))
	if err != nil {
		t.Fatal(err)
	}
	if !a.PublicKey.IsEqual(b.PublicKey) || !a.PublicKey.IsEqual(child.PubKey()) {
		t.Fatal("payer and payee derive different settlement keys")
	}
	if Invoice(keyID) != "2-metered channel-"+labChannel().String()+" 1" {
		t.Fatalf("invoice %q", Invoice(keyID))
	}
}

func TestKeyIDs(t *testing.T) {
	c := labChannel()
	h := c.String()
	for got, want := range map[string]string{
		SettlementKeyID(c, 1):          h + " 1",
		SettlementKeyID(c, 4294967294): h + " 4294967294",
		FundKeyID(c, 0):                h + " fund 0",
		FundKeyID(c, 12):               h + " fund 12",
		ChangeKeyID(c, 3):              h + " change 3",
		RefundKeyID(c, 3):              h + " refund 3",
		CreditKeyID(c, 3):              h + " credit 3",
		CreditRefundKeyID(c, 3):        h + " credit-refund 3",
		CreditOwedKeyID(c, 3, 1):       h + " credit-owed 3 1",
		CreditOwedChangeKeyID(c, 3, 2): h + " credit-owed-change 3 2",
		CreditOwedBumpKeyID(c, 3, 2):   h + " credit-owed-bump 3 2",
		LaneKeyID(c):                   h + " lane",
		CloseKeyID(c):                  h + " close",
		NetKeyID(c, 1):                 h + " net 1",
		NetKeyID(c, 1<<40):             h + " net 1099511627776",
		NetTryKeyID(c, 5, 1):           h + " net 5",
		NetTryKeyID(c, 5, 2):           h + " net 5 2",
		NetTryKeyID(c, 5, MaxNetTries): h + " net 5 4",
		NetReturnKeyID(c, 1):           h + " net-return 1",
	} {
		if got != want {
			t.Errorf("got %q want %q", got, want)
		}
		// Within go-sdk's BRC-43 rules under the protocol (bcommon's
		// pushdrop.Derivation.Validate applies them as the SDK does).
		if err := (pushdrop.Derivation{Protocol: Protocol, KeyID: got}).Validate(); err != nil {
			t.Errorf("%q: %v", got, err)
		}
	}
	back, err := ParseChannelID(h)
	if err != nil || back != c {
		t.Fatal("channel id round trip")
	}
	for _, s := range []string{h[:62], h + "00", "0x" + h[2:], "A" + h[1:]} {
		if _, err := ParseChannelID(s); err == nil {
			t.Errorf("ParseChannelID(%q) accepted", s)
		}
	}
	x, err := NewChannelID()
	if err != nil {
		t.Fatal(err)
	}
	y, _ := NewChannelID()
	if x == y {
		t.Fatal("two random channel ids collided")
	}
}

func TestLocalDeriverRefusesNil(t *testing.T) {
	if _, err := NewLocalDeriver(nil); err == nil {
		t.Fatal("nil root accepted")
	}
	if _, err := LabDeriver("x").SignDigest("k", Anyone(), make([]byte, 31)); err == nil {
		t.Fatal("short digest signed")
	}
	if _, err := PayerLegKeys(LabDeriver("x"), nil, labChannel(), 1); err == nil {
		t.Fatal("nil counterparty accepted")
	}
	if _, err := AnyonePublicKey(nil, "k"); err == nil {
		t.Fatal("nil owner accepted")
	}
}

func TestLegKeysDistinct(t *testing.T) {
	k, err := PayerLegKeys(LabDeriver("payer"), LabKey("payee").PubKey(), labChannel(), 1)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, p := range []*ec.PublicKey{k.PayerFund, k.PayeeFund, k.PayerChange, k.PayerRefund, k.PayerCredit} {
		s := PubKeyHex(p)
		if seen[s] {
			t.Fatal("two leg keys coincide")
		}
		seen[s] = true
	}
}

// TestCloseKeyDistinct: the close key id is never a
// settlement key id (its last word is not a decimal seq, 0xFFFFFFFF
// included), and the close key differs from every settlement key of the
// first key windows, as the payer and the payee each derive them.
func TestCloseKeyDistinct(t *testing.T) {
	payer, payee := LabDeriver("payer"), LabDeriver("payee")
	c := labChannel()
	id := CloseKeyID(c)
	for _, seq := range []uint32{0, 1, 2, 1024, 0xFFFFFFFE, 0xFFFFFFFF} {
		if SettlementKeyID(c, seq) == id {
			t.Fatalf("seq %d's key id is the close key id", seq)
		}
	}
	closeByPayer, err := PayeeCloseKeyByPayer(payer, payee.IdentityKey(), c)
	if err != nil {
		t.Fatal(err)
	}
	closeByPayee, err := PayeeCloseKey(payee, payer.IdentityKey(), c)
	if err != nil || !closeByPayer.IsEqual(closeByPayee) {
		t.Fatalf("the two sides disagree on the close key: %v", err)
	}
	for seq := uint32(1); seq <= 2048; seq++ {
		k, err := PayeeSettlementKey(payee, payer.IdentityKey(), c, seq)
		if err != nil {
			t.Fatal(err)
		}
		if k.IsEqual(closeByPayee) {
			t.Fatalf("the close key is settlement key %d", seq)
		}
	}
	// Per channel: another channel's close key differs.
	other, _ := PayeeCloseKey(payee, payer.IdentityKey(), ChannelID(sha256.Sum256([]byte("another channel"))))
	if other.IsEqual(closeByPayee) {
		t.Fatal("two channels share a close key")
	}
	if _, err := PayeeCloseKey(payee, nil, c); err == nil {
		t.Fatal("nil payer accepted")
	}
	if _, err := PayeeCloseKeyByPayer(payer, nil, c); err == nil {
		t.Fatal("nil payee accepted")
	}
}

// TestNetKeyDistinct: a net key id is never a settlement, close, fund,
// change or refund key id; both sides derive the same key; each period has
// its own key, never one of the channel's settlement keys.
func TestNetKeyDistinct(t *testing.T) {
	payer, payee := LabDeriver("station a"), LabDeriver("station b")
	c := labChannel()
	ids := map[string]bool{CloseKeyID(c): true, LaneKeyID(c): true}
	for i := uint32(0); i < 64; i++ {
		ids[SettlementKeyID(c, i)] = true
		ids[FundKeyID(c, i)], ids[ChangeKeyID(c, i)], ids[RefundKeyID(c, i)] = true, true, true
		ids[CreditKeyID(c, i)], ids[CreditRefundKeyID(c, i)] = true, true
		for n := uint32(1); n <= 4; n++ {
			ids[CreditOwedKeyID(c, i, n)], ids[CreditOwedChangeKeyID(c, i, n)], ids[CreditOwedBumpKeyID(c, i, n)] = true, true, true
		}
	}
	seen := map[string]bool{}
	for n := uint64(1); n <= 64; n++ {
		id := NetKeyID(c, n)
		if ids[id] {
			t.Fatalf("net key id %q is another kind's", id)
		}
		byPayer, err := PayeeNetKeyByPayer(payer, payee.IdentityKey(), c, n)
		if err != nil {
			t.Fatal(err)
		}
		own, err := PayeeNetKey(payee, payer.IdentityKey(), c, n)
		if err != nil || !own.IsEqual(byPayer) {
			t.Fatalf("period %d: the two sides disagree: %v", n, err)
		}
		if seen[PubKeyHex(own)] {
			t.Fatalf("period %d reuses a key", n)
		}
		seen[PubKeyHex(own)] = true
		if k, _ := PayeeSettlementKey(payee, payer.IdentityKey(), c, uint32(n)); k.IsEqual(own) {
			t.Fatalf("period %d's net key is settlement key %d", n, n)
		}
	}
	if _, err := PayeeNetKey(payee, nil, c, 1); err == nil {
		t.Fatal("nil payer accepted")
	}
	if _, err := PayeeNetKeyByPayer(payer, nil, c, 1); err == nil {
		t.Fatal("nil payee accepted")
	}
}
