package keys

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/util"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bflow/core/canon"
)

const unsignedEnvelope = `{"body":{"contract_hash":"00"},"channel_id":"x","lane_seq":1,"nonce":"00","sender":"02","type":"CONTRACT_ACCEPT","v":1}`

func protoWallet(t *testing.T, priv *ec.PrivateKey) *wallet.ProtoWallet {
	t.Helper()
	args := wallet.ProtoWalletArgs{Type: wallet.ProtoWalletArgsTypePrivateKey, PrivateKey: priv}
	if priv == nil {
		args = wallet.ProtoWalletArgs{Type: wallet.ProtoWalletArgsTypeAnyone}
	}
	w, err := wallet.NewProtoWallet(args)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// TestLaneSignatureMatrix pins the exact create and verify settings of the
// lane signature (design 3.8: "The builder pins the exact create/verify
// settings with a matrix test before the freeze"). The signature is go-sdk
// CreateSignature with counterparty anyone and the domain digest signed
// directly; only the rows marked valid verify.
func TestLaneSignatureMatrix(t *testing.T) {
	ctx := context.Background()
	c := labChannel()
	signerKey, otherKey := LabKey("payer"), LabKey("payee")
	digest := canon.DomainHash(LaneDomain, []byte(unsignedEnvelope))

	ours, err := SignLane(LabDeriver("payer"), c, []byte(unsignedEnvelope))
	if err != nil {
		t.Fatal(err)
	}
	created, err := protoWallet(t, signerKey).CreateSignature(ctx, wallet.CreateSignatureArgs{
		EncryptionArgs:     wallet.EncryptionArgs{ProtocolID: Protocol, KeyID: LaneKeyID(c), Counterparty: Anyone()},
		HashToDirectlySign: digest[:],
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	theirs, _ := created.Signature.ToDER()
	if !bytes.Equal(ours, theirs) {
		t.Fatal("SignLane differs from go-sdk CreateSignature(counterparty anyone, hashToDirectlySign)")
	}
	sig := created.Signature

	rows := []struct {
		name   string
		wallet *wallet.ProtoWallet
		cp     wallet.Counterparty
		self   bool
		valid  bool
	}{
		{"anyone verifier, counterparty signer (bflow's verify)", protoWallet(t, nil), Other(signerKey.PubKey()), false, true},
		{"signer verifies own, counterparty anyone, forSelf", protoWallet(t, signerKey), Anyone(), true, true},
		{"anyone verifier, counterparty signer, forSelf", protoWallet(t, nil), Other(signerKey.PubKey()), true, false},
		{"counterparty verifier, counterparty signer", protoWallet(t, otherKey), Other(signerKey.PubKey()), false, false},
		{"signer verifies own, counterparty anyone, not forSelf", protoWallet(t, signerKey), Anyone(), false, false},
		{"anyone verifier, wrong signer", protoWallet(t, nil), Other(otherKey.PubKey()), false, false},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			res, err := r.wallet.VerifySignature(ctx, wallet.VerifySignatureArgs{
				EncryptionArgs:       wallet.EncryptionArgs{ProtocolID: Protocol, KeyID: LaneKeyID(c), Counterparty: r.cp},
				HashToDirectlyVerify: digest[:],
				Signature:            sig,
				ForSelf:              util.BoolPtr(r.self),
			}, "")
			// go-sdk v1.7 reports a bad signature as an error wrapping
			// wallet.ErrInvalidSignature rather than Valid false.
			valid := err == nil && res.Valid
			if err != nil && !errors.Is(err, wallet.ErrInvalidSignature) {
				t.Fatal(err)
			}
			if valid != r.valid {
				t.Fatalf("valid = %v, want %v", valid, r.valid)
			}
		})
	}

	// bflow's own verify: from the identity key alone.
	if err := VerifyLane(signerKey.PubKey(), c, []byte(unsignedEnvelope), ours); err != nil {
		t.Fatal(err)
	}
	if err := VerifyLane(otherKey.PubKey(), c, []byte(unsignedEnvelope), ours); !errors.Is(err, ErrSigInvalid) {
		t.Fatalf("wrong sender: %v", err)
	}
	other := ChannelID{1}
	if err := VerifyLane(signerKey.PubKey(), other, []byte(unsignedEnvelope), ours); !errors.Is(err, ErrSigInvalid) {
		t.Fatalf("wrong channel: %v", err)
	}
	// A lane signature is not a descriptor signature: the domains differ.
	if err := VerifyDescriptor(signerKey.PubKey(), c, []byte(unsignedEnvelope), ours); !errors.Is(err, ErrSigInvalid) {
		t.Fatalf("domain separation: %v", err)
	}
	tampered := bytes.Replace([]byte(unsignedEnvelope), []byte(`"lane_seq":1`), []byte(`"lane_seq":2`), 1)
	if err := VerifyLane(signerKey.PubKey(), c, tampered, ours); !errors.Is(err, ErrSigInvalid) {
		t.Fatalf("tampered envelope: %v", err)
	}
}

func TestDescriptorSignature(t *testing.T) {
	c := labChannel()
	doc := []byte(`{"channel_id":"x","counter":1,"leg":1}`)
	sig, err := SignDescriptor(LabDeriver("payee"), c, doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyDescriptor(LabKey("payee").PubKey(), c, doc, sig); err != nil {
		t.Fatal(err)
	}
	// Signed by the payer: refused under the pinned payee key.
	bySigner, _ := SignDescriptor(LabDeriver("payer"), c, doc)
	if err := VerifyDescriptor(LabKey("payee").PubKey(), c, doc, bySigner); !errors.Is(err, ErrSigInvalid) {
		t.Fatalf("payer-signed descriptor: %v", err)
	}
	lk, err := LaneKey(LabKey("payee").PubKey(), c)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyDescriptorWithKey(lk, doc, sig); err != nil {
		t.Fatal(err)
	}
	if err := VerifyLaneWithKey(lk, doc, sig); !errors.Is(err, ErrSigInvalid) {
		t.Fatalf("descriptor signature verified as a lane signature: %v", err)
	}
}

func TestSignRefusesNonCanonical(t *testing.T) {
	if _, err := SignLane(LabDeriver("payer"), labChannel(), []byte(`{"b":1,"a":1}`)); err == nil {
		t.Fatal("signed a non-canonical document")
	}
	if _, err := SignLane(nil, labChannel(), []byte(`{}`)); err == nil {
		t.Fatal("nil deriver")
	}
}

var curveN, _ = new(big.Int).SetString("fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141", 16)

func TestParseSignature(t *testing.T) {
	c := labChannel()
	doc := []byte(`{}`)
	der, err := SignLane(LabDeriver("payer"), c, doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseSignature(der); err != nil {
		t.Fatal(err)
	}
	sig, _ := ParseSignature(der)
	// High-S twin: same signature mathematically, refused.
	high := &ec.Signature{R: sig.R, S: new(big.Int).Sub(curveN, sig.S)}
	highDER, _ := high.ToDER()
	if _, err := ParseSignature(highDER); !errors.Is(err, ErrSigHighS) {
		t.Fatalf("high S: %v", err)
	}
	if err := VerifyLane(LabKey("payer").PubKey(), c, doc, highDER); !errors.Is(err, ErrSigHighS) {
		t.Fatalf("high S through VerifyLane: %v", err)
	}
	bad := [][]byte{
		nil,
		der[:len(der)-1],
		append(append([]byte(nil), der...), 0),
		append([]byte{0x31}, der[1:]...),
		make([]byte, 73),
	}
	for i, b := range bad {
		if _, err := ParseSignature(b); !errors.Is(err, ErrSigEncoding) {
			t.Errorf("case %d: %v", i, err)
		}
	}
	// A padded R (non-minimal integer) is not strict DER.
	padded := []byte{0x30, byte(len(der) - 2 + 1), 0x02, der[3] + 1, 0x00}
	padded = append(padded, der[4:]...)
	if _, err := ParseSignature(padded); !errors.Is(err, ErrSigEncoding) {
		t.Errorf("padded R: %v", err)
	}
}

func FuzzParseSignature(f *testing.F) {
	der, _ := SignLane(LabDeriver("payer"), labChannel(), []byte(`{}`))
	f.Add(der)
	f.Add([]byte{0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01})
	f.Fuzz(func(t *testing.T, in []byte) {
		sig, err := ParseSignature(in)
		if err != nil {
			return
		}
		out, err := sig.ToDER()
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("accepted %x, which re-encodes as %x", in, out)
		}
	})
}
