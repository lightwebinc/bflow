package sigbackend

import (
	"crypto/sha256"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
)

func TestParse(t *testing.T) {
	for _, s := range []string{"go", "native"} {
		if b, err := Parse(s); err != nil || string(b) != s {
			t.Fatalf("Parse(%q) = %q, %v", s, b, err)
		}
	}
	for _, s := range []string{"", "bdk", "Go", "default"} {
		if _, err := Parse(s); err == nil {
			t.Fatalf("Parse(%q) accepted", s)
		}
	}
}

// TestBackends signs and verifies under each available backend, and checks
// each verifies the other's signatures (both are low-S RFC 6979 or native
// equivalents, so signatures cross-verify).
func TestBackends(t *testing.T) {
	defer func() { _ = Install(Go) }()
	priv, _ := ec.PrivateKeyFromBytes([]byte("bflow sigbackend test key 000001"))
	digest := sha256.Sum256([]byte("bflow"))
	backends := []Backend{Go}
	if NativeAvailable() {
		backends = append(backends, Native)
	} else if err := Install(Native); err == nil {
		t.Fatal("Native installed in a binary without it")
	}
	t.Logf("backends compiled in: %v", backends)
	var sigs []*ec.Signature
	for _, b := range backends {
		if err := Install(b); err != nil {
			t.Fatal(err)
		}
		if Name() != b {
			t.Fatalf("Name() = %q after installing %q", Name(), b)
		}
		sig, err := priv.Sign(digest[:])
		if err != nil {
			t.Fatal(err)
		}
		sigs = append(sigs, sig)
	}
	for _, b := range backends {
		_ = Install(b)
		for i, sig := range sigs {
			if !sig.Verify(digest[:], priv.PubKey()) {
				t.Fatalf("%s did not verify the signature made under %s", b, backends[i])
			}
			wrong := sha256.Sum256([]byte("other"))
			if sig.Verify(wrong[:], priv.PubKey()) {
				t.Fatalf("%s verified a wrong digest", b)
			}
		}
	}
	got := InstallDefault()
	if NativeAvailable() != (got == Native) {
		t.Fatalf("InstallDefault chose %q", got)
	}
	if err := Install("x"); err == nil {
		t.Fatal("unknown backend installed")
	}
}
