package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lightwebinc/bflow/core/contract"
)

// TestExampleContractVersions: bflow-sim contract writes a contract of each
// version that a reader takes; -version 5 names each -term document by its
// SHA-256, sorted by kind, with the recommended party limits.
func TestExampleContractVersions(t *testing.T) {
	dir := t.TempDir()
	order, agreement := filepath.Join(dir, "order.txt"), filepath.Join(dir, "agreement.txt")
	for p, text := range map[string]string{order: "order 1\n", agreement: "agreement\n"} {
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range []string{"3", "4", "5"} {
		args := []string{"-version", v}
		if v == "5" {
			args = append(args, "-term", "order="+order, "-term", "agreement="+agreement)
		}
		var out bytes.Buffer
		if code := exampleContract(args, &out); code != 0 {
			t.Fatalf("version %s: exit %d", v, code)
		}
		c, err := contract.Decode(bytes.TrimSpace(out.Bytes()))
		if err != nil {
			t.Fatalf("version %s: %v", v, err)
		}
		if got := c.Version; got != map[string]uint64{"3": 3, "4": 4, "5": 5}[v] {
			t.Fatalf("version %s: wrote version %d", v, got)
		}
		if v != "5" {
			continue
		}
		ts := contract.TermsOf(c)
		a, o := sha256.Sum256([]byte("agreement\n")), sha256.Sum256([]byte("order 1\n"))
		if len(ts) != 2 || ts[0].Kind != "agreement" || ts[0].Ref != hex.EncodeToString(a[:]) || ts[1].Ref != hex.EncodeToString(o[:]) {
			t.Fatalf("terms %+v", ts)
		}
		if l, ok := contract.PartyLimitsOf(c); !ok || l != contract.RecommendedPartyLimits(c.Settlement.ConfirmationDepth) {
			t.Fatalf("limits %+v", l)
		}
		if !strings.Contains(out.String(), `"header_stale_sec":10800`) {
			t.Fatalf("contract %s", out.String())
		}
	}
	if code := exampleContract([]string{"-version", "4", "-term", "order=" + order}, &bytes.Buffer{}); code != 2 {
		t.Fatalf("-term without version 5: exit %d", code)
	}
}
