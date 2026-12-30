package station

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lightwebinc/bflow/core/keys"
)

func labHex(label string) string { return keys.PubKeyHex(keys.LabDeriver(label).IdentityKey()) }

func ownersJSON(m map[string][]string) string {
	var b strings.Builder
	b.WriteString("{\n  \"v\": 1,\n  \"owners\": {")
	first := true
	for k, subs := range m {
		if !first {
			b.WriteString(",")
		}
		first = false
		fmt.Fprintf(&b, "\n    %q: [", k)
		for i, s := range subs {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%q", s)
		}
		b.WriteString("]")
	}
	b.WriteString("\n  }\n}\n")
	return b.String()
}

func writeOwners(t *testing.T, path, doc string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// TestParseOwners: plain and canonical JSON load; duplicates, bad keys,
// bad subjects, unknown members and other versions are refused.
func TestParseOwners(t *testing.T) {
	a := labHex("owner-a")
	good := ownersJSON(map[string][]string{a: {"consumer-7", "consumer-9"}})
	tb, err := ParseOwners([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tb[a]["consumer-9"]; !ok || len(tb[a]) != 2 {
		t.Fatalf("table: %v", tb)
	}
	canonical := `{"owners":{"` + a + `":["consumer-7"]},"v":1}`
	if _, err := ParseOwners([]byte(canonical)); err != nil {
		t.Fatalf("canonical: %v", err)
	}
	bad := map[string]string{
		"duplicate payer":   `{"v":1,"owners":{"` + a + `":["x"],"` + a + `":["y"]}}`,
		"duplicate subject": `{"v":1,"owners":{"` + a + `":["x","x"]}}`,
		"uppercase key":     `{"v":1,"owners":{"` + strings.ToUpper(a) + `":["x"]}}`,
		"short key":         `{"v":1,"owners":{"` + a[:64] + `":["x"]}}`,
		"04 prefix":         `{"v":1,"owners":{"04` + a[2:] + `":["x"]}}`,
		"not on curve":      `{"v":1,"owners":{"02` + strings.Repeat("ff", 32) + `":["x"]}}`,
		"empty subject":     `{"v":1,"owners":{"` + a + `":[""]}}`,
		"space in subject":  `{"v":1,"owners":{"` + a + `":["a b"]}}`,
		"long subject":      `{"v":1,"owners":{"` + a + `":["` + strings.Repeat("s", 129) + `"]}}`,
		"version":           `{"v":2,"owners":{}}`,
		"no version":        `{"owners":{}}`,
		"no owners":         `{"v":1}`,
		"unknown member":    `{"v":1,"owners":{},"extra":1}`,
		"not json":          `{"v":1,`,
		"subjects not list": `{"v":1,"owners":{"` + a + `":"x"}}`,
	}
	for name, doc := range bad {
		if _, err := ParseOwners([]byte(doc)); !errors.Is(err, ErrOwners) {
			t.Errorf("%s: %v", name, err)
		}
	}
	big := []byte(`{"v":1,"owners":{},"pad":"` + strings.Repeat("x", MaxOwnersBytes) + `"}`)
	if _, err := ParseOwners(big); !errors.Is(err, ErrOwners) {
		t.Errorf("over the bound: %v", err)
	}
}

// TestOwnersFileReload: lookups, an unknown payer, a reload when the file
// changes and on Reload (SIGHUP), and a bad file that keeps the last good
// table.
func TestOwnersFileReload(t *testing.T) {
	a, b := labHex("owner-a"), labHex("owner-b")
	path := filepath.Join(t.TempDir(), "owners.json")
	writeOwners(t, path, ownersJSON(map[string][]string{a: {"consumer-7"}}))
	if _, err := OpenOwners(context.Background(), filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("a missing file opened")
	}
	o, err := OpenOwners(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	o.every = 0 // check the file on every lookup
	var notes atomic.Int32
	o.Note = func(string, ...any) { notes.Add(1) }
	if !o.Owns(a, "consumer-7") || o.Owns(a, "consumer-9") || o.Owns(b, "consumer-7") {
		t.Fatal("first table")
	}
	// The file changes: the next lookup reloads it.
	writeOwners(t, path, ownersJSON(map[string][]string{a: {"consumer-7", "consumer-9"}, b: {"link-1"}}))
	if !o.Owns(a, "consumer-9") || !o.Owns(b, "link-1") {
		t.Fatal("changed file not reloaded")
	}
	// A bad file keeps the last good table, logged once, not on every lookup.
	writeOwners(t, path, `{"v":1,"owners":{"`+a+`":["x","x"]}}`)
	before := notes.Load()
	if !o.Owns(a, "consumer-9") || !o.Owns(b, "link-1") || !o.Owns(a, "consumer-9") {
		t.Fatal("bad file dropped the last good table")
	}
	if got := notes.Load() - before; got != 1 {
		t.Fatalf("bad file noted %d times", got)
	}
	if err := o.Reload(context.Background()); !errors.Is(err, ErrOwners) {
		t.Fatalf("reload of a bad file: %v", err)
	}
	if !o.Owns(b, "link-1") {
		t.Fatal("failed reload dropped the table")
	}
	// Fixed with the same size and time: only Reload (SIGHUP) sees it.
	fi, _ := os.Stat(path)
	fixed := `{"v":1,"owners":{"` + a + `":["x","y"]}}`
	if len(fixed) != int(fi.Size()) {
		t.Fatalf("test doc sizes differ: %d %d", len(fixed), fi.Size())
	}
	writeOwners(t, path, fixed)
	if err := os.Chtimes(path, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	if o.Owns(a, "y") {
		t.Fatal("reloaded with no change seen")
	}
	if err := o.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !o.Owns(a, "y") || o.Owns(b, "link-1") {
		t.Fatal("Reload did not swap the table")
	}
	// A removed file keeps the table too, logged once.
	_ = os.Remove(path)
	before = notes.Load()
	if !o.Owns(a, "y") || !o.Owns(a, "y") || !o.Owns(a, "y") {
		t.Fatal("removed file dropped the table")
	}
	if got := notes.Load() - before; got != 1 {
		t.Fatalf("removed file noted %d times", got)
	}
	// Back again: the next lookup loads it.
	writeOwners(t, path, ownersJSON(map[string][]string{b: {"z"}}))
	if !o.Owns(b, "z") {
		t.Fatal("restored file not reloaded")
	}
}

// TestOwnersHTTPS: an https source pinned by BFLOW_OWNERS_CA alone; a
// redirect is not followed, so the token never goes to another URL.
func TestOwnersHTTPS(t *testing.T) {
	a := labHex("owner-a")
	var elsewhere atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			elsewhere.Store(true)
		}
		_, _ = w.Write([]byte(ownersJSON(map[string][]string{a: {"forged"}})))
	}))
	t.Cleanup(other.Close)
	var redirect atomic.Bool
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer s3cret" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		if redirect.Load() {
			http.Redirect(w, r, other.URL+"/owners", http.StatusFound)
			return
		}
		_, _ = w.Write([]byte(ownersJSON(map[string][]string{a: {"consumer-7"}})))
	}))
	t.Cleanup(srv.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BFLOW_OWNERS_TOKEN", "s3cret")
	if _, err := OpenOwners(context.Background(), srv.URL+"/owners"); err == nil {
		t.Fatal("an unknown server certificate was trusted")
	}
	t.Setenv("BFLOW_OWNERS_CA", ca)
	o, err := OpenOwners(context.Background(), srv.URL+"/owners")
	if err != nil {
		t.Fatal(err)
	}
	if !o.Owns(a, "consumer-7") {
		t.Fatal("first table")
	}
	redirect.Store(true)
	if err := o.Reload(context.Background()); err == nil {
		t.Fatal("a redirect was followed")
	}
	if elsewhere.Load() || o.Owns(a, "forged") || !o.Owns(a, "consumer-7") {
		t.Fatal("the redirect target was reached or its table used")
	}
	t.Setenv("BFLOW_OWNERS_KEY", "/nonexistent")
	if _, err := OpenOwners(context.Background(), srv.URL+"/owners"); err == nil {
		t.Fatal("a key without a certificate opened")
	}
}

// TestOwnersURL: an http source on loopback with a bearer token, fetched
// on Reload only; a failed fetch keeps the last good table.
func TestOwnersURL(t *testing.T) {
	a := labHex("owner-a")
	var doc atomic.Value
	doc.Store(ownersJSON(map[string][]string{a: {"consumer-7"}}))
	var fail atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer s3cret" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		if fail.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(doc.Load().(string)))
	}))
	t.Cleanup(srv.Close)
	if _, err := OpenOwners(context.Background(), srv.URL+"/owners"); err == nil {
		t.Fatal("opened without the token")
	}
	t.Setenv("BFLOW_OWNERS_TOKEN", "s3cret")
	o, err := OpenOwners(context.Background(), srv.URL+"/owners")
	if err != nil {
		t.Fatal(err)
	}
	if !o.Remote() || !o.Owns(a, "consumer-7") || o.Owns(a, "consumer-9") {
		t.Fatal("first table")
	}
	doc.Store(ownersJSON(map[string][]string{a: {"consumer-9"}}))
	if !o.Owns(a, "consumer-7") {
		t.Fatal("a URL source reloaded on a lookup")
	}
	if err := o.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if o.Owns(a, "consumer-7") || !o.Owns(a, "consumer-9") {
		t.Fatal("reload")
	}
	fail.Store(true)
	if err := o.Reload(context.Background()); err == nil {
		t.Fatal("failed fetch reloaded")
	}
	if !o.Owns(a, "consumer-9") {
		t.Fatal("failed fetch dropped the table")
	}
	for _, u := range []string{"http://192.0.2.1/owners", "https://user:pw@example.com/o", "https://example.com/o?x=1", "ftp://example.com/o"} {
		if _, err := OpenOwners(context.Background(), u); err == nil {
			t.Errorf("%s opened", u)
		}
	}
	t.Setenv("BFLOW_OWNERS_CERT", "/nonexistent")
	if _, err := OpenOwners(context.Background(), srv.URL+"/owners"); err == nil {
		t.Fatal("a partial client certificate opened")
	}
}

// TestProposalSubjectOwners: with an owners table a payee accepts a
// proposal whose subjects its payer owns and refuses one naming a subject
// it does not own, or from a payer the table does not list
// (subject_not_owned).
func TestProposalSubjectOwners(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owners.json")
	writeOwners(t, path, ownersJSON(map[string][]string{
		labHex("owner-a"): {"cu_owner_a0", "cu_owner_a1"},
	}))
	o, err := OpenOwners(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	o.every = 0 // check the file on every lookup
	r := newRig(t, nil)
	r.qcfg.Policy.SubjectAllowed = o.Allowed
	r.start()
	if got := proposeAs(t, r, "owner-a", floodContract("owner-a", "a0", "cu_owner_a0")); got != "accept" {
		t.Fatalf("owned subject: %s", got)
	}
	c := floodContract("owner-a", "a1", "cu_owner_a1")
	c.Arrangement.Subjects = []string{"cu_owner_a1", "cu_owner_b0"}
	if got := proposeAs(t, r, "owner-a", c); got != RefuseSubjectNotOwned {
		t.Fatalf("one subject not owned: %s", got)
	}
	if got := proposeAs(t, r, "owner-b", floodContract("owner-b", "b0", "cu_owner_b0")); got != RefuseSubjectNotOwned {
		t.Fatalf("unknown payer: %s", got)
	}
	// The broker writes b in: the next proposal sees it.
	writeOwners(t, path, ownersJSON(map[string][]string{
		labHex("owner-a"): {"cu_owner_a0", "cu_owner_a1"},
		labHex("owner-b"): {"cu_owner_b0"},
	}))
	if got := proposeAs(t, r, "owner-b", floodContract("owner-b", "b1", "cu_owner_b0")); got != "accept" {
		t.Fatalf("after reload: %s", got)
	}
}
