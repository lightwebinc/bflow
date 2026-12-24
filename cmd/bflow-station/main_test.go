package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// TestStationStartsAndStops starts bflow-station on a temp config with one
// net-settle neighbor (unreachable: its connect error is logged) and one
// prepay customer, and stops it with its context: exit 0.
func TestStationStartsAndStops(t *testing.T) {
	chain, err := labchain.New(labchain.Options{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(station.LabChainHandler(chain))
	defer ts.Close()
	dir := t.TempDir()
	self, peer := keys.LabDeriver("bflow-station x"), keys.LabDeriver("bflow-station p")
	c := summary.ExampleContractV4("bflow-station test", contract.SchemaFlow5V1, []string{"link-x-p"}, []string{contract.DirEgress})
	c.Arrangement.Discipline = contract.DisciplineNetSettle
	c.Parties.Payer = contract.Party{IdentityKey: keys.PubKeyHex(self.IdentityKey()), Role: "station"}
	c.Parties.Payee = contract.Party{IdentityKey: keys.PubKeyHex(peer.IdentityKey()), Role: "station"}
	cb, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	cpath := filepath.Join(dir, "x-p.contract.json")
	if err := os.WriteFile(cpath, cb, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		LabKey: "bflow-station x", Chain: strings.TrimPrefix(ts.URL, "http://"), Listen: "127.0.0.1:0",
		StateDir: filepath.Join(dir, "state"), Step: "5ms", LabMine: true,
		Neighbors: []Neighbor{
			{Name: "p", Key: keys.PubKeyHex(peer.IdentityKey()), Relation: station.RelationPeer,
				Pays: &Pays{Contract: cpath, State: filepath.Join(dir, "x-p.json"), Addr: "127.0.0.1:1"}},
			{Name: "c", Key: keys.PubKeyHex(keys.LabDeriver("bflow-station c").IdentityKey()), Relation: station.RelationCustomer},
		},
	}
	b, _ := json.Marshal(cfg)
	path := filepath.Join(dir, "host.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var log syncBuf
	done := make(chan int, 1)
	go func() { done <- run(ctx, path, &log) }()
	// No wall-clock bound: the run's own deadline is the limit.
	for !strings.Contains(log.String(), "neighbor p: connect") {
		select {
		case code := <-done:
			t.Fatalf("exited %d: %s", code, log.String())
		default:
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit %d: %s", code, log.String())
	}
	if !strings.Contains(log.String(), "listening on 127.0.0.1:") || !strings.Contains(log.String(), "stopped") {
		t.Fatalf("log: %s", log.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "x-p.json")); err != nil {
		t.Fatalf("the payer half's state file: %v", err)
	}
}

// TestStationConfigRefused: a missing or incomplete config exits 2.
func TestStationConfigRefused(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.json")
	_ = os.WriteFile(bad, []byte(`{"chain":"127.0.0.1:1","listen":"127.0.0.1:0"}`), 0o600)
	unknown := filepath.Join(dir, "unknown.json")
	_ = os.WriteFile(unknown, []byte(`{"chian":"x"}`), 0o600)
	for _, p := range []string{"", filepath.Join(dir, "none.json"), bad, unknown} {
		var log syncBuf
		if code := run(context.Background(), p, &log); code != 2 {
			t.Fatalf("%q: exit %d", p, code)
		}
	}
}
