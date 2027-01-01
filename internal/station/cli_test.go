package station

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/internal/summary"
)

// TestLoadDeriverKeyMode: a key file group or others may read is refused;
// mode 0600 is taken.
func TestLoadDeriverKeyMode(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "id.key")
	if err := os.WriteFile(path, []byte(strings.Repeat("11", 32)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDeriver(path, ""); err != nil {
		t.Fatalf("0600: %v", err)
	}
	for _, m := range []os.FileMode{0o640, 0o604, 0o620} {
		if err := os.Chmod(path, m); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadDeriver(path, ""); err == nil || !strings.Contains(err.Error(), "chmod 600") {
			t.Fatalf("%04o: %v", m, err)
		}
	}
}

// TestMeterSpecRefusals: a meter that cannot serve the contract is an error
// and no adapter at all: a nil pointer in the interface would be polled.
func TestMeterSpecRefusals(t *testing.T) {
	t.Parallel()
	mk := func(schema string) *contract.Contract {
		subject := "s"
		if schema == contract.SchemaBgwV1 {
			subject = "02" + strings.Repeat("11", 32)
		}
		return summary.ExampleContractV4("meter "+schema, schema, []string{subject}, []string{contract.DirEgress})
	}
	usage, flow, bgw := mk(contract.SchemaUsageV1), mk(contract.SchemaFlow5V1), mk(contract.SchemaBgwV1)
	for _, tc := range []struct {
		spec string
		c    *contract.Contract
		ok   bool
	}{
		{"usage-tee:http://127.0.0.1:1/v1/usage/tee", usage, true},
		{"usage-tee:http://127.0.0.1:1/v1/usage/tee", flow, false},
		{"usage-tee:http://127.0.0.1:1", usage, false}, // no path
		{"usagerecord:/nonexistent", flow, false},
		{"bgw-tap:http://127.0.0.1:1/t", bgw, true},
		{"bgw-tap:http://127.0.0.1:1/t", flow, false},
		{"bgw-tap:http://192.0.2.1/t", bgw, false}, // not loopback
		{"flow5-tap:http://127.0.0.1:1/t", usage, false},
		{"flow5:l:1", usage, false},
		{"none", flow, true},
	} {
		a, err := MeterSpec(tc.spec, tc.c, time.Now)
		if (err == nil) != tc.ok || (err != nil && a != nil) {
			t.Errorf("%s on %s: adapter %v, %v", tc.spec, tc.c.Arrangement.LeafSchema, a, err)
		}
		if err := MeterServes(tc.spec, tc.c); (err == nil) != tc.ok {
			t.Errorf("%s on %s served: %v", tc.spec, tc.c.Arrangement.LeafSchema, err)
		}
	}
	if err := MeterServes("usagerecord:/nonexistent", usage); err == nil {
		t.Error("a record file that is not there serves a contract")
	}
	// The file is not opened: one with no writer yet would hold the payee.
	fifo := filepath.Join(t.TempDir(), "records")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := MeterServes("usagerecord:"+fifo, usage); err != nil {
		t.Errorf("a pipe: %v", err)
	}
}
