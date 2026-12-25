package station

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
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
