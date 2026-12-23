package station

import (
	"errors"
	"path/filepath"
	"testing"
)

// TestStateLocks: a state file has one writer. A command on one file is
// refused while a payee daemon holds the directory or another command holds
// the file, and two commands on different files of one directory run side
// by side.
func TestStateLocks(t *testing.T) {
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a.json"), filepath.Join(dir, "b.json")
	relA, err := LockState(a)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockState(a); !errors.Is(err, ErrLocked) {
		t.Fatalf("the same file twice: %v", err)
	}
	relB, err := LockState(b)
	if err != nil {
		t.Fatalf("another file of the directory: %v", err)
	}
	if _, err := LockStateDir(dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("a daemon beside two commands: %v", err)
	}
	relA()
	relB()
	relDir, err := LockStateDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LockState(a); !errors.Is(err, ErrLocked) {
		t.Fatalf("a command while the daemon holds the directory: %v", err)
	}
	if _, err := LockStateDir(dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("two daemons: %v", err)
	}
	relDir()
	relA, err = LockState(a)
	if err != nil {
		t.Fatalf("after the daemon stopped: %v", err)
	}
	relA()
	if rel, err := LockState(""); err != nil {
		t.Fatal(err)
	} else {
		rel()
	}
}
