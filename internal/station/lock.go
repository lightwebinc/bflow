package station

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// ErrLocked is a state file, or a state directory, that another process is
// using.
var ErrLocked = errors.New("station: the state is in use by another process")

// dirLockName is the lock file of a state directory.
const dirLockName = ".bflow.lock"

// A state file holds what a station has signed and what it must not sign
// again: two processes working from one file would each save over the
// other. So every command that writes state takes advisory locks (flock)
// first and holds them until it exits:
//
//   - a payee daemon locks its state directory, exclusively (LockStateDir);
//   - a command that works on one state file (a payer daemon, bflow-claim)
//     locks that file exclusively and its directory shared (LockState).
//
// A claim on a channel of a running payee daemon is therefore refused, and
// so is a second payer on the same state file. The locks are on files of
// their own (<state>.lock, <dir>/.bflow.lock): the state file itself is
// replaced by rename at every save. They are released when the process
// ends, however it ends.

// LockState locks one state file for a command that works on it alone. The
// returned function releases it.
func LockState(statePath string) (func(), error) {
	if statePath == "" {
		return func() {}, nil
	}
	dir, err := flockPath(filepath.Join(filepath.Dir(statePath), dirLockName), syscall.LOCK_SH)
	if err != nil {
		return nil, fmt.Errorf("%w: a payee daemon serves the directory of %s: %v", ErrLocked, statePath, err)
	}
	file, err := flockPath(statePath+".lock", syscall.LOCK_EX)
	if err != nil {
		_ = dir.Close()
		return nil, fmt.Errorf("%w: %s: %v", ErrLocked, statePath, err)
	}
	return func() { _ = file.Close(); _ = dir.Close() }, nil
}

// LockStateDir locks a payee daemon's state directory. The returned function
// releases it.
func LockStateDir(dir string) (func(), error) {
	if dir == "" {
		return func() {}, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	f, err := flockPath(filepath.Join(dir, dirLockName), syscall.LOCK_EX)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrLocked, dir, err)
	}
	return func() { _ = f.Close() }, nil
}

// flockPath opens (creating) the lock file at path and takes the lock
// without waiting.
func flockPath(path string, how int) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), how|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
