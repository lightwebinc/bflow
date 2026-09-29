package enforce

import (
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/lightwebinc/bflow/core/canon"
)

// Evidence is what an escalation carries (docs/enforcement.md
// "Observability": every enforcement transition carries the predicate inputs
// and the last summary hashes, so a suspension is explainable after the
// fact).
type Evidence struct {
	At                string   `json:"at"`
	Channel           string   `json:"channel_id"`
	DelinquencyAction string   `json:"delinquency_action"`
	Inputs            Inputs   `json:"inputs"`
	LapseAction       string   `json:"lapse_action"`
	LapseSince        string   `json:"lapse_since"`
	Payer             string   `json:"payer"`
	Subjects          []string `json:"subjects"`
}

// Escalator is the durable path (design 3.14, section 7): notify, suspend
// through the broker's reversible suspend primitive, and ultimately close.
// It returns the action the gate applies while the channel is delinquent.
// The PoC implementation is RecordEscalator; the broker, the notifier and
// channel close are the commercial seam.
type Escalator interface {
	Escalate(ev Evidence) (Action, error)
}

// DelinquencyActionFor maps a contract's delinquency_action to the gate's
// action: "notify" keeps the lapse action, "suspend" and "close" drop
// (the broker's suspend stops delivery at every edge).
func DelinquencyActionFor(delinquencyAction, lapseAction string) Action {
	switch delinquencyAction {
	case "suspend", "close":
		return ActionDropped
	}
	return Terms{LapseAction: lapseAction}.lapseAction()
}

// RecordEscalator appends each escalation as one canonical JSON line to a
// file (the PoC's "escalation record with the evidence") and applies
// DelinquencyActionFor. With no Path it only keeps the records in memory.
type RecordEscalator struct {
	Path string

	mu      sync.Mutex
	records []Evidence
}

// Escalate implements Escalator.
func (r *RecordEscalator) Escalate(ev Evidence) (Action, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, ev)
	if len(r.records) > 1024 {
		r.records = r.records[len(r.records)-1024:]
	}
	act := DelinquencyActionFor(ev.DelinquencyAction, ev.LapseAction)
	if r.Path == "" {
		return act, nil
	}
	b, err := canon.Marshal(ev)
	if err != nil {
		return act, err
	}
	f, err := os.OpenFile(r.Path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return act, err
	}
	_, werr := f.Write(append(b, '\n'))
	serr := f.Sync()
	cerr := f.Close()
	return act, errors.Join(werr, serr, cerr)
}

// Records returns the escalations seen, oldest first.
func (r *RecordEscalator) Records() []Evidence {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Evidence(nil), r.records...)
}

// AtomicWrite writes data to path through a temporary file in the same
// directory, synced and renamed over path, then syncs the directory: a
// reader sees the old file or the new one, never a torn one.
func AtomicWrite(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	ok = true
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
