package meter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestUsageRecordPipe: a poll of a live pipe returns what is in it and never
// waits; an idle pipe answers, one without a writer does not until a writer
// is back.
func TestUsageRecordPipe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := OpenUsageRecordPipe(path, UsageRecordConfig{Contract: usageContract()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.f.Close() }()
	poll := func(want int, werr error) {
		t.Helper()
		if got, err := a.Poll(context.Background()); len(got) != want || !errors.Is(err, werr) {
			t.Fatalf("%d readings, %v; want %d, %v", len(got), err, want, werr)
		}
	}
	open := func() *os.File {
		t.Helper()
		w, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	n := 0
	line := func() string {
		n++
		end := time.Date(2026, 9, 28, 0, n, 0, 0, time.UTC)
		return fmt.Sprintf(`{"consumer_id":"cu_lab000000001","edge_id":"e","bytes":1,"bytes_total":%d,"epoch":1,"record_id":"r%d","period_start":%q,"period_end":%q}`,
			n, n, end.Add(-time.Minute).Format(time.RFC3339), end.Format(time.RFC3339)) + "\n"
	}
	put := func(w *os.File, s string) {
		t.Helper()
		if _, err := w.WriteString(s); err != nil {
			t.Fatal(err)
		}
	}
	poll(0, ErrNoWriter)
	w := open()
	poll(0, nil) // idle
	put(w, line()+line())
	poll(2, nil)
	poll(0, nil)
	half := line()
	put(w, half[:40])
	poll(0, nil)
	put(w, half[40:])
	poll(1, nil)
	// A line over the bound is dropped whole, in any number of parts.
	for i := 0; i < 3; i++ {
		put(w, strings.Repeat("x", MaxRecordBytes))
		poll(0, nil)
	}
	put(w, "\n"+line())
	poll(1, nil)
	if a.Refused != 1 {
		t.Fatalf("refused %d", a.Refused)
	}
	// No more than MaxPerPoll lines a poll, and nothing lost.
	a.MaxPerPoll = 2
	put(w, line()+line()+line())
	poll(2, nil)
	poll(1, nil)
	// A writer that ends in a part line leaves nothing before the next one's.
	put(w, line()+line()[:30])
	_ = w.Close()
	poll(1, nil)
	poll(0, ErrNoWriter)
	poll(0, ErrNoWriter)
	w = open()
	put(w, line())
	poll(1, nil)
	poll(0, nil)
	if a.Refused != 2 {
		t.Fatalf("refused %d", a.Refused)
	}
	_ = w.Close()
	poll(0, ErrNoWriter)
	// The pipe is deleted and made again.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	poll(0, ErrNoWriter)
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	poll(0, ErrNoWriter)
	w = open()
	defer func() { _ = w.Close() }()
	put(w, line())
	poll(1, nil)
}

// TestUsageRecordPipeEndlessLine: a writer that never ends its line does not
// keep a poll running.
func TestUsageRecordPipeEndlessLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := OpenUsageRecordPipe(path, UsageRecordConfig{Contract: usageContract()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.f.Close() }()
	w, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	// It writes until the pipe is closed: a poll that did not end by itself
	// would end only at the limit, with an error.
	done := make(chan struct{})
	go func() {
		defer close(done)
		b := []byte(strings.Repeat("x", 4096))
		for {
			if _, err := w.Write(b); err != nil {
				return
			}
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if got, err := a.Poll(ctx); len(got) != 0 || err != nil || len(a.buf) > MaxRecordBytes+64<<10 {
		t.Fatalf("%d readings, %v, %d bytes held", len(got), err, len(a.buf))
	}
	_ = w.Close()
	<-done
}
