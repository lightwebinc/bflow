package meter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
)

// ErrNoWriter: a pipe of records that no process has open for writing.
var ErrNoWriter = errors.New("meter: no process writes the pipe")

// UsageRecordPipe is the live twin of UsageRecordLines: an Adapter over a
// named pipe of listener records, one JSON object per line. A Poll never
// waits. It returns the readings of the lines that are in, up to MaxPerPoll
// lines; none from a pipe that a writer holds open is an answer (the source
// is idle), and from one that no writer does it is ErrNoWriter, until a
// writer opens the pipe again. A line that does not parse or map, or is over
// MaxRecordBytes, is counted in Refused and skipped. A pipe made again at the
// same path is opened in place of the old one once nobody writes that.
type UsageRecordPipe struct {
	cfg        UsageRecordConfig
	path       string
	f          *os.File
	buf        []byte // read and not yet taken
	skip       bool   // the rest of a line over MaxRecordBytes is to be dropped
	MaxPerPoll int
	Refused    uint64
}

// OpenUsageRecordPipe opens the named pipe at path. It does not wait for a
// writer.
func OpenUsageRecordPipe(path string, cfg UsageRecordConfig) (*UsageRecordPipe, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return &UsageRecordPipe{cfg: cfg, path: path, f: f, MaxPerPoll: 4096}, nil
}

// maxPipeReads bounds the reads of one Poll, whatever the writer sends.
const maxPipeReads = 1024

// Poll implements Adapter.
func (a *UsageRecordPipe) Poll(ctx context.Context) ([]Reading, error) {
	var out []Reading
	for lines, reads := 0, 0; lines < a.MaxPerPoll && reads < maxPipeReads; {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if i := bytes.IndexByte(a.buf, '\n'); i >= 0 {
			if r, ok := a.take(a.buf[:i]); ok {
				out = append(out, r)
			}
			a.buf = a.buf[i+1:]
			lines++
			continue
		}
		if len(a.buf) > MaxRecordBytes {
			a.buf, a.skip = nil, true
		}
		reads++
		b, open, err := a.read()
		switch {
		case err != nil:
			return out, fmt.Errorf("%w: %v", ErrWire, err)
		case len(b) > 0:
			a.buf = append(a.buf, b...)
		case open:
			return out, nil
		default:
			// The writer is gone: what it left is its last line, never the
			// start of the next writer's first.
			if len(a.buf) > 0 || a.skip {
				lines++
			}
			if r, ok := a.take(a.buf); ok {
				out = append(out, r)
			}
			a.buf = nil
			if lines == 0 {
				a.reopen()
				return nil, ErrNoWriter
			}
			return out, nil
		}
	}
	return out, nil
}

// reopen opens the pipe at path when it is another one by now.
func (a *UsageRecordPipe) reopen() {
	now, err := os.Stat(a.path)
	was, err2 := a.f.Stat()
	if err != nil || err2 != nil || now.Mode()&os.ModeNamedPipe == 0 || os.SameFile(now, was) {
		return
	}
	if f, err := os.OpenFile(a.path, os.O_RDONLY|syscall.O_NONBLOCK, 0); err == nil {
		_ = a.f.Close()
		a.f = f
	}
}

// take maps a line, or ends one that is dropped.
func (a *UsageRecordPipe) take(line []byte) (Reading, bool) {
	if a.skip || len(line) > MaxRecordBytes {
		a.skip = false
		a.Refused++
		return Reading{}, false
	}
	return a.cfg.line(line, &a.Refused)
}

// read reads what is in the pipe now; with nothing in it, open is whether a
// writer holds it open.
func (a *UsageRecordPipe) read() (b []byte, open bool, err error) {
	rc, err := a.f.SyscallConn()
	if err != nil {
		return nil, false, err
	}
	b = make([]byte, 64<<10)
	n := 0
	if cerr := rc.Read(func(fd uintptr) bool {
		for {
			if n, err = syscall.Read(int(fd), b); !errors.Is(err, syscall.EINTR) {
				return true // also with nothing in it: never wait
			}
		}
	}); cerr != nil {
		return nil, false, cerr
	}
	if errors.Is(err, syscall.EAGAIN) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	return b[:n], n > 0, nil
}
