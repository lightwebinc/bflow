package lane

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Frame bounds (PoC bounds, not frozen).
const (
	// DefaultMaxFrame is the default frame bound: 1 MiB (design 3.15).
	DefaultMaxFrame = 1 << 20
	// MinFrame is the smallest frame bound a connection may be configured
	// with: room for an envelope with a small body.
	MinFrame = 1 << 10
	// frameHeader is the length prefix.
	frameHeader = 4
)

// Frame errors, testable with errors.Is.
var (
	ErrFrameTooLarge = errors.New("lane: frame above its bound")
	ErrFrameEmpty    = errors.New("lane: empty frame")
)

// ReadFrame reads one length-prefixed frame. The length is checked against
// max before the payload is allocated, so a hostile length costs four bytes
// of reading and nothing else.
func ReadFrame(r io.Reader, max int) ([]byte, error) {
	if max < MinFrame {
		max = MinFrame
	}
	var hdr [frameHeader]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return nil, ErrFrameEmpty
	}
	if uint64(n) > uint64(max) {
		return nil, fmt.Errorf("%w: %d bytes, bound %d", ErrFrameTooLarge, n, max)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return buf, nil
}

// WriteFrame writes one length-prefixed frame, refusing a payload above max.
func WriteFrame(w io.Writer, payload []byte, max int) error {
	if max < MinFrame {
		max = MinFrame
	}
	if len(payload) == 0 {
		return ErrFrameEmpty
	}
	if len(payload) > max {
		return fmt.Errorf("%w: %d bytes, bound %d", ErrFrameTooLarge, len(payload), max)
	}
	buf := make([]byte, frameHeader+len(payload))
	binary.BigEndian.PutUint32(buf, uint32(len(payload)))
	copy(buf[frameHeader:], payload)
	_, err := w.Write(buf)
	return err
}
