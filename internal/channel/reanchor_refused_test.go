package channel

import (
	"errors"
	"testing"
)

func TestReanchorRefusedWire(t *testing.T) {
	m := &ReanchorRefused{Leg: 2, Seq: 7, Reason: ReasonReanchorAboveCap}
	b, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"leg":2,"reason":"reanchor_above_cap","seq":7}` {
		t.Fatalf("body %s", b)
	}
	got, err := DecodeReanchorRefused(b)
	if err != nil || *got != *m {
		t.Fatalf("decode %+v: %v", got, err)
	}
	for _, bad := range []string{
		`{"leg":0,"reason":"reanchor_above_cap","seq":7}`,
		`{"leg":2,"reason":"","seq":7}`,
		`{"leg":2,"reason":"Above","seq":7}`,
		`{"leg":2,"reason":"reanchor_above_cap","seq":0}`,
		`{"extra":1,"leg":2,"reason":"reanchor_above_cap","seq":7}`,
	} {
		if _, err := DecodeReanchorRefused([]byte(bad)); !errors.Is(err, ErrWire) {
			t.Errorf("%s: %v", bad, err)
		}
	}
}

func TestReanchorCapSat(t *testing.T) {
	for _, c := range []struct{ deposit, bp, want uint64 }{
		{100_000, 1_000, 10_000},
		{100_000, 0, 0},
		{100_000, 10_000, 100_000},
		{99_999, 2_500, 24_999},
		{2_100_000_000_000_000, 9_999, 2_099_790_000_000_000},
	} {
		if got := ReanchorCapSat(c.deposit, c.bp); got != c.want {
			t.Errorf("%d at %d bp: %d, want %d", c.deposit, c.bp, got, c.want)
		}
	}
}
