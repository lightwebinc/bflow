package main

import (
	"strings"
	"testing"
)

func TestParseChannels(t *testing.T) {
	a := strings.Repeat("ab", 32)
	b := strings.Repeat("cd", 32)
	got, err := parseChannels([]string{a, b})
	if err != nil || len(got) != 2 || got[0].String() != a || got[1].String() != b {
		t.Fatalf("two channels: %v %v", got, err)
	}
	many := make([]string, maxChannels+1)
	for i := range many {
		many[i] = a
	}
	for name, ids := range map[string][]string{
		"none":      nil,
		"repeat":    {a, b, a},
		"not hex":   {strings.Repeat("zz", 32)},
		"too short": {"abcd"},
		"too many":  many,
	} {
		if _, err := parseChannels(ids); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
