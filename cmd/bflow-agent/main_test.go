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

// TestMeterRequired: no -meter refuses to start; none must be explicit.
func TestMeterRequired(t *testing.T) {
	if checkMeter("") == nil {
		t.Fatal("an empty -meter was accepted")
	}
	for _, spec := range []string{"none", "usage-tee:http://127.0.0.1:9700/v1/usage/tee:e1"} {
		if err := checkMeter(spec); err != nil {
			t.Fatalf("%s: %v", spec, err)
		}
	}
	key := "02" + strings.Repeat("cd", 32)
	ch := strings.Repeat("ab", 32)
	if rc := run([]string{"-payee-key", key, "-channel", ch, "-http", "127.0.0.1:0"}); rc != 2 {
		t.Fatalf("no -meter: exit %d, want 2", rc)
	}
}
