package main

import "testing"

func TestParseBytes(t *testing.T) {
	for s, want := range map[string]int64{"0": 0, "1000": 1000, "512M": 512 << 20, "4g": 4 << 30, "1T": 1 << 40} {
		if got, err := parseBytes(s); got != want || err != nil {
			t.Errorf("%q gave %d, %v", s, got, err)
		}
	}
	for _, s := range []string{"", "M", "-1", "4GB", "1.5G", "M4", "99999999T"} {
		if got, err := parseBytes(s); err == nil {
			t.Errorf("%q gave %d", s, got)
		}
	}
}
