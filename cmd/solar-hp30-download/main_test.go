package main

import (
	"testing"
	"time"
)

func TestCoverage(t *testing.T) {
	head := "# Hp30 header\n#YYY MM DD hh.h\n"
	first := "1985 01 01 00.0 00.25 0.00000 0.25000 0.333 2 1\n"
	last := "2026 12 14 23.5 23.75 15322.97917 15323.00000 1.000 4 0\n"
	recv := time.Date(2026, 12, 15, 2, 50, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"whole", head + first + last, true},
		{"cut short", head + first + "2010 06 01 00.0 00.25 0 0 1.0 2 1\n", false},
		{"no start", head + last, false},
		{"cut mid-line", head + first + "2026 1", false},
		{"cut inside the last record", head + first + "2026 12 14 23.5 23.75 15322.9", false},
		{"cut mid-day", head + first + "2026 12 14 12.0 12.25 0 0 1.0 2 0\n", false},
	} {
		if err := coverage([]byte(tc.body), recv); (err == nil) != tc.ok {
			t.Errorf("%s: err %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}
