package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestCoverage(t *testing.T) {
	head := "# Hp30 header\n#YYY MM DD hh.h\n"
	first := "1985 01 01 00.0 00.25 0.00000 0.25000 0.333 2 1\n"
	// A short whole series: 1985-01-01 00:00 to 1985-01-02 23:30, every half-hour.
	var whole strings.Builder
	for i := 0; i < 96; i++ {
		ts := time.Date(1985, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * 30 * time.Minute)
		h := float64(ts.Hour()) + float64(ts.Minute())/60
		fmt.Fprintf(&whole, "%s %04.1f %05.2f 0.0 0.0 1.000 4 0\n", ts.Format("2006 01 02"), h, h+0.25)
	}
	recv := time.Date(1985, 1, 3, 2, 50, 0, 0, time.UTC)
	gap := strings.Replace(whole.String(), "1985 01 01 12.0 12.25 0.0 0.0 1.000 4 0\n", "", 1)
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"whole", head + whole.String(), true},
		{"a half-hour missing", head + gap, false},
		{"off the grid", head + strings.Replace(whole.String(), "1985 01 01 12.0 ", "1985 01 01 12.009 ", 1), false},
		{"cut short", head + first + "1984 12 31 23.5 23.75 0 0 1.0 2 1\n", false},
		{"no start", head + strings.SplitN(whole.String(), "\n", 2)[1], false},
		{"cut mid-line", head + whole.String() + "1985 0", false},
		{"cut inside the last record", head + strings.TrimSuffix(whole.String(), "1.000 4 0\n"), false},
		{"cut mid-day", head + strings.Join(strings.SplitAfter(whole.String(), "\n")[:70], ""), false},
	} {
		if err := coverage([]byte(tc.body), recv); (err == nil) != tc.ok {
			t.Errorf("%s: err %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}
