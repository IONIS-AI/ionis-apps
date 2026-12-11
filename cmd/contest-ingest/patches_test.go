package main

import (
	"reflect"
	"strings"
	"testing"
)

// Every change the parser makes to a value is named in patches; a line read as-is has none.
func TestPatchesNameEveryChange(t *testing.T) {
	cases := []struct {
		line    string
		patches []string
		check   func(q *QSO) string
	}{
		{"QSO: 14025 CW 2024-11-23 1257 K1ABC 599 05 DL1XYZ 599 14", nil, nil},
		{"QSO: 14025 cw 2024-11-23 1257 k1abc 599 05 DL1XYZ 599 14", []string{"mode-upcased", "call-upcased"}, func(q *QSO) string {
			if q.Mode != "CW" || q.Call1 != "K1ABC" {
				return q.Mode + " " + q.Call1
			}
			return ""
		}},
		{"QSO: 14025 CW 2024-11-23 1257Z K1ABC 599 05 DL1XYZ 599 14", []string{"time-z-dropped"}, nil},
		{"QSO: 14025 CW 2024-11-23 125730 K1ABC 599 05 DL1XYZ 599 14", []string{"time-seconds-dropped"}, nil},
		{"QSO: 14025 CW 2024-11-23 18105 K1ABC 599 05 DL1XYZ 599 14", []string{"time-digits-cut"}, func(q *QSO) string {
			if q.Timestamp.Format("1504") != "1810" {
				return q.Timestamp.Format("1504")
			}
			return ""
		}},
		{"QSO: 14025 CW 2024-11-23 7 K1ABC 599 05 DL1XYZ 599 14", []string{"time-zero-padded"}, nil},
		{"QSO: 14025 CW 11/23/2024 1257 K1ABC 599 05 DL1XYZ 599 14", []string{"date-us-format"}, nil},
		{"QSO: 1868.79 CW 2024-11-23 1257 K1ABC 599 05 DL1XYZ 599 14", []string{"frequency-fraction-dropped"}, func(q *QSO) string {
			if q.Frequency != 1868 {
				return "frequency"
			}
			return ""
		}},
		{"QSO: 14025 CW 2024-11-23 1257 *** 599 05 DL1XYZ 599 14", []string{"call-from-header"}, nil},
		{"QSO: 14025 CW 2024-11-23 1257 K1ABC 599 05 7Q1 599 14", []string{"their-call-positional"}, nil},
		// Bytes that aren't valid UTF-8 are kept as sent, not replaced with U+FFFD.
		{"QSO: 14025 CW 2024-11-23 1257 K1ABC 599 05 DL1X\xffZ 599 14", []string{"their-call-positional"}, func(q *QSO) string {
			if q.Call2 != "DL1X\xffZ" {
				return "call_2 changed: " + q.Call2
			}
			return ""
		}},
	}
	for _, c := range cases {
		q, err := parseQSOLine(strings.Fields(c.line), "W1HDR", "CQ-WW-CW")
		if err != nil {
			t.Errorf("%q: %v", c.line, err)
			continue
		}
		if !reflect.DeepEqual(q.Patches, c.patches) && !(len(q.Patches) == 0 && len(c.patches) == 0) {
			t.Errorf("%q: patches %v, want %v", c.line, q.Patches, c.patches)
		}
		if c.check != nil {
			if msg := c.check(q); msg != "" {
				t.Errorf("%q: %s", c.line, msg)
			}
		}
	}
}

// A frequency UInt32 kHz can't hold is refused (a parse-failed row), never wrapped.
func TestFrequencyOutOfRangeRefused(t *testing.T) {
	for _, f := range []string{"-7000", "4294967296", "NaN", "Inf"} {
		if _, err := parseQSOLine(strings.Fields("QSO: "+f+" CW 2024-11-23 1257 K1ABC 599 05 DL1XYZ 599 14"), "", "CQ-WW-CW"); err == nil {
			t.Errorf("%s: accepted", f)
		} else if rejectReason(err) != "bad frequency" {
			t.Errorf("%s: reason %q", f, rejectReason(err))
		}
	}
}
