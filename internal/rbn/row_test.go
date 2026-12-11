package rbn

import (
	"strings"
	"testing"
)

func conv(line string) (Row, string) { return Convert(strings.Split(line, ",")) }

func TestKeepsTheTenthAndTheSignedSpeed(t *testing.T) {
	r, reason := conv("K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01,-20,CW")
	if reason != "" {
		t.Fatal(reason)
	}
	if r.FrequencyHz != 1_808_500 || r.Speed != -20 || r.TxMode != "CW" || r.SNR != 6 || r.Band == 0 {
		t.Errorf("%+v", r)
	}
}

func TestElevenColumnsAndPlus00(t *testing.T) {
	r, reason := conv("WE4S,K,NA,3512.1,80m,F6GCP,F,EU,CQ,13,2009-03-01 00:00:04+00")
	if reason != "" || r.FrequencyHz != 3_512_100 || r.Speed != 0 || r.TxMode != "" || r.Timestamp.Year() != 2009 {
		t.Errorf("%q %+v", reason, r)
	}
}

func TestRejects(t *testing.T) {
	for line, want := range map[string]string{
		"K3FEF,K,NAX,1808.5,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01,20,CW":   "de_cont too long",
		"K3FEF,K,NA,1808.55,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01,20,CW":   "",
		"K3FEF,K,NA,1808.5555,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01,20,CW": "frequency finer than the unit",
		"K3FEF,K,NA,-1808.5,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01,20,CW":   "frequency negative",
		"K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,x,2026-12-01 00:00:01,20,CW":    "snr invalid",
		"K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01,99999,CW": "speed out of range",
		"K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,6,bad,20,CW":                    "timestamp invalid",
		"K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,6,1969-12-31 23:59:59,20,CW":    "timestamp out of range",
		"K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,6,2106-02-07 06:28:16,20,CW":    "timestamp out of range",
		"K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01.5,20,CW":  "timestamp out of range",
		"K3FEF,K,NA,1808.5,160m,K2YAZ,K,NA,CQ,6,2026-12-01 00:00:01,20":       "not 11 or 13 columns",
	} {
		if _, reason := conv(line); reason != want {
			t.Errorf("%s: %q, want %q", line, reason, want)
		}
	}
}
