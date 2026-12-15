package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// window is a NOAA Kp response of n readings, the last as given.
func window(n int, last string) string {
	el := make([]string, 0, n)
	for i := 0; i < n-1; i++ {
		t := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * 3 * time.Hour)
		el = append(el, fmt.Sprintf(`{"time_tag":"%s","Kp":2.33,"a_running":9,"station_count":8}`, t.Format("2006-01-02T15:04:05")))
	}
	return "[" + strings.Join(append(el, last), ",") + "]"
}

func TestCheckBody(t *testing.T) {
	good := `{"time_tag":"2026-12-15T06:00:00","Kp":2.33,"a_running":9,"station_count":8}`
	nullKp := `{"time_tag":"2026-12-15T06:00:00","Kp":null,"a_running":9}`
	for _, tc := range []struct {
		name, body string
		keep       bool
	}{
		{"noaa_kp_index.json", window(56, good), true},
		{"noaa_kp_index.json", window(56, nullKp), true},                                                     // nulls are NOAA's; kept
		{"noaa_kp_index.json", window(56, `{"time_tag":"2026-12-08T00:00:00","Kp":1,"a_running":4}`), false}, // a time twice
		{"noaa_kp_index.json", window(1, good), false},                                                       // a partial window
		{"noaa_kp_index.json", window(56, `{}`), false},                                                      // last reading unreadable
		{"noaa_kp_index.json", `<html>Service Unavailable</html>`, false},
		{"noaa_kp_index.json", `{"error":"down"}`, false},
		{"noaa_kp_index.json", `[]`, false},
		{"noaa_kp_index.json", `[["time_tag","Kp"],["x","2"]]`, false}, // the old shape
		{"noaa_solar_flux.json", `{"Flux":"150"}`, true},
		{"noaa_solar_flux.json", `<html>`, false},
		{"penticton_flux.txt", `<html>`, true}, // not JSON: only the .json files are checked
	} {
		if err := checkBody(tc.name, []byte(tc.body)); (err == nil) != tc.keep {
			t.Errorf("%s %.60q: err %v, want kept=%v", tc.name, tc.body, err, tc.keep)
		}
	}
}
