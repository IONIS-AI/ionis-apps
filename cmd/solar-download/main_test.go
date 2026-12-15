package main

import (
	"fmt"
	"strings"
	"testing"
)

// window is a NOAA Kp response of n readings, the last as given.
func window(n int, last string) string {
	el := make([]string, 0, n)
	for i := 0; i < n-1; i++ {
		el = append(el, fmt.Sprintf(`{"time_tag":"2026-12-08T%02d:00:00","Kp":2.33,"a_running":9,"station_count":8}`, i%24))
	}
	return "[" + strings.Join(append(el, last), ",") + "]"
}

func TestCheckBody(t *testing.T) {
	good := `{"time_tag":"2026-12-15T00:00:00","Kp":2.33,"a_running":9,"station_count":8}`
	nullKp := `{"time_tag":"2026-12-15T00:00:00","Kp":null,"a_running":9}`
	for _, tc := range []struct {
		name, body string
		keep, live bool
	}{
		{"noaa_kp_index.json", window(56, good), true, true},
		{"noaa_kp_index.json", window(56, nullKp), true, false}, // kept; the live file not replaced
		{"noaa_kp_index.json", window(1, good), false, false},   // a partial window
		{"noaa_kp_index.json", window(56, `{}`), false, false},  // last reading unreadable
		{"noaa_kp_index.json", `<html>Service Unavailable</html>`, false, false},
		{"noaa_kp_index.json", `{"error":"down"}`, false, false},
		{"noaa_kp_index.json", `[]`, false, false},
		{"noaa_kp_index.json", `[["time_tag","Kp"],["x","2"]]`, false, false}, // the old shape
		{"noaa_solar_flux.json", `{"Flux":"150"}`, true, true},
		{"noaa_solar_flux.json", `<html>`, false, false},
		{"penticton_flux.txt", `<html>`, true, true}, // not JSON: only the .json files are checked
	} {
		keep := checkBody(tc.name, []byte(tc.body)) == nil
		live := keep && checkLive(tc.name, []byte(tc.body)) == nil
		if keep != tc.keep || live != tc.live {
			t.Errorf("%s %.60q: keep %v live %v, want %v %v", tc.name, tc.body, keep, live, tc.keep, tc.live)
		}
	}
}
