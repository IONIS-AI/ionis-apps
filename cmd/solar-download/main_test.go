package main

import "testing"

func TestCheckBody(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"noaa_kp_index.json", `[{"time_tag":"2026-12-15T00:00:00","Kp":2.33,"a_running":9,"station_count":8}]`, true},
		{"noaa_kp_index.json", `<html>Service Unavailable</html>`, false},
		{"noaa_kp_index.json", `{"error":"down"}`, false},
		{"noaa_kp_index.json", `[]`, false},
		{"noaa_kp_index.json", `[{}]`, false},
		{"noaa_kp_index.json", `[{"time_tag":"2026-12-15T00:00:00","Kp":null,"a_running":9}]`, false}, // no usable reading
		{"noaa_kp_index.json", `[["time_tag","Kp"],["x","2"]]`, false},                                // the old array-of-arrays shape
		{"noaa_solar_flux.json", `{"Flux":"150"}`, true},
		{"noaa_solar_flux.json", `<html>`, false},
		{"penticton_flux.txt", `<html>`, true}, // not JSON: only the .json files are checked here
	} {
		if err := checkBody(tc.name, []byte(tc.body)); (err == nil) != tc.ok {
			t.Errorf("%s %q: err %v, want ok=%v", tc.name, tc.body, err, tc.ok)
		}
	}
}
