package solarparse

import (
	"strings"
	"testing"
	"time"
)

// Hp30 lines from the head and tail of Hp30_ap30_complete_series.txt, and a missing value.
const hp30Sample = `# Hp30 and ap30
#YYY MM DD hh.h hh._m        days      days_m   Hp30 ap30 D
1985 01 01 00.0 00.25 19359.00000 19359.01042  4.000   27 0
1985 01 01 00.5 00.75 19359.02083 19359.03125  3.333   18 0
2026 12 14 23.5 23.75 34681.97917 34681.98958 -1.000   -1 0
`

func TestGFZHalfHours(t *testing.T) {
	rows, err := ParseGFZFile(strings.NewReader(hp30Sample))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("%d rows, want 3", len(rows))
	}
	want := []time.Time{
		time.Date(1985, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1985, 1, 1, 0, 30, 0, 0, time.UTC),
		time.Date(2026, 12, 14, 23, 30, 0, 0, time.UTC),
	}
	for i, r := range rows {
		if r.ParseErr != "" || !r.T.Equal(want[i]) {
			t.Errorf("row %d: T %v err %q, want %v", i, r.T, r.ParseErr, want[i])
		}
	}
	if *rows[1].Value != 3.333 || *rows[1].Ap != 18 || *rows[1].Definitive != 0 {
		t.Errorf("second line parsed wrong: %+v", rows[1])
	}
	if rows[2].Value != nil || rows[2].Ap != nil {
		t.Errorf("-1 line must be no value, got %v %v", rows[2].Value, rows[2].Ap)
	}
}

func TestNOAAKp(t *testing.T) {
	rows, err := ParseNOAAKp([]byte(`[{"time_tag":"2026-12-08T00:00:00","Kp":1.33,"a_running":5,"station_count":8},
{"time_tag":"2026-12-08T03:00:00","Kp":null,"a_running":null,"station_count":null},
{"time_tag":"bad","Kp":1}]`))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("%d rows", len(rows))
	}
	r := rows[0]
	if r.ParseErr != "" || !r.T.Equal(time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)) || *r.Kp != float32(1.33) || *r.ARunning != 5 || *r.StationCount != 8 {
		t.Errorf("first element wrong: %+v", r)
	}
	if rows[1].ParseErr != "" || rows[1].Kp != nil || rows[1].ARunning != nil || rows[1].StationCount != nil {
		t.Errorf("nulls must be nil: %+v", rows[1])
	}
	if rows[2].ParseErr == "" {
		t.Errorf("a bad time_tag must be unreadable: %+v", rows[2])
	}
	if _, err := ParseNOAAKp([]byte(`{"error":"moved"}`)); err == nil {
		t.Error("an object, not an array, must be an error")
	}
}
