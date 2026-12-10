package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/IONIS-AI/ionis-apps/internal/bands"
)

func TestParseFixture(t *testing.T) {
	data, err := os.ReadFile("testdata/spots.json")
	if err != nil {
		t.Fatal(err)
	}
	rows, skipped, err := parseSpots(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 31 || skipped != (skipCounts{}) {
		t.Fatalf("parsed %d spots, skipped %+v", len(rows), skipped)
	}
	want := spot{
		id:           61939802,
		time:         time.Date(2026, 11, 30, 0, 0, 4, 0, time.UTC),
		frequencyKHz: 14074,
		band:         bands.Band20m,
		bandName:     "20m",
		activator:    "Q1AAA",
		mode:         "FT8",
		reference:    "AR-0412",
		parkName:     "Lagartija de las Dunas Natural Monument",
		locationDesc: "AR-B",
		grid6:        "GF01qk",
		spotter:      "Q1AAB",
		source:       "Web",
		comments:     "QRT",
	}
	if rows[0] != want {
		t.Errorf("first spot = %+v, want %+v", rows[0], want)
	}
	for _, col := range spotInput(rows) {
		if got := col.Data.Rows(); got != len(rows) {
			t.Errorf("column %s has %d rows, want %d", col.Name, got, len(rows))
		}
	}
}

func TestParseSpotsRejectsInvalidResponse(t *testing.T) {
	for _, data := range []string{`null`, `{}`, `"text"`, `[`, `[] {}`, `[1]`, `[[]]`, `[{"spotId":1,"frequency":"14074","spotTime":"2026-11-30T00:00:04"},null]`} {
		rows, skipped, err := parseSpots([]byte(data))
		if err == nil || rows != nil || skipped != (skipCounts{}) {
			t.Errorf("parseSpots(%s) = %v, %+v, %v, want rejection of the whole response", data, rows, skipped, err)
		}
	}
	rows, skipped, err := parseSpots([]byte(`[]`))
	if err != nil || len(rows) != 0 || skipped != (skipCounts{}) {
		t.Errorf("parseSpots([]) = %v, %+v, %v, want empty success", rows, skipped, err)
	}
}

func TestParseSpotsSkipsInvalidRows(t *testing.T) {
	const valid = `{"spotId":5,"frequency":"14074","spotTime":"2026-11-30T00:00:04"}`
	for _, tt := range []struct {
		name string
		row  string
		want skipCounts
	}{
		{"missing ID", `{"frequency":"14074","spotTime":"2026-11-30T00:00:04"}`, skipCounts{id: 1}},
		{"zero ID", strings.Replace(valid, `"spotId":5`, `"spotId":0`, 1), skipCounts{id: 1}},
		{"negative ID", strings.Replace(valid, `"spotId":5`, `"spotId":-1`, 1), skipCounts{id: 1}},
		{"string ID", strings.Replace(valid, `"spotId":5`, `"spotId":"5"`, 1), skipCounts{id: 1}},
		{"invalid frequency", strings.Replace(valid, `"14074"`, `"bad"`, 1), skipCounts{frequency: 1}},
		{"numeric frequency", strings.Replace(valid, `"14074"`, `14074`, 1), skipCounts{frequency: 1}},
		{"NaN frequency", strings.Replace(valid, `"14074"`, `"NaN"`, 1), skipCounts{frequency: 1}},
		{"infinite frequency", strings.Replace(valid, `"14074"`, `"+Inf"`, 1), skipCounts{frequency: 1}},
		{"below frequency range", strings.Replace(valid, `"14074"`, `"999.9"`, 1), skipCounts{frequencyRange: 1}},
		{"above frequency range", strings.Replace(valid, `"14074"`, `"450000.1"`, 1), skipCounts{frequencyRange: 1}},
		{"invalid time", strings.Replace(valid, `"2026-11-30T00:00:04"`, `"yesterday"`, 1), skipCounts{time: 1}},
		{"out-of-range time", strings.Replace(valid, `"2026-11-30T00:00:04"`, `"2200-01-01T00:00:00"`, 1), skipCounts{time: 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rows, skipped, err := parseSpots([]byte("[" + tt.row + "," + valid + "]"))
			if err != nil || len(rows) != 1 || rows[0].id != 5 || skipped != tt.want {
				t.Fatalf("parsed %+v, skipped %+v, error %v, want one valid spot and skips %+v", rows, skipped, err, tt.want)
			}
		})
	}
}

func TestParseSpotsMapsBands(t *testing.T) {
	for _, tt := range []struct {
		frequency string
		id        int32
		name      string
	}{
		{"1000", bands.BandMF, "MF"},
		{"7041", bands.Band40m, "40m"},
		{"10136.5", bands.Band30m, "30m"},
		{"18100", bands.Band17m, "17m"},
		{"24915", bands.Band12m, "12m"},
		{"144460", bands.Band2m, "2m"},
		{"450000", bands.Band70cm, "70cm"},
	} {
		data := fmt.Appendf(nil, `[{"spotId":1,"frequency":%q,"spotTime":"2026-11-30T00:00:04"}]`, tt.frequency)
		rows, skipped, err := parseSpots(data)
		if err != nil || len(rows) != 1 || skipped != (skipCounts{}) {
			t.Fatalf("frequency %s: parsed %+v, skipped %+v, error %v", tt.frequency, rows, skipped, err)
		}
		if rows[0].band != tt.id || rows[0].bandName != tt.name {
			t.Errorf("frequency %s mapped to %d/%s, want %d/%s", tt.frequency, rows[0].band, rows[0].bandName, tt.id, tt.name)
		}
	}
}

func TestParseSpotsCapsStrings(t *testing.T) {
	value := strings.Repeat("x", 255) + "é"
	data, err := json.Marshal([]map[string]any{{
		"spotId": 1, "frequency": "14074", "spotTime": "2026-11-30T00:00:04",
		"activator": value, "spotter": value, "reference": value, "mode": value, "comments": value,
	}})
	if err != nil {
		t.Fatal(err)
	}
	rows, skipped, err := parseSpots(data)
	if err != nil || len(rows) != 1 || skipped != (skipCounts{}) {
		t.Fatalf("parsed %+v, skipped %+v, error %v", rows, skipped, err)
	}
	row := rows[0]
	if len(row.activator) != 20 || len(row.spotter) != 20 || len(row.reference) != 16 || len(row.mode) != 16 ||
		len(row.comments) != 255 || !utf8.ValidString(row.comments) {
		t.Errorf("unexpected capped values: %+v", row)
	}
}

func TestFetchSpotsRetryAfter(t *testing.T) {
	for _, tt := range []struct {
		status     int
		retryAfter string
	}{
		{http.StatusTooManyRequests, "120"},
		{http.StatusServiceUnavailable, "Mon, 30 Nov 2026 00:02:00 GMT"},
	} {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != http.MethodGet || r.UserAgent() != "ionis-pota-spots/"+Version {
					t.Errorf("unexpected request: %s, User-Agent %q", r.Method, r.UserAgent())
				}
				w.Header().Set("Retry-After", tt.retryAfter)
				w.WriteHeader(tt.status)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			data, err := fetchSpots(ctx, server.URL)
			want := fmt.Sprintf("HTTP %d, Retry-After: %q", tt.status, tt.retryAfter)
			if data != nil || err == nil || err.Error() != want || requests.Load() != 1 {
				t.Errorf("got body length %d, error %v and %d requests, want %q after one request", len(data), err, requests.Load(), want)
			}
		})
	}
}

func TestFetchSpotsResponseCap(t *testing.T) {
	for _, size := range []int{maxResponseSize, maxResponseSize + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			body := strings.Repeat(" ", size-2) + "[]"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			data, err := fetchSpots(context.Background(), server.URL)
			if size > maxResponseSize {
				if data != nil || err == nil || err.Error() != "response exceeds 4 MiB" {
					t.Fatalf("got body length %d and error %v, want size-cap error", len(data), err)
				}
			} else if err != nil || len(data) != size {
				t.Fatalf("got body length %d and error %v, want %d bytes", len(data), err, size)
			}
		})
	}
}

func TestRetryAfterWaitClamp(t *testing.T) {
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	for raw, want := range map[string]time.Duration{
		"5": time.Minute, "120": 2 * time.Minute, "86400": time.Hour, "nonsense": time.Minute,
		"Mon, 30 Nov 2026 00:10:00 GMT": 10 * time.Minute, "Mon, 30 Nov 2026 05:00:00 GMT": time.Hour,
	} {
		if got := retryAfterWait(raw, now); got != want {
			t.Errorf("retryAfterWait(%q) = %v, want %v", raw, got, want)
		}
	}
}

func TestRetryAfterStopsLaterRuns(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", "600")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	dir := t.TempDir()
	_, err := fetchSpots(context.Background(), server.URL)
	var limited *retryAfterError
	if !errors.As(err, &limited) || limited.wait != 10*time.Minute {
		t.Fatalf("got %v, want a 10-minute Retry-After", err)
	}
	now := time.Now()
	if err := recordWait(dir, now.Add(limited.wait)); err != nil {
		t.Fatal(err)
	}
	if _, waiting := waitingUntil(dir, now.Add(9*time.Minute)); !waiting {
		t.Error("a run nine minutes later must not call POTA")
	}
	if _, waiting := waitingUntil(dir, now.Add(11*time.Minute)); waiting {
		t.Error("a run eleven minutes later must call POTA again")
	}
	if err := run(context.Background(), "", dir, "", true); err != nil {
		t.Fatalf("a waiting run must exit cleanly without a request: %v", err)
	}
	if requests.Load() != 1 {
		t.Errorf("POTA received %d requests, want 1", requests.Load())
	}
}

func TestBare503IsNotALimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	_, err := fetchSpots(context.Background(), server.URL)
	var limited *retryAfterError
	if err == nil || errors.As(err, &limited) {
		t.Fatalf("got %v, want a plain HTTP 503 error", err)
	}
}
