package main

import (
	"strings"
	"testing"
)

func TestCheckColumns(t *testing.T) {
	names := func(cols []col) []string {
		var s []string
		for _, c := range cols {
			s = append(s, c.name)
		}
		return s
	}
	if err := checkColumns(names(spotsCols), spotsCols); err != nil {
		t.Errorf("the layout itself: %v", err)
	}
	if err := checkColumns(append(names(noiseCols), "new_col"), noiseCols); err == nil || !strings.Contains(err.Error(), "new_col") {
		t.Errorf("a column WsprDaemon added must be refused, got %v", err)
	}
	if err := checkColumns(names(noiseCols)[1:], noiseCols); err == nil || !strings.Contains(err.Error(), "time") {
		t.Errorf("a missing column must be refused, got %v", err)
	}
}

func TestSafePath(t *testing.T) {
	for _, ok := range []string{"spots-minute-0-9/2023-10-02.parquet", "noise/2026/2026-01-01.parquet"} {
		if !safePath.MatchString(ok) {
			t.Errorf("%q refused", ok)
		}
	}
	for _, bad := range []string{"spots/a\\b.parquet", "spots/a\tb.parquet", "spots/a\nb.parquet", "spots/a b.parquet", "spots/a'b.parquet"} {
		if safePath.MatchString(bad) {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestKind(t *testing.T) {
	for rel, want := range map[string]string{
		"spots-minute-0-9/2023-10-02.parquet": "spots", "spots/2026/2026-01-01.parquet": "spots",
		"noise/2026-01-01.parquet": "noise", "other/2026-01-01.parquet": "", "2026-01-01.parquet": "",
	} {
		if got, _ := kind(rel); got != want {
			t.Errorf("kind(%q) = %q, want %q", rel, got, want)
		}
	}
}

func TestInsertQuery(t *testing.T) {
	q := insertQuery("wspr.wsprdaemon_noise", noiseCols)
	for _, want := range []string{
		"INSERT INTO wspr.wsprdaemon_noise (time, site,", "ov, wd_ingested_at, file_path, fetched_day)",
		"SELECT time, site,", "ov, ingested_at, {fp:String}, {day:Date} FROM input('", `DateTime64(3, \'UTC\')`, "FORMAT Parquet",
	} {
		if !strings.Contains(q, want) {
			t.Errorf("query lacks %q:\n%s", want, q)
		}
	}
	// The input() structure is one quoted string: no unescaped quote may end it early.
	inner := q[strings.Index(q, "input('")+7 : strings.LastIndex(q, "')")]
	if strings.Contains(strings.ReplaceAll(inner, `\'`, ""), "'") {
		t.Errorf("unescaped quote in input(): %s", inner)
	}
}

func TestLoopbackHTTP(t *testing.T) {
	for _, ok := range []string{"http://127.0.0.1:8123", "http://localhost:8123/", "http://[::1]:8123"} {
		if _, err := loopbackHTTP(ok); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"http://192.0.2.1:8123", "https://127.0.0.1:8443", "http://user:pw@127.0.0.1:8123",
		"http://example.com:8123", "http://127.0.0.1:8123/other", "127.0.0.1:8123"} {
		if _, err := loopbackHTTP(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

// A table column holds a file column only as the same type, or a millisecond timestamp as DateTime
// for whole seconds.
func TestHolds(t *testing.T) {
	for _, c := range []struct {
		file, table string
		whole, ok   bool
	}{
		{"Float32", "Float32", false, true},
		{"String", "LowCardinality(String)", false, true},
		{"Nullable(String)", "LowCardinality(Nullable(String))", false, true},
		{"DateTime64(3, 'UTC')", "DateTime", true, true},
		{"DateTime64(3, 'UTC')", "DateTime('UTC')", true, true},
		{"DateTime64(3, 'UTC')", "DateTime64(0)", false, false},
		{"DateTime64(3, 'UTC')", "DateTime64(3)", false, true},
		{"DateTime64(3, 'UTC')", "DateTime64(3, 'Europe/London')", false, true},
		{"DateTime64(3, 'UTC')", "DateTime64(6)", false, false},
		{"Float32", "Int16", false, false},
		{"Int32", "Int16", false, false},
		{"Float64", "Float32", false, false},
		{"String", "", false, false},
	} {
		if whole, ok := holds(c.file, c.table); whole != c.whole || ok != c.ok {
			t.Errorf("holds(%q, %q) = %v, %v", c.file, c.table, whole, ok)
		}
	}
}
