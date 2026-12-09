package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoopbackOnly(t *testing.T) {
	for raw, ok := range map[string]bool{
		"http://127.0.0.1:8123": true, "http://localhost:8123": true, "http://[::1]:8123": true,
		"https://ch.example:8443": true, "http://10.60.1.1:8123": false, "http://192.168.1.90:8123": false,
		"ftp://127.0.0.1": false, "not a url": false,
	} {
		_, err := loopbackURL(raw)
		if (err == nil) != ok {
			t.Errorf("loopbackURL(%q) error %v, want ok=%v", raw, err, ok)
		}
	}
}

// fakeClickHouse answers the three queries the job makes. rows and updated describe validation.results.
type fakeClickHouse struct {
	rows, updated string
	exports       atomic.Int32
}

func (f *fakeClickHouse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	q := string(b)
	switch {
	case strings.Contains(q, "FROM system.tables"):
		io.WriteString(w, "validation\tresults\t"+f.rows+"\t"+f.updated+"\n")
	case strings.HasPrefix(q, "SHOW CREATE TABLE"):
		io.WriteString(w, "CREATE TABLE validation.results (x UInt8) ENGINE = MergeTree ORDER BY x")
	case strings.Contains(q, "FORMAT Parquet"):
		f.exports.Add(1)
		io.WriteString(w, "PAR1-fake-"+f.rows)
	default:
		http.Error(w, "unexpected query", http.StatusBadRequest)
	}
}

func TestExportSkipsUnchangedAndRewritesChanged(t *testing.T) {
	fake := &fakeClickHouse{rows: "3", updated: "2026-12-09 10:00:00"}
	server := httptest.NewServer(fake)
	defer server.Close()
	c := &client{base: server.URL, http: server.Client()}
	dest := t.TempDir()
	now := func() time.Time { return time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC) }

	if err := run(context.Background(), c, dest, []string{"validation"}, now); err != nil {
		t.Fatal(err)
	}
	parquet := filepath.Join(dest, "validation", "results.parquet")
	got, _ := os.ReadFile(parquet)
	sum := sha256.Sum256(got)
	var m manifest
	b, _ := os.ReadFile(filepath.Join(dest, "manifest.json"))
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	e := m.Tables["validation.results"]
	if string(got) != "PAR1-fake-3" || e.Rows != 3 || e.SHA256 != hex.EncodeToString(sum[:]) || e.Bytes != int64(len(got)) {
		t.Fatalf("first run: file %q, manifest %+v", got, e)
	}
	if _, err := os.Stat(filepath.Join(dest, "validation", "results.sql")); err != nil {
		t.Fatal("schema file missing:", err)
	}

	// Unchanged: no second export.
	if err := run(context.Background(), c, dest, []string{"validation"}, now); err != nil {
		t.Fatal(err)
	}
	if fake.exports.Load() != 1 {
		t.Fatalf("unchanged table exported %d times, want 1", fake.exports.Load())
	}

	// Changed rows: exported again.
	fake.rows, fake.updated = "4", "2026-12-10 10:00:00"
	if err := run(context.Background(), c, dest, []string{"validation"}, now); err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(parquet)
	if fake.exports.Load() != 2 || string(got) != "PAR1-fake-4" {
		t.Fatalf("changed table: %d exports, file %q", fake.exports.Load(), got)
	}

	// A deleted copy is written again even when ClickHouse has not changed.
	os.Remove(parquet)
	if err := run(context.Background(), c, dest, []string{"validation"}, now); err != nil {
		t.Fatal(err)
	}
	if fake.exports.Load() != 3 {
		t.Fatalf("missing copy not rewritten: %d exports", fake.exports.Load())
	}
}

func TestRefusesOddNames(t *testing.T) {
	c := &client{base: "http://127.0.0.1:1", http: http.DefaultClient}
	if err := run(context.Background(), c, t.TempDir(), []string{"validation; DROP TABLE x"}, time.Now); err == nil {
		t.Fatal("a database name with SQL in it was accepted")
	}
}

func TestClickHouseErrorFails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "Code: 60. Unknown table", http.StatusNotFound)
	}))
	defer server.Close()
	c := &client{base: server.URL, http: server.Client()}
	if err := run(context.Background(), c, t.TempDir(), []string{"validation"}, time.Now); err == nil ||
		!strings.Contains(err.Error(), "ClickHouse HTTP 404") {
		t.Fatalf("got %v, want the ClickHouse error", err)
	}
}
