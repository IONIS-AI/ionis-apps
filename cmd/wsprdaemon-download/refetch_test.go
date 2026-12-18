package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// archived puts testdata/<name> in place as <dest>/spots/2024-01-01.parquet with this program's
// record, as a first fetch would have, and returns the day's path and record.
func archived(t *testing.T, dest, name string) (string, FetchRecord) {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dest, "spots", "2024-01-01.parquet")
	os.MkdirAll(filepath.Dir(p), 0o755)
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2026, 4, 28, 12, 0, 0, 0, time.UTC)
	os.Chtimes(p, old, old)
	sum, size, _ := hashFile(p)
	rows := map[string]int64{"spots-first20.parquet": 20, "spots-gone.parquet": 20}[name]
	if rows == 0 {
		rows = 25
	}
	rec := FetchRecord{File: "2024-01-01.parquet", Table: "spots", Day: "2024-01-01", Server: "wd10", Bytes: size, SHA256: sum, Rows: rows}
	if err := writeRecord(p+".fetch.json", rec); err != nil {
		t.Fatal(err)
	}
	return p, rec
}

func serveFixture(t *testing.T) *httptest.Server {
	body := fixture(t) // 25 rows
	srv := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(body) })))
	t.Cleanup(srv.Close)
	return srv
}

func sha(t *testing.T, p string) string {
	t.Helper()
	s, _, err := hashFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A day the server now holds more rows of is replaced by an answer holding every row of it, and the
// old file and record are kept in history/ in the layout ionis-raw-check accepts: <name>.kept beside
// <name>.meta.json, "was" the published path, "sha256" the kept bytes'.
func TestRefetchReplacesAndKeepsTheEarlierCopy(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-first20.parquet")
	oldSum, oldRecSum := sha(t, p), sha(t, p+".fetch.json")
	f, _ := newFetcher(t, serveFixture(t).URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	got, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	if err != nil {
		t.Fatalf("not replaced: %v", err)
	}
	if got.Rows != 25 || sha(t, p) != got.SHA256 {
		t.Fatalf("new file %+v", got)
	}
	var side FetchRecord
	b, _ := os.ReadFile(p + ".fetch.json")
	if json.Unmarshal(b, &side) != nil || side.SHA256 != got.SHA256 || side.Rows != 25 {
		t.Fatalf("new record %s", b)
	}
	// It names the copy it replaced, which is what wsprdaemon-ingest goes by.
	if r := side.Replaces; r == nil || r.SHA256 != oldSum || r.Rows != 20 || r.Bytes != rec.Bytes ||
		sha(t, filepath.Join(dest, r.File)) != oldSum {
		t.Fatalf("replaces %+v", side.Replaces)
	}
	hist := filepath.Join(dest, "history", "spots")
	for was, sum := range map[string]string{"spots/2024-01-01.parquet": oldSum, "spots/2024-01-01.parquet.fetch.json": oldRecSum} {
		var found bool
		metas, _ := filepath.Glob(filepath.Join(hist, "*.meta.json"))
		for _, mp := range metas {
			var m keptMeta
			b, _ := os.ReadFile(mp)
			json.Unmarshal(b, &m)
			if m.Was != was {
				continue
			}
			found = true
			companion := strings.TrimSuffix(mp, ".meta.json") + ".kept"
			if filepath.Join(dest, m.File) != companion || m.SHA256 != sum || sha(t, companion) != sum || !strings.Contains(m.Reason, "-refetch") {
				t.Errorf("%s: meta %s", was, b)
			}
			if want := "." + sum[:12] + "."; !strings.Contains(filepath.Base(companion), want) ||
				(was == "spots/2024-01-01.parquet" && !strings.Contains(filepath.Base(companion), "20260428T120000Z"+want)) {
				t.Errorf("kept name %s", companion)
			}
		}
		if !found {
			t.Errorf("no kept copy of %s", was)
		}
	}
	if m, _ := filepath.Glob(filepath.Join(dest, "spots", ".*.part")); len(m) != 0 {
		t.Fatalf("left %v", m)
	}
}

// WsprDaemon stamps a reloaded row with a new ingested_at: the same spot, so not a lost one.
func TestRefetchIgnoresIngestedAt(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-reingested.parquet")
	f, _ := newFetcher(t, serveFixture(t).URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p); err != nil {
		t.Fatalf("a row differing only in ingested_at was counted lost: %v", err)
	}
}

// An answer lacking a row the file holds keeps the file, its record and nothing in history/, and
// no other server is asked: they serve the same database.
func TestRefetchKeepsAFileWhoseRowWouldBeLost(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-gone.parquet")
	before, beforeRec := sha(t, p), sha(t, p+".fetch.json")
	calls := 0
	body := fixture(t)
	other := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.Write(body) })))
	defer other.Close()
	f, _ := newFetcher(t, serveFixture(t).URL, other.URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	var ke keptError
	if !errors.As(err, &ke) || !strings.Contains(err.Error(), "lacks 1 rows") {
		t.Fatalf("err = %v", err)
	}
	if calls != 0 {
		t.Errorf("another server was asked %d times", calls)
	}
	if sha(t, p) != before || sha(t, p+".fetch.json") != beforeRec {
		t.Error("the file or its record changed")
	}
	if _, err := os.Stat(filepath.Join(dest, "history")); err == nil {
		t.Error("something was kept for a day not replaced")
	}
}

// An answer with fewer rows than the file never replaces it.
func TestRefetchNeverShrinks(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-first20.parquet")
	rec.Rows = 30 // as if the file held more than the answer's 25
	f, _ := newFetcher(t, serveFixture(t).URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	before := sha(t, p)
	if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p); err == nil || !strings.Contains(err.Error(), "fewer than the 30") {
		t.Fatalf("err = %v", err)
	}
	if sha(t, p) != before {
		t.Error("replaced")
	}
}

// Only a day already fetched, with this program's record, settled, and named once, is fetched again.
func TestRefetchPlanRefusesWhatItCannotReplace(t *testing.T) {
	dest := t.TempDir()
	archived(t, dest, "spots.parquet")
	last := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	todo, olds, err := refetchPlan(dest, []string{"spots"}, "2024-01-01", last)
	if err != nil || len(todo) != 1 || olds["spots 2024-01-01"].Rows != 25 {
		t.Fatalf("plan %v %v %v", todo, olds, err)
	}
	for list, want := range map[string]string{
		"2024-01-02":            "only a day fetched before",
		"2024-01-01,2024-01-01": "named twice",
		"2026-12-11":            "not settled",
		"01/01/2024":            "not a day",
	} {
		if _, _, err := refetchPlan(dest, []string{"spots"}, list, last); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", list, err, want)
		}
	}
	// noise asked for too, with no noise file: refused before anything is sent.
	if _, _, err := refetchPlan(dest, []string{"spots", "noise"}, "2024-01-01", last); err == nil {
		t.Error("a day with no noise file was planned for noise")
	}
	// a record that is not the file's
	p := filepath.Join(dest, "spots", "2024-01-01.parquet")
	os.WriteFile(p+".fetch.json", []byte(`{"table":"spots","day":"2024-01-01","rows":25,"bytes":1}`), 0o644)
	if _, _, err := refetchPlan(dest, []string{"spots"}, "2024-01-01", last); err == nil {
		t.Error("a record not matching its file was accepted")
	}
}

// Where a hard link is refused the old copy is copied, whole, and the record says so.
func TestRefetchKeepsByCopyWhereALinkIsRefused(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-first20.parquet")
	oldSum := sha(t, p)
	linkFile = func(string, string) error { return os.ErrPermission }
	defer func() { linkFile = os.Link }()
	f, _ := newFetcher(t, serveFixture(t).URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p); err != nil {
		t.Fatal(err)
	}
	kept, _ := filepath.Glob(filepath.Join(dest, "history", "spots", "2024-01-01.*.parquet.kept"))
	if len(kept) != 1 || sha(t, kept[0]) != oldSum {
		t.Fatalf("kept %v", kept)
	}
	b, _ := os.ReadFile(strings.TrimSuffix(kept[0], ".kept") + ".meta.json")
	if !strings.Contains(string(b), `"how": "copy"`) {
		t.Errorf("meta %s", b)
	}
}
