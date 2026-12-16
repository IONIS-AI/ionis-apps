package common

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The line names the file, its size and hash as on disk, the time, and the URL without its query values.
func TestRecordFile(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "a.zip")
	os.WriteFile(p, []byte("abc"), 0o644)
	at := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	if err := RecordFile(p, p, "https://example.org/a.zip?key=secret", at); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, ArrivalFile))
	want := ArrivalHeader + "a.zip\t3\tba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\t2026-12-16T12:00:00Z\thttps://example.org/a.zip?key=REDACTED\t\n"
	if string(b) != want {
		t.Errorf("fetched.tsv:\n%q\nwant\n%q", b, want)
	}
	if strings.Contains(string(b), "secret") {
		t.Error("query value written")
	}
}
