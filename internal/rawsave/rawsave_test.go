package rawsave

import (
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSaveKeepsTheBytesExactly(t *testing.T) {
	dir := t.TempDir()
	body := []byte(`[{"time_tag":"2026-12-10T22:00:00","bz_gsm":-3.1}]` + "\n\x00odd")
	at := time.Date(2026, 12, 10, 22, 45, 7, 0, time.UTC)
	path, err := Save(dir, "mag", body, at)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "2026", "12", "10", "224507-mag.gz"); path != want {
		t.Fatalf("path %s, want %s", path, want)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("bytes differ")
	}
}

func TestSaveLeavesNoTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	if _, err := Save(dir, "spots", []byte("x"), time.Now()); err != nil {
		t.Fatal(err)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "*", "*", "*", ".partial-*"))
	if len(matches) != 0 {
		t.Fatalf("temporary files left: %v", matches)
	}
}

func TestSaveRefusesAPathInTheName(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"../x", "a/b", "", "Mag"} {
		if _, err := Save(dir, name, []byte("x"), time.Now()); err == nil {
			t.Fatalf("name %q accepted", name)
		}
	}
}

func TestSaveNeverReplacesAnEarlierResponse(t *testing.T) {
	dir := t.TempDir()
	at := time.Date(2026, 12, 10, 22, 45, 7, 0, time.UTC)
	a, err := Save(dir, "spots", []byte("first"), at)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Save(dir, "spots", []byte("second"), at)
	if err != nil {
		t.Fatal(err)
	}
	if a == b || filepath.Base(b) != "224507-spots-2.gz" {
		t.Fatalf("second save went to %s (first %s)", b, a)
	}
	f, _ := os.Open(a)
	defer f.Close()
	zr, _ := gzip.NewReader(f)
	got, _ := io.ReadAll(zr)
	if string(got) != "first" {
		t.Fatalf("first response replaced: %q", got)
	}
}
