package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func serve(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestASmallerCopyNeverReplacesOurs(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "wsprspots-2026-05.csv.gz")
	if err := os.WriteFile(dest, []byte("the whole month"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := serve(t, "one day")
	_, err := downloadFile(context.Background(), srv.Client(), srv.URL, dest)
	if !errors.Is(err, errShrank) {
		t.Fatalf("err = %v, want errShrank", err)
	}
	if got, _ := os.ReadFile(dest); string(got) != "the whole month" {
		t.Fatalf("file replaced: %q", got)
	}
	if _, err := os.Stat(dest + ".tmp"); !os.IsNotExist(err) {
		t.Fatal("temporary file left behind")
	}
}

func TestALargerCopyReplacesOurs(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "wsprspots-2026-04.csv.gz")
	if err := os.WriteFile(dest, []byte("part"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv := serve(t, "the whole month")
	if _, err := downloadFile(context.Background(), srv.Client(), srv.URL, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); string(got) != "the whole month" {
		t.Fatalf("not replaced: %q", got)
	}
	// the copy it replaced is kept, byte for byte
	kept, _ := filepath.Glob(filepath.Join(filepath.Dir(dest), "history", "wsprspots-2026-04.csv.gz.*.kept"))
	if len(kept) != 1 {
		t.Fatalf("kept %v", kept)
	}
	if b, _ := os.ReadFile(kept[0]); string(b) != "part" {
		t.Fatalf("kept copy %q", b)
	}
	recs, _ := filepath.Glob(filepath.Join(filepath.Dir(dest), "receipts", "*", "*", "*.wsprnet.wsprspots-2026-04.csv.gz.receipt.json"))
	if len(recs) != 1 {
		t.Fatalf("receipts %v", recs)
	}
	rb, _ := os.ReadFile(recs[0])
	if !strings.Contains(string(rb), `"month": 4`) || !strings.Contains(string(rb), `"rows_basis": "unknown"`) || !strings.Contains(string(rb), `"bytes": 15`) {
		t.Fatalf("receipt %s", rb)
	}
}

// A refused smaller copy has no receipt: nothing was kept from it.
func TestARefusedCopyHasNoReceipt(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "wsprspots-2026-05.csv.gz")
	os.WriteFile(dest, []byte("the whole month"), 0o644)
	srv := serve(t, "one day")
	downloadFile(context.Background(), srv.Client(), srv.URL, dest)
	if recs, _ := filepath.Glob(filepath.Join(filepath.Dir(dest), "receipts", "*", "*", "*")); len(recs) != 0 {
		t.Fatalf("receipts %v", recs)
	}
}

// A kept copy already there with other bytes stops the replacement: the live archive stays.
func TestAKeptCopyWithOtherBytesStopsTheReplacement(t *testing.T) {
	dir := t.TempDir()
	dest := filepath.Join(dir, "wsprspots-2026-04.csv.gz")
	os.WriteFile(dest, []byte("part"), 0o644)
	if err := keepEarlier(dest); err != nil {
		t.Fatal(err)
	}
	kept, _ := filepath.Glob(filepath.Join(dir, "history", "*.kept"))
	os.Remove(kept[0])
	os.WriteFile(kept[0], []byte("else"), 0o644)
	srv := serve(t, "the whole month")
	if _, err := downloadFile(context.Background(), srv.Client(), srv.URL, dest); err == nil {
		t.Fatal("replaced with a mismatched kept copy")
	}
	if got, _ := os.ReadFile(dest); string(got) != "part" {
		t.Fatalf("live archive %q", got)
	}
}
