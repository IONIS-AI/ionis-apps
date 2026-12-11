package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
}
