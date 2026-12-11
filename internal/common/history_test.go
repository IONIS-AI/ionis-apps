package common

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func fakeResp(lm string) *http.Response {
	u, _ := url.Parse("https://example.org/final.txt")
	h := http.Header{}
	h.Set("Last-Modified", lm)
	return &http.Response{Header: h, Request: &http.Request{URL: u}}
}

func TestKeepFetch(t *testing.T) {
	root := t.TempDir()
	t0 := time.Date(2026, 12, 11, 5, 40, 7, 0, time.UTC)
	lm := "Thu, 10 Dec 2026 23:59:00 GMT"

	kept, err := KeepFetch(root, "kp.txt", "https://example.org/kp.txt", fakeResp(lm), []byte("v1"), t0)
	if err != nil || kept != filepath.Join(root, "history/2026/12/11/054007-kp.txt.gz") {
		t.Fatalf("kept %q err %v", kept, err)
	}
	f, _ := os.Open(kept)
	zr, _ := gzip.NewReader(f)
	b, _ := io.ReadAll(zr)
	f.Close()
	var rec FetchRecord
	mb, _ := os.ReadFile(filepath.Join(root, "history/2026/12/11/054007-kp.txt.meta.json"))
	if err := json.Unmarshal(mb, &rec); err != nil || string(b) != "v1" || rec.LastModified != lm ||
		rec.FetchedAt != "2026-12-11T05:40:07Z" || rec.FinalURL != "https://example.org/final.txt" || rec.Bytes != 2 {
		t.Fatalf("body %q record %+v err %v", b, rec, err)
	}

	// The same bytes a day later: not kept again; the first fetch dates them.
	if kept, err := KeepFetch(root, "kp.txt", "u", fakeResp(lm), []byte("v1"), t0.Add(24*time.Hour)); err != nil || kept != "" {
		t.Errorf("identical fetch kept %q err %v", kept, err)
	}
	// New bytes: kept, on their own day.
	if kept, err := KeepFetch(root, "kp.txt", "u", fakeResp(lm), []byte("v2"), t0.Add(48*time.Hour)); err != nil || filepath.Base(kept) != "054007-kp.txt.gz" {
		t.Errorf("changed fetch kept %q err %v", kept, err)
	}
	// Back to v1 is a change from the last kept (v2), so it is kept.
	if kept, err := KeepFetch(root, "kp.txt", "u", fakeResp(lm), []byte("v1"), t0.Add(49*time.Hour)); err != nil || kept == "" {
		t.Errorf("v2 -> v1 kept %q err %v", kept, err)
	}
	// Another name is tracked on its own.
	if kept, err := KeepFetch(root, "ssn.csv", "u", nil, []byte("v1"), t0.Add(49*time.Hour)); err != nil || kept == "" {
		t.Errorf("other name kept %q err %v", kept, err)
	}
	// Nothing is ever overwritten: a different fetch at the same second is refused.
	if _, err := KeepFetch(root, "kp.txt", "u", nil, []byte("v3"), t0.Add(49*time.Hour)); err == nil {
		t.Error("overwrote a kept fetch")
	}
	if m, _ := filepath.Glob(filepath.Join(root, "history/*/*/*/*.partial")); len(m) != 0 {
		t.Errorf("left %v", m)
	}
}
