package common

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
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
		rec.FetchedAt != "2026-12-11T05:40:07.000Z" || rec.FetchedAtKind != "receipt" || rec.FinalURL != "https://example.org/final.txt" || rec.Bytes != 2 {
		t.Fatalf("body %q record %+v err %v", b, rec, err)
	}

	// The lake's receipt is written with it, and names the bytes as served, not the gzip.
	rp := filepath.Join(root, "receipts/2026/12/20261211T054007.000000Z.solar.kp.txt.receipt.json")
	rb, err := os.ReadFile(rp)
	var r map[string]any
	if err != nil || json.Unmarshal(rb, &r) != nil || r["source"] != "solar" ||
		r["partition"].(map[string]any)["file"] != "kp.txt" || !strings.Contains(string(rb), rec.SHA256) ||
		r["upstream"].(map[string]any)["last_modified"] != lm {
		t.Fatalf("receipt %s: %v", rb, err)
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
	// one receipt per kept fetch, none for the identical one
	if m, _ := filepath.Glob(filepath.Join(root, "receipts/*/*/*.receipt.json")); len(m) != 4 {
		t.Errorf("receipts %v, want 4", m)
	}
}

// A URL is kept without user:password and without query values (a token can ride in either); a body whose record can't be written is not left behind.
func TestKeepFetchSafeAndWhole(t *testing.T) {
	root := t.TempDir()
	t0 := time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)
	kept, err := KeepFetch(root, "a.txt", "https://user:secret@example.org/a.txt?type=d&token=t0ps3cret#frag", nil, []byte("x"), t0)
	if err != nil {
		t.Fatal(err)
	}
	mb, _ := os.ReadFile(kept[:len(kept)-len(".gz")] + ".meta.json")
	var rec FetchRecord
	if err := json.Unmarshal(mb, &rec); err != nil || rec.URL != "https://example.org/a.txt?token=REDACTED&type=REDACTED" || strings.Contains(string(mb), "t0ps3cret") {
		t.Errorf("url %q err %v", rec.URL, err)
	}

	// Something already where the record goes: the keep fails, and its body is removed with it.
	dir := filepath.Join(root, "history/2026/12/11")
	if err := os.Mkdir(filepath.Join(dir, "060001-b.txt.meta.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := KeepFetch(root, "b.txt", "u", nil, []byte("y"), t0.Add(time.Second)); err == nil {
		t.Fatal("kept a fetch whose record could not be written")
	}
	if _, err := os.Stat(filepath.Join(dir, "060001-b.txt.gz")); !os.IsNotExist(err) {
		t.Errorf("body left without its record: %v", err)
	}
}

// A receipt is rounded up, never down: a value must not look available before it arrived.
func TestReceiptTime(t *testing.T) {
	base := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		in, want time.Time
	}{
		{base, base},
		{base.Add(123 * time.Millisecond), base.Add(123 * time.Millisecond)},
		{base.Add(123*time.Millisecond + time.Nanosecond), base.Add(124 * time.Millisecond)},
		{base.Add(999*time.Millisecond + 999*time.Microsecond), base.Add(time.Second)},
		{base.In(time.FixedZone("x", 3600)).Add(time.Microsecond), base.Add(time.Millisecond)},
	} {
		if got := ReceiptTime(c.in); !got.Equal(c.want) || got.Location() != time.UTC {
			t.Errorf("ReceiptTime(%v) = %v, want %v UTC", c.in, got, c.want)
		}
	}
}

// A kept fetch whose receipt was never written gets it from the next identical fetch.
func TestKeepFetchRepairsAMissingReceipt(t *testing.T) {
	root := t.TempDir()
	t0 := time.Date(2026, 12, 11, 5, 40, 7, 0, time.UTC)
	if _, err := KeepFetch(root, "kp.txt", "u", nil, []byte("v1"), t0); err != nil {
		t.Fatal(err)
	}
	m, _ := filepath.Glob(filepath.Join(root, "receipts/*/*/*.receipt.json"))
	if len(m) != 1 {
		t.Fatalf("receipts %v", m)
	}
	want, _ := os.ReadFile(m[0])
	os.Remove(m[0])
	if kept, err := KeepFetch(root, "kp.txt", "u", nil, []byte("v1"), t0.Add(time.Hour)); err != nil || kept != "" {
		t.Fatalf("kept %q err %v", kept, err)
	}
	if got, err := os.ReadFile(m[0]); err != nil || string(got) != string(want) {
		t.Fatalf("repaired receipt %s, want %s: %v", got, want, err)
	}
}

// FileReceipt names the bytes in place, as the lake's receipt for a solar file.
func TestFileReceipt(t *testing.T) {
	spool := t.TempDir()
	p := filepath.Join(spool, "goes-xrs", "x.nc")
	os.MkdirAll(filepath.Dir(p), 0o755)
	os.WriteFile(p, []byte("HDF5\n"), 0o644)
	when := time.Date(2026, 12, 24, 13, 0, 0, 1500, time.UTC)
	if err := FileReceipt(spool, p, "x.nc", "https://ncei/x.nc", "ionis-goes-xrs-download/1.0", when); err != nil {
		t.Fatal(err)
	}
	m, _ := filepath.Glob(filepath.Join(spool, "receipts/2026/12/20261224T130000.000002Z.solar.x.nc.receipt.json"))
	if len(m) != 1 {
		t.Fatal("no receipt")
	}
	b, _ := os.ReadFile(m[0])
	for _, want := range []string{`"file": "x.nc"`, `"sha256": "` + func() string { s := sha256.Sum256([]byte("HDF5\n")); return hex.EncodeToString(s[:]) }(), `"collector": "ionis-goes-xrs-download/1.0"`, `"bytes": 5`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("receipt lacks %s:\n%s", want, b)
		}
	}
}
