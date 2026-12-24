package receipt

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestAtRoundsUpToTheMicrosecond(t *testing.T) {
	in := time.Date(2026, 12, 24, 8, 15, 30, 123456001, time.FixedZone("x", 3600))
	got := At(in)
	if want := time.Date(2026, 12, 24, 7, 15, 30, 123457000, time.UTC); !got.Equal(want) || got.Location() != time.UTC {
		t.Fatalf("At = %v, want %v", got, want)
	}
	exact := time.Date(2026, 12, 24, 7, 15, 30, 123456000, time.UTC)
	if !At(exact).Equal(exact) {
		t.Fatalf("an exact microsecond moved: %v", At(exact))
	}
}

func TestWriteOnceNeverReplaced(t *testing.T) {
	spool := t.TempDir()
	fetched := time.Date(2026, 12, 23, 20, 19, 59, 123456000, time.UTC)
	r := New("wspr.live", map[string]any{"year": 2026, "month": 12, "day": 23}, fetched,
		Origin{URL: "https://db1.wspr.live"}, "test/1",
		File{Name: "23.jsonl.gz", Bytes: 3, SHA256: "abc", Rows: Count(1), RowsBasis: "counted"})
	p, err := Write(spool, r)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(p, "receipts/2026/12/20261223T201959.123456Z.wspr.live.23.jsonl.gz.receipt.json") {
		t.Fatalf("path %s", p)
	}
	b, _ := os.ReadFile(p)
	var got map[string]any
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got["fetched_at"] != "2026-12-23T20:19:59.123456Z" || got["fetched_at_precision"] != "microsecond" ||
		got["status"] != "ok" || got["receipt_version"] != float64(1) || got["rev"] != "20261223T201959.123456Z" {
		t.Fatalf("receipt %s", b)
	}
	up := got["upstream"].(map[string]any)
	if up["etag"] != nil || up["last_modified"] != nil {
		t.Fatalf("absent headers must be null: %s", b)
	}
	// a retry with the same bytes is accepted; other bytes for the same name are refused, and the first stays
	if _, err := Write(spool, r); err != nil {
		t.Fatalf("retry: %v", err)
	}
	r.Files[0].Bytes = 4
	if _, err := Write(spool, r); err == nil {
		t.Fatal("a different receipt replaced one already written")
	}
	if b2, _ := os.ReadFile(p); string(b2) != string(b) {
		t.Fatal("the first receipt changed")
	}
}

func TestWriteRefusesABadReceipt(t *testing.T) {
	spool := t.TempDir()
	r := New("../x", nil, time.Now(), Origin{}, "t", File{Name: "a"})
	if _, err := Write(spool, r); err == nil {
		t.Fatal("a source with a path in it was accepted")
	}
	r = New("solar", nil, time.Now(), Origin{}, "t")
	if _, err := Write(spool, r); err == nil {
		t.Fatal("a receipt with no files was accepted")
	}
}
