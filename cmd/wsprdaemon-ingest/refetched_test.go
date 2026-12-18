package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/IONIS-AI/ionis-apps/internal/watermark"
)

// A changed file at a loaded path is loaded again only when its own fetch record (for these exact
// bytes) names, as the copy it replaced, the one the load log holds, and that copy is kept with its
// bytes.
func TestRefetchedNeedsTheRecordAndTheKeptCopy(t *testing.T) {
	root := t.TempDir()
	rel := "spots/2026-04-19.parquet"
	path := filepath.Join(root, rel)
	os.MkdirAll(filepath.Dir(path), 0o755)
	os.MkdirAll(filepath.Join(root, "history", "spots"), 0o755)
	os.WriteFile(path, []byte("new copy, 25 rows"), 0o644)
	keptRel := "history/spots/2026-04-19.x.parquet.kept"
	os.WriteFile(filepath.Join(root, keptRel), []byte("old copy"), 0o644)
	newSum, _ := sha256File(path)
	oldSum, _ := sha256File(filepath.Join(root, keptRel))
	logged := watermark.Entry{FileSize: 8, RowCount: 20}

	type rep struct {
		File   string `json:"file"`
		Bytes  int64  `json:"bytes"`
		Rows   int64  `json:"rows"`
		SHA256 string `json:"sha256"`
	}
	record := func(bytes, rows int64, sum string, r *rep) {
		b, _ := json.Marshal(map[string]any{"bytes": bytes, "rows": rows, "sha256": sum, "replaces": r})
		os.WriteFile(path+".fetch.json", b, 0o644)
	}
	good := rep{keptRel, 8, 20, oldSum}
	record(17, 25, newSum, &good)
	if k, ok := refetched(root, rel, 17, 25, logged); !ok || k != filepath.Join(root, keptRel) {
		t.Fatalf("a real re-fetch was not recognised: %q %v", k, ok)
	}
	bad := map[string]func(){
		"no record":                       func() { os.Remove(path + ".fetch.json") },
		"a record with no replaces":       func() { record(17, 25, newSum, nil) },
		"a record for other bytes":        func() { record(17, 25, oldSum, &good) },
		"a record for another size":       func() { record(16, 25, newSum, &good) },
		"replacing a copy not in the log": func() { r := good; r.Rows = 19; record(17, 25, newSum, &r) },
		"a kept copy with other bytes":    func() { r := good; r.SHA256 = newSum; record(17, 25, newSum, &r) },
		"a kept copy outside history":     func() { r := good; r.File = "spots/2026-04-19.parquet"; record(17, 25, newSum, &r) },
		"a kept copy that is not there":   func() { r := good; r.File = "history/spots/gone.kept"; record(17, 25, newSum, &r) },
	}
	for name, plant := range bad {
		record(17, 25, newSum, &good)
		plant()
		if _, ok := refetched(root, rel, 17, 25, logged); ok {
			t.Errorf("%s: accepted", name)
		}
	}
	// A file changed by hand after a real re-fetch: its record no longer matches its bytes.
	record(17, 25, newSum, &good)
	os.WriteFile(path, []byte("hand-made, 17 b"), 0o644)
	if _, ok := refetched(root, rel, 15, 25, logged); ok {
		t.Error("a hand-made file reused a re-fetch's history")
	}
}
