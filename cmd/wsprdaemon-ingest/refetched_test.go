package main

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// A changed file at a loaded path is loaded again only when the downloader's history/ holds its
// earlier copy at the size the load log has: the record naming the path, beside its own .kept copy.
func TestRefetchedNeedsTheKeptCopy(t *testing.T) {
	root := t.TempDir()
	hist := filepath.Join(root, "history", "spots")
	os.MkdirAll(hist, 0o755)
	base := filepath.Join(hist, "2026-04-19.20260428T120000Z.abcdef012345.parquet")
	meta := func(was, file string, bytes int) {
		os.WriteFile(base+".meta.json", []byte(`{"file":"`+file+`","was":"`+was+`","bytes":`+strconv.Itoa(bytes)+`}`), 0o644)
	}
	rel := "spots/2026-04-19.parquet"
	own := "history/spots/2026-04-19.20260428T120000Z.abcdef012345.parquet.kept"

	if _, ok := refetched(root, rel, 10); ok {
		t.Error("accepted with no history at all")
	}
	os.WriteFile(base+".kept", make([]byte, 10), 0o644)
	meta(rel, own, 10)
	if k, ok := refetched(root, rel, 10); !ok || k != base+".kept" {
		t.Errorf("the kept copy was not found: %q %v", k, ok)
	}
	for name, c := range map[string]struct {
		was, file string
		bytes     int
		logged    uint64
	}{
		"another path's record":         {"spots/2026-04-20.parquet", own, 10, 10},
		"a size the log does not have":  {rel, own, 10, 11},
		"a record naming another file":  {rel, "history/spots/other.kept", 10, 10},
		"a record whose copy is absent": {rel, own, 10, 10},
	} {
		meta(c.was, c.file, c.bytes)
		if name == "a record whose copy is absent" {
			os.Rename(base+".kept", base+".gone")
		}
		if _, ok := refetched(root, rel, c.logged); ok {
			t.Errorf("%s: accepted", name)
		}
		os.Rename(base+".gone", base+".kept")
	}
	meta(rel, own, 10)
	os.WriteFile(base+".kept", make([]byte, 9), 0o644)
	if _, ok := refetched(root, rel, 10); ok {
		t.Error("a kept copy of another size was accepted")
	}
	if _, ok := refetched(root, "spots/x/2026-04-19.parquet", 10); ok {
		t.Error("a nested path was accepted")
	}
}
