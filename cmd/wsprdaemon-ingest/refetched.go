package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

// keptRecord is the part of wsprdaemon-download's .meta.json (refetch.go) this program reads.
type keptRecord struct {
	File  string `json:"file"`  // the kept copy, relative to the data folder
	Was   string `json:"was"`   // the path it was published at, relative to the data folder
	Bytes int64  `json:"bytes"` // its size
}

// refetched says whether the file at rel, loaded before at loggedSize bytes and now a different
// size, is a day wsprdaemon-download -refetch replaced: <root>/history/<table>/ holds a .meta.json
// whose "was" is rel and whose size is the one loaded, beside its own .kept copy of that size. Such a
// file is loaded in place of the rows loaded from the copy before it. Any other change at a loaded
// path is not explained, and is refused as before. It returns the kept copy's path.
func refetched(root, rel string, loggedSize uint64) (string, bool) {
	table, name, ok := strings.Cut(rel, "/")
	if !ok || strings.Contains(name, "/") || !strings.HasSuffix(name, ".parquet") {
		return "", false
	}
	day := strings.TrimSuffix(name, ".parquet")
	hist := filepath.Join(root, "history", table)
	metas, err := filepath.Glob(filepath.Join(hist, day+".*.parquet.meta.json"))
	if err != nil {
		return "", false
	}
	for _, mp := range metas {
		b, err := os.ReadFile(mp)
		if err != nil {
			continue
		}
		var m keptRecord
		if json.Unmarshal(b, &m) != nil || m.Was != rel || m.Bytes < 0 || uint64(m.Bytes) != loggedSize {
			continue
		}
		companion := strings.TrimSuffix(mp, ".meta.json") + ".kept"
		if filepath.Join(root, filepath.FromSlash(m.File)) != companion {
			continue // a record vouches only for the copy beside it
		}
		if fi, err := os.Lstat(companion); err == nil && fi.Mode().IsRegular() && uint64(fi.Size()) == loggedSize {
			return companion, true
		}
	}
	return "", false
}
