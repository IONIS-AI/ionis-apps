package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/IONIS-AI/ionis-apps/internal/watermark"
)

// fetchRecord is the part of wsprdaemon-download's .fetch.json this program reads.
type fetchRecord struct {
	Bytes    int64  `json:"bytes"`
	Rows     int64  `json:"rows"`
	SHA256   string `json:"sha256"`
	Replaces *struct {
		File   string `json:"file"` // the kept copy, relative to the data folder
		Bytes  int64  `json:"bytes"`
		Rows   int64  `json:"rows"`
		SHA256 string `json:"sha256"`
	} `json:"replaces"`
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// refetched says whether the file at <root>/<rel>, of size bytes and rows footer rows, which the load
// log holds as loaded from another copy (e), is a day wsprdaemon-download -refetch replaced, to be
// loaded in place of that copy's rows. All of these must hold:
//   - its fetch record is for exactly these bytes (size, rows and SHA-256 of the file as it is), so a
//     file put here any other way is not taken for a re-fetch;
//   - the record names the copy it replaced, and that is the copy the load log has: its size and rows;
//   - that copy is kept, under <root>/history/, with those bytes (its SHA-256).
//
// The downloader writes "replaces" only after checking the new copy holds every row of the old. Any
// other change at a loaded path is not explained, and is refused as before. It returns the kept copy.
func refetched(root, rel string, size, rows int64, e watermark.Entry) (string, bool) {
	path := filepath.Join(root, filepath.FromSlash(rel))
	b, err := os.ReadFile(path + ".fetch.json")
	if err != nil {
		return "", false
	}
	var rec fetchRecord
	if json.Unmarshal(b, &rec) != nil || rec.Replaces == nil || rec.Bytes != size || rec.Rows != rows {
		return "", false
	}
	r := rec.Replaces
	if r.Bytes < 0 || r.Rows < 0 || uint64(r.Bytes) != e.FileSize || uint64(r.Rows) != e.RowCount {
		return "", false
	}
	kept := filepath.Join(root, filepath.FromSlash(r.File))
	if !strings.HasPrefix(kept, filepath.Join(root, "history")+string(filepath.Separator)) {
		return "", false
	}
	if fi, err := os.Lstat(kept); err != nil || !fi.Mode().IsRegular() || fi.Size() != r.Bytes {
		return "", false
	}
	if sum, err := sha256File(kept); err != nil || sum != r.SHA256 {
		return "", false
	}
	if sum, err := sha256File(path); err != nil || sum != rec.SHA256 {
		return "", false
	}
	return kept, true
}
