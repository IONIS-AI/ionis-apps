package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// historyDir is where a day's earlier copy goes when a re-fetch replaces it:
// <root>/history/YYYY/MM/DD.<the copy's mtime, UTC>.jsonl.gz.kept, with a .meta.json beside it.
// The live path, <root>/YYYY/MM/DD.jsonl.gz, is always the latest copy.
//
// A raw file is never overwritten: a re-fetch publishes the new day by a rename, and the copy
// it replaces is hard-linked here first, so the bytes it held stay on disk unchanged. The
// suffix is .kept, not .jsonl.gz, and wspr-live-ingest skips history/, so a kept copy is never
// loaded. reclaim walks only the YYYY/ folders, so it never reaches here either.
const historyDir = "history"

// linkFile is os.Link; a test replaces it to plant a refused link.
var linkFile = os.Link

// keptMeta is the record beside a kept copy.
type keptMeta struct {
	File     string `json:"file"`                 // the kept copy, relative to the archive root
	Day      string `json:"day"`                  // the UTC day it holds
	Was      string `json:"was"`                  // the live path it was published at, relative to the root
	Modified string `json:"modified"`             // its mtime: when it was written
	KeptAt   string `json:"kept_at"`              // when the re-fetch replaced it
	Bytes    int64  `json:"bytes"`                // its size
	SHA256   string `json:"sha256"`               // of its bytes
	Rows     *int64 `json:"rows"`                 // its non-empty lines; null when it cannot be read
	RowsErr  string `json:"rows_error,omitempty"` // why not: a damaged copy is kept as it is
	How      string `json:"how"`                  // "hard link", or "copy" where a link is refused
	Reason   string `json:"reason"`               // why it was replaced
}

// keptPath is the history name of the live copy of day d last modified at mod.
func keptPath(root string, d time.Time, mod time.Time) string {
	return filepath.Join(root, historyDir, d.Format("2006"), d.Format("01"),
		d.Format("02")+"."+mod.UTC().Format("20060102T150405Z")+".jsonl.gz.kept")
}

// keepEarlier hard-links the day's live file into history/ and writes its .meta.json, before a
// re-fetch replaces it. Nothing on disk: nothing to keep. Any failure is returned, and the caller
// does not publish the new copy, so the live file stays as it was. A link already there for the
// same file (a run stopped after keeping but before publishing) is accepted.
func keepEarlier(ctx context.Context, root string, d time.Time, reason string) (string, error) {
	live := dayPath(root, d)
	fi, err := os.Lstat(live)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a plain file: not replaced", live)
	}
	kept := keptPath(root, d, fi.ModTime())
	if err := os.MkdirAll(filepath.Dir(kept), 0o755); err != nil {
		return "", err
	}
	how := "hard link"
	if err := linkFile(live, kept); err != nil {
		ki, serr := os.Lstat(kept)
		switch {
		case errors.Is(err, os.ErrExist) && serr == nil && os.SameFile(fi, ki):
			// this run's own link, from a run stopped before publishing
		case errors.Is(err, os.ErrExist):
			if serr != nil || !sameBytes(live, kept) {
				return "", fmt.Errorf("keeping the earlier copy as %s: a different file has that name", kept)
			}
			how = "copy" // a copy an earlier, stopped run made
		default:
			// A link can be refused where a rename is not: protected hard links (a file of another
			// account), or history on another filesystem. The bytes are copied instead.
			if cerr := copyExclusive(live, kept); cerr != nil {
				return "", fmt.Errorf("keeping the earlier copy as %s: link: %v; copy: %w", kept, err, cerr)
			}
			how = "copy"
		}
	}
	sum, size, err := hashFile(kept)
	if err != nil {
		return "", fmt.Errorf("reading the kept copy %s: %w", kept, err)
	}
	if lsum, _, lerr := hashFile(live); lerr != nil || lsum != sum {
		return "", fmt.Errorf("the kept copy %s does not hold the live file's bytes", kept)
	}
	// A copy that will not decompress is kept as it is, and the new one still replaces it: a
	// re-fetch is how a damaged day is repaired.
	var rowsp *int64
	var rowsErr string
	if rows, err := fileRows(ctx, kept); err == nil {
		rowsp = &rows
	} else if ctx.Err() != nil {
		return "", ctx.Err()
	} else {
		rowsErr = err.Error()
	}
	rel := func(p string) string { r, _ := filepath.Rel(root, p); return filepath.ToSlash(r) }
	m := keptMeta{
		File: rel(kept), Day: d.Format(time.DateOnly), Was: rel(live),
		Modified: fi.ModTime().UTC().Format(time.RFC3339), KeptAt: time.Now().UTC().Format(time.RFC3339),
		Bytes: size, SHA256: sum, Rows: rowsp, RowsErr: rowsErr, How: how, Reason: reason,
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return "", err
	}
	meta := kept[:len(kept)-len(".kept")] + ".meta.json"
	f, err := os.CreateTemp(filepath.Dir(meta), ".meta-*")
	if err != nil {
		return "", err
	}
	tmp := f.Name()
	_, werr := f.Write(append(b, '\n'))
	cerr := f.Close()
	if werr == nil && cerr == nil {
		werr = os.Chmod(tmp, 0o644)
	}
	if werr != nil || cerr != nil {
		os.Remove(tmp)
		return "", fmt.Errorf("writing %s: write=%v close=%v", meta, werr, cerr)
	}
	if err := os.Rename(tmp, meta); err != nil {
		os.Remove(tmp)
		return "", err
	}
	return kept, nil
}

func hashFile(p string) (string, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// copyExclusive copies src to a new file dst, which must not exist; dst is removed on any failure.
func copyExclusive(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, cerr := io.Copy(out, in)
	if cerr == nil {
		cerr = out.Sync()
	}
	if err := out.Close(); cerr == nil {
		cerr = err
	}
	if cerr != nil {
		os.Remove(dst)
	}
	return cerr
}

// sameBytes reports whether two files hold the same bytes, by SHA-256.
func sameBytes(a, b string) bool {
	sa, _, ea := hashFile(a)
	sb, _, eb := hashFile(b)
	return ea == nil && eb == nil && sa == sb
}
