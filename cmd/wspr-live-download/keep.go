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

	"golang.org/x/sys/unix"
)

// historyDir is where a day's earlier copy goes when a re-fetch replaces it:
// <root>/history/YYYY/MM/DD.<the copy's mtime, UTC>.<12 hex of its SHA-256>.jsonl.gz.kept, with a
// .meta.json beside it. The live path, <root>/YYYY/MM/DD.jsonl.gz, is always the latest copy.
//
// A raw file is never overwritten: a re-fetch publishes the new day by a rename, and the copy it
// replaces is hard-linked here first (copied, where a link is refused), so the bytes it held stay
// on disk unchanged. A link shares the file's bytes, which is sound because nothing writes a
// published day in place: a new copy always arrives by rename, as a new file. The suffix is
// .kept, not .jsonl.gz, and wspr-live-ingest skips history/, so a kept copy is never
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

// keptPath is the history name of the live copy of day d last modified at mod whose bytes have
// SHA-256 sum: the time says when it was written, and the first 12 hex digits of its digest keep
// two copies written in the same second apart. A retry for the same copy finds the same name.
func keptPath(root string, d time.Time, mod time.Time, sum string) string {
	return filepath.Join(root, historyDir, d.Format("2006"), d.Format("01"),
		d.Format("02")+"."+mod.UTC().Format("20060102T150405Z")+"."+sum[:12]+".jsonl.gz.kept")
}

// keepEarlier hard-links the day's live file into history/ and writes its .meta.json, before a
// re-fetch replaces it. Nothing on disk: nothing to keep. Any failure is returned, and the caller
// does not publish the new copy, so the live file stays as it was. A kept copy already there with
// the same bytes (a run stopped after keeping but before publishing) is accepted.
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
	sum, size, err := hashFile(live)
	if err != nil {
		return "", err
	}
	kept := keptPath(root, d, fi.ModTime(), sum)
	if err := os.MkdirAll(filepath.Dir(kept), 0o755); err != nil {
		return "", err
	}
	how := "hard link"
	if ki, err := os.Lstat(kept); err == nil {
		// Kept already, by a run stopped before publishing: a link to this file, or a copy, whose
		// bytes are checked below.
		if !os.SameFile(fi, ki) {
			how = "copy"
		}
	} else if err := linkFile(live, kept); err != nil {
		// A link can be refused where a rename is not: protected hard links (a file of another
		// account), history on another filesystem, or one without hard links. The bytes are copied.
		if cerr := copyExclusive(live, kept); cerr != nil {
			return "", fmt.Errorf("keeping the earlier copy as %s: link: %v; copy: %w", kept, err, cerr)
		}
		how = "copy"
	}
	if ksum, _, kerr := hashFile(kept); kerr != nil || ksum != sum {
		return "", fmt.Errorf("the kept copy %s does not hold the live file's bytes (%v)", kept, kerr)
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

// copyExclusive copies src to dst, which must not exist, through a temporary file in dst's folder
// published by a rename that never replaces (renameat2 RENAME_NOREPLACE, no hard link needed): dst
// appears whole or not at all, and an existing dst is never replaced.
func copyExclusive(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.CreateTemp(filepath.Dir(dst), ".kept-*.tmp")
	if err != nil {
		return err
	}
	tmp := out.Name()
	defer os.Remove(tmp)
	_, cerr := io.Copy(out, in)
	if cerr == nil {
		cerr = out.Sync()
	}
	if err := out.Close(); cerr == nil {
		cerr = err
	}
	if cerr == nil {
		cerr = os.Chmod(tmp, 0o644)
	}
	if cerr == nil {
		cerr = unix.Renameat2(unix.AT_FDCWD, tmp, unix.AT_FDCWD, dst, unix.RENAME_NOREPLACE)
	}
	return cerr
}
