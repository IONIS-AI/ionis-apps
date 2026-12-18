package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// RE-FETCH (-refetch DAY,...). A day is fetched once and never again by the nightly run. -refetch
// fetches named days again, for days -verify found the server holding more rows of (#78:C3,
// KI7MT 2026-12-18). The new copy replaces the day only if it holds at least the rows the old one
// does and every one of them (whole rows, every column but WsprDaemon's ingested_at, as multisets:
// the rows have no id). Before the replacement, the old file and its fetch record are kept in
// <dest>/history/<table>/ with a .meta.json each, so a raw file is never overwritten:
//
//	<dest>/history/spots/2026-04-19.<its mtime, UTC>.<12 hex of its SHA-256>.parquet.kept
//	<dest>/history/spots/2026-04-19.<...>.parquet.meta.json
//	<dest>/history/spots/2026-04-19.<...>.parquet.fetch.json.kept  (and its .meta.json)
//
// wsprdaemon-ingest loads only *.parquet under spots* and noise* folders, so it never reaches
// history/. ionis-raw-check accepts a settled file's change when the .meta.json beside its kept copy
// names it ("was") and the copy holds the recorded bytes (fleet-ops #492).
//
// The new record names the copy it replaced ("replaces"), which is how wsprdaemon-ingest knows to
// load the file in place of that copy's rows. It is written before the new file is renamed into
// place, as for a first fetch: a run stopped between the two leaves a record the file does not
// match, which the next run reports rather than fetching over (put the kept .fetch.json back).

const historyDir = "history"

// linkFile is os.Link; a test replaces it to plant a refused link.
var linkFile = os.Link

// keptMeta is the record beside a kept copy.
type keptMeta struct {
	File     string `json:"file"`           // the kept copy, relative to <dest>
	Table    string `json:"table"`          // spots or noise
	Day      string `json:"day"`            // the UTC day it holds
	Was      string `json:"was"`            // the path it was published at, relative to <dest>
	Modified string `json:"modified"`       // its mtime: when it was written
	KeptAt   string `json:"kept_at"`        // when the re-fetch replaced it
	Bytes    int64  `json:"bytes"`          // its size
	SHA256   string `json:"sha256"`         // of its bytes
	Rows     *int64 `json:"rows,omitempty"` // for a Parquet file, its rows
	How      string `json:"how"`            // "hard link", or "copy" where a link is refused
	Reason   string `json:"reason"`         // why it was replaced
}

// hashFile gives a file's SHA-256 and size.
func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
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

// keepOne keeps the file at <dest>/<rel> in <dest>/history/<table>/ under name base (its day) and
// writes its .meta.json. A kept copy already there with the same bytes (a run stopped after keeping)
// is accepted; a different file under that name is an error. It returns the kept path.
func keepOne(dest, table, day, rel, ext string, rows *int64, reason string, now time.Time) (string, error) {
	src := filepath.Join(dest, rel)
	fi, err := os.Lstat(src)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a regular file", src)
	}
	sum, size, err := hashFile(src)
	if err != nil {
		return "", err
	}
	dir := filepath.Join(dest, historyDir, table)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	name := day + "." + fi.ModTime().UTC().Format("20060102T150405Z") + "." + sum[:12] + ext
	kept := filepath.Join(dir, name+".kept")
	how := "hard link"
	if err := linkFile(src, kept); errors.Is(err, fs.ErrExist) {
		if ksum, _, kerr := hashFile(kept); kerr != nil || ksum != sum {
			return "", fmt.Errorf("%s is there and is not this copy", kept)
		}
	} else if err != nil {
		if err := copyExclusive(src, kept); err != nil {
			return "", fmt.Errorf("keeping %s: %w", src, err)
		}
		how = "copy"
	}
	m := keptMeta{
		File: filepath.ToSlash(filepath.Join(historyDir, table, name+".kept")), Table: table, Day: day,
		Was: filepath.ToSlash(rel), Modified: fi.ModTime().UTC().Format(time.RFC3339),
		KeptAt: now.UTC().Format(time.RFC3339), Bytes: size, SHA256: sum, Rows: rows, How: how, Reason: reason,
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return "", err
	}
	if err := replaceFile(filepath.Join(dir, name+".meta.json"), append(b, '\n')); err != nil {
		return "", err
	}
	return kept, nil
}

// copyExclusive copies src to a new file dst (never an existing one), whole or not at all.
func copyExclusive(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp, err := os.CreateTemp(filepath.Dir(dst), "."+filepath.Base(dst)+".*.tmp")
	if err != nil {
		return err
	}
	_, err = io.Copy(tmp, in)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp.Name(), 0o644)
	}
	if err == nil {
		err = os.Link(tmp.Name(), dst) // refuses an existing dst
	}
	os.Remove(tmp.Name())
	return err
}

// keepEarlier keeps a day's file and its fetch record before a re-fetch replaces them, and returns
// where the file is kept.
func keepEarlier(dest, table, day string, old FetchRecord, reason string, now time.Time) (string, error) {
	rel := filepath.Join(table, day+".parquet")
	kept, err := keepOne(dest, table, day, rel, ".parquet", &old.Rows, reason, now)
	if err != nil {
		return "", err
	}
	if _, err := keepOne(dest, table, day, rel+".fetch.json", ".parquet.fetch.json", nil, reason, now); err != nil {
		return "", err
	}
	return kept, nil
}

// readRecord reads the fetch record beside a day's file and checks it is this program's, for the
// file as it is (ownRecord).
func readRecord(path, table, day string) (FetchRecord, error) {
	b, err := os.ReadFile(path + ".fetch.json")
	if err != nil {
		return FetchRecord{}, err
	}
	var rec FetchRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return FetchRecord{}, fmt.Errorf("its fetch record does not read: %v", err)
	}
	if err := ownRecord(path, table, day, rec.Rows); err != nil {
		return FetchRecord{}, err
	}
	return rec, nil
}

// refetchPlan turns -refetch's day list into the days to fetch again, for each table asked for. Each
// must be a settled day whose file is on disk with this program's record; anything else is refused
// before any request is sent.
func refetchPlan(dest string, which []string, list string, last time.Time) ([]day, map[string]FetchRecord, error) {
	var todo []day
	olds := map[string]FetchRecord{}
	seen := map[string]bool{}
	for _, s := range strings.Split(list, ",") {
		s = strings.TrimSpace(s)
		d, err := time.Parse("2006-01-02", s)
		if err != nil {
			return nil, nil, fmt.Errorf("-refetch: %q is not a day (YYYY-MM-DD)", s)
		}
		if d.After(last) {
			return nil, nil, fmt.Errorf("-refetch: %s is not settled yet (the last settled day is %s)", s, last.Format("2006-01-02"))
		}
		if seen[s] {
			return nil, nil, fmt.Errorf("-refetch: %s named twice", s)
		}
		seen[s] = true
		for _, t := range which {
			p := filepath.Join(dest, t, s+".parquet")
			rec, err := readRecord(p, t, s)
			if err != nil {
				return nil, nil, fmt.Errorf("-refetch %s %s: %v (only a day fetched before is fetched again)", t, s, err)
			}
			todo = append(todo, day{t, s, p})
			olds[t+" "+s] = rec
		}
	}
	sortDays(todo)
	return todo, olds, nil
}
