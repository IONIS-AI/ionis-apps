// Package rawsave keeps a polled feed's response exactly as received, before anything parses it.
//
// Raw is how we recover: a table loaded from an API response that was never kept can't be checked
// or rebuilt. Each response is written gzip'd to <dir>/YYYY/MM/DD/HHMMSS-<name>.gz (UTC). The write
// goes to a temporary file in the same directory, is synced, and only then renamed into place, so a
// stopped run never leaves a half-written file where a raw file belongs.
package rawsave

import (
	"compress/gzip"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

var safeName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// Save writes body to dir and returns the path it wrote.
func Save(dir, name string, body []byte, now time.Time) (string, error) {
	if !safeName.MatchString(name) {
		return "", fmt.Errorf("rawsave: bad name %q", name)
	}
	now = now.UTC()
	day := filepath.Join(dir, now.Format("2006"), now.Format("01"), now.Format("02"))
	if err := os.MkdirAll(day, 0o2775); err != nil {
		return "", fmt.Errorf("rawsave: %w", err)
	}
	final := filepath.Join(day, now.Format("150405")+"-"+name+".gz")
	tmp, err := os.CreateTemp(day, ".partial-*")
	if err != nil {
		return "", fmt.Errorf("rawsave: %w", err)
	}
	done := false
	defer func() {
		if !done {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()
	zw := gzip.NewWriter(tmp)
	if _, err := zw.Write(body); err != nil {
		return "", fmt.Errorf("rawsave: %w", err)
	}
	if err := zw.Close(); err != nil {
		return "", fmt.Errorf("rawsave: %w", err)
	}
	if err := tmp.Chmod(0o664); err != nil {
		return "", fmt.Errorf("rawsave: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return "", fmt.Errorf("rawsave: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("rawsave: %w", err)
	}
	if err := os.Rename(tmp.Name(), final); err != nil {
		os.Remove(tmp.Name())
		return "", fmt.Errorf("rawsave: %w", err)
	}
	done = true
	return final, nil
}
