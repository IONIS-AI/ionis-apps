// Package rawsave keeps a polled feed's response exactly as received, before anything parses it.
//
// Raw is how we recover: a table loaded from an API response that was never kept can't be checked
// or rebuilt. Each response is written gzip'd to <dir>/YYYY/MM/DD/HHMMSS-<name>.gz (UTC). The write
// goes to a temporary file in the same directory, is synced, and only then renamed into place, so a
// stopped run never leaves a half-written file where a raw file belongs. It is published with a hard
// link, which never replaces a file already there: two polls in the same second get -2, -3 and so on.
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
	defer os.Remove(tmp.Name())
	base := now.Format("150405") + "-" + name
	for i := 1; i <= 100; i++ {
		final := filepath.Join(day, base+".gz")
		if i > 1 {
			final = filepath.Join(day, fmt.Sprintf("%s-%d.gz", base, i))
		}
		err := os.Link(tmp.Name(), final)
		if err == nil {
			done = true
			return final, nil
		}
		if !os.IsExist(err) {
			return "", fmt.Errorf("rawsave: %w", err)
		}
	}
	return "", fmt.Errorf("rawsave: no free name for %s in %s", base, day)
}
