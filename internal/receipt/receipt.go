// Package receipt writes the lake's fetch receipt (IONIS Data Spec LAKE.md, IONIS-LAKE-0010, -0011):
// one record per fetch, written by the collector into its spool when the fetch completes, and later
// copied unchanged into the lake as the revision folder's _receipt.json.
//
// A receipt goes to <spool>/receipts/YYYY/MM/<rev>.<source>.<file>.receipt.json, by fetch time (UTC).
// It is written once and never replaced: a refetch writes a new receipt, and the bytes an older one
// names are found by their SHA-256 wherever the collector kept them (the live file, or history/). The
// collectors' own records beside their files (.fetch.json, fetched.tsv, history/*.meta.json) are kept
// as they are; this is added beside them.
package receipt

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

// Version is the receipt format's version, receipt_version in every receipt.
const Version = 1

// RevLayout names a revision by its fetch time: rev=20261224T081530.123456Z.
const RevLayout = "20060102T150405.000000Z"

// File is one file a fetch delivered.
type File struct {
	Name      string `json:"name"`
	Bytes     int64  `json:"bytes"`
	SHA256    string `json:"sha256"`
	Rows      *int64 `json:"rows"`
	RowsBasis string `json:"rows_basis"` // counted, server or unknown
}

// Origin is where a fetch came from: a URL, and the query or server where there is one.
type Origin struct {
	URL    string `json:"url"`
	Query  string `json:"query,omitempty"`
	Server string `json:"server,omitempty"`
}

// Upstream is what the server said about what it sent.
type Upstream struct {
	ETag         *string `json:"etag"`
	LastModified *string `json:"last_modified"`
}

// Receipt is one fetch.
type Receipt struct {
	ReceiptVersion     int            `json:"receipt_version"`
	Source             string         `json:"source"`
	Partition          map[string]any `json:"partition"`
	Rev                string         `json:"rev"`
	FetchedAt          *string        `json:"fetched_at"`
	FetchedAtPrecision string         `json:"fetched_at_precision"` // microsecond, second or unknown
	FileMtime          string         `json:"file_mtime,omitempty"` // a hint only, never the fetch time
	Origin             Origin         `json:"origin"`
	Upstream           Upstream       `json:"upstream"`
	Collector          string         `json:"collector"`
	Status             string         `json:"status"` // ok, quarantined or checksum_mismatch
	Reason             string         `json:"reason,omitempty"`
	Files              []File         `json:"files"`
}

var safeSource = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]*$`)

// At is a fetch time as receipts hold it: UTC, rounded UP to the microsecond, so a receipt is never
// earlier than the fetch it records.
func At(t time.Time) time.Time {
	t = t.UTC()
	if r := t.Truncate(time.Microsecond); r.Before(t) {
		return r.Add(time.Microsecond)
	}
	return t
}

// New is a receipt for a fetch completed at fetched (after the body was read), with the
// fields every receipt has; the caller adds the rest.
func New(source string, partition map[string]any, fetched time.Time, origin Origin, collector string, files ...File) Receipt {
	r := Receipt{ReceiptVersion: Version, Source: source, Partition: partition, Origin: origin, Collector: collector,
		Status: "ok", Files: files}
	r.SetFetched(At(fetched), "microsecond")
	return r
}

// SetFetched sets the fetch time and the revision it names, at a precision of microsecond or
// millisecond: a collector whose own record holds milliseconds (solar's history) uses those, so the
// receipt and the record agree and the receipt can be written again from the record.
func (r *Receipt) SetFetched(t time.Time, precision string) {
	t = t.UTC()
	layout := "2006-01-02T15:04:05.000000Z"
	if precision == "millisecond" {
		layout = "2006-01-02T15:04:05.000Z"
	}
	s := t.Format(layout)
	r.FetchedAt, r.FetchedAtPrecision, r.Rev = &s, precision, t.Format(RevLayout)
}

// Optional is s, or nil for "": an absent header is null in a receipt, never "".
func Optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// Count is n as a receipt's rows.
func Count(n int64) *int64 { return &n }

// Write writes r into spool's receipts folder and returns its path. A receipt already there with the
// same bytes (a retry) is accepted; one with other bytes is never replaced.
func Write(spool string, r Receipt) (string, error) {
	if !safeSource.MatchString(r.Source) || len(r.Files) == 0 || r.Rev == "" {
		return "", fmt.Errorf("receipt: source %q, %d files, rev %q", r.Source, len(r.Files), r.Rev)
	}
	t, err := time.Parse(RevLayout, r.Rev)
	if err != nil {
		return "", fmt.Errorf("receipt: rev %q: %w", r.Rev, err)
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", err
	}
	b = append(b, '\n')
	dir := filepath.Join(spool, "receipts", t.Format("2006"), t.Format("01"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := pathOf(spool, r, t)
	tmp, err := os.CreateTemp(dir, ".receipt-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		return "", err
	}
	if err := os.Link(tmp.Name(), path); err != nil {
		if old, rerr := os.ReadFile(path); rerr == nil {
			if bytes.Equal(old, b) {
				return path, nil
			}
			return "", fmt.Errorf("receipt %s: another receipt for the same fetch time, file and source", path)
		}
		if !os.IsExist(err) {
			// a filesystem without hard links: created exclusively in place instead
			if werr := writeExclusive(path, b); werr != nil {
				return "", fmt.Errorf("receipt %s: %w", path, werr)
			}
			return path, nil
		}
		return "", fmt.Errorf("receipt %s: %w", path, err)
	}
	return path, nil
}

// writeExclusive creates path, which must not exist, with b, and removes it again if the write fails.
func writeExclusive(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(path)
		return err
	}
	return nil
}

func pathOf(spool string, r Receipt, t time.Time) string {
	return filepath.Join(spool, "receipts", t.Format("2006"), t.Format("01"),
		r.Rev+"."+r.Source+"."+filepath.Base(r.Files[0].Name)+".receipt.json")
}

// Exists says whether a receipt for r's fetch time, source and first file is already in spool.
func Exists(spool string, r Receipt) bool {
	t, err := time.Parse(RevLayout, r.Rev)
	if err != nil || len(r.Files) == 0 {
		return false
	}
	_, err = os.Lstat(pathOf(spool, r, t))
	return err == nil
}

// HashFile is the size and SHA-256 (hex) of the file at path.
func HashFile(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return 0, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}
