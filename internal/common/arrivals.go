package common

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Arrival records (#78:A3): every downloader that keeps no other record of what it fetched
// appends a line here per file, so a later change on disk can be told from the source's.
// contest-download wrote them first (#78:A).

// ArrivalFile, in each folder a downloader writes to, has one line per file: what arrived, when, from where, and its
// SHA-256, so a later change on disk can be told from the site's.
const ArrivalFile = "fetched.tsv"

const ArrivalHeader = "file\tbytes\tsha256\tfetched_at\turl\tnote\n"

// Arrival is one fetched.tsv line.
type Arrival struct {
	File      string
	Bytes     int64
	SHA256    string
	FetchedAt time.Time // zero: not recorded at arrival
	URL       string
	Note      string
}

func (a Arrival) line() string {
	at := ""
	if !a.FetchedAt.IsZero() {
		at = a.FetchedAt.UTC().Format(time.RFC3339)
	}
	clean := func(s string) string { return strings.NewReplacer("\t", " ", "\n", " ", "\r", " ").Replace(s) }
	return strings.Join([]string{clean(a.File), strconv.FormatInt(a.Bytes, 10), a.SHA256, at, clean(a.URL), clean(a.Note)}, "\t") + "\n"
}

// RecordArrival appends a's line to dir's fetched.tsv (the header first, for a new file) and syncs it.
func RecordArrival(dir string, a Arrival) error {
	// One writer at a time in this process: workers fetching in parallel share a folder's file,
	// and the repair below is several steps. Runs of one downloader are already serialised by
	// its lock file.
	arrivalMu.Lock()
	defer arrivalMu.Unlock()
	path := filepath.Join(dir, ArrivalFile)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o664)
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err == nil && fi.Size() > 0 {
		// A line cut short (a full disk, a crash) is cut off, so this one starts clean and the
		// fragment is never mistaken for a record. Only the last byte is read, unless it's cut.
		var last [1]byte
		if _, err = f.ReadAt(last[:], fi.Size()-1); err == nil && last[0] != '\n' {
			var b []byte
			if b, err = os.ReadFile(path); err == nil {
				if err = f.Truncate(int64(strings.LastIndexByte(string(b), '\n') + 1)); err == nil {
					fi, err = f.Stat()
				}
			}
		}
	}
	if err == nil && fi.Size() == 0 {
		// Group-writable whatever this account's umask: the service account and a run by hand
		// both append here.
		if err = f.Chmod(0o664); err == nil {
			_, err = f.WriteString(ArrivalHeader)
		}
	}
	if err == nil {
		_, err = f.WriteString(a.line())
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

var arrivalMu sync.Mutex

// RecordFile hashes tmp, the fetched file about to be renamed to final, and records its arrival
// from url, under final's name, in final's folder's fetched.tsv. Called before the rename, so a
// file in place always has its line: if recording fails the rename is not done.
func RecordFile(tmp, final, url string, at time.Time) error {
	_, _, err := RecordFileHashed(tmp, final, url, at)
	return err
}

// RecordFileHashed is RecordFile, and returns the size and SHA-256 it recorded, so a caller that
// needs them (the lake's receipt) doesn't read the file a second time.
func RecordFileHashed(tmp, final, url string, at time.Time) (int64, string, error) {
	f, err := os.Open(tmp)
	if err != nil {
		return 0, "", err
	}
	h := sha256.New()
	n, err := io.Copy(h, f)
	f.Close()
	if err != nil {
		return 0, "", err
	}
	sum := hex.EncodeToString(h.Sum(nil))
	return n, sum, RecordArrival(filepath.Dir(final), Arrival{File: filepath.Base(final), Bytes: n,
		SHA256: sum, FetchedAt: at, URL: SafeURL(url)})
}
