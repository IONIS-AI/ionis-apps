package common

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/receipt"
)

// FetchRecord is what we know about one fetch of a published file. LastModified is the server's
// Last-Modified header as sent (empty when there was none): it is the publication time of what
// the fetch holds, so a value's publication time is the LastModified of the first fetch that
// holds it.
type FetchRecord struct {
	File      string `json:"file"`
	URL       string `json:"url"`
	FinalURL  string `json:"final_url"`
	FetchedAt string `json:"fetched_at"`
	// FetchedAtKind says what FetchedAt measures. "receipt": the body had been read, rounded up
	// to the millisecond (KI7MT/ki7mt-ai-lab-devel#78, B6). Empty, in copies kept before that:
	// the request's start, in whole seconds. solar-versions dates a version by it, so a value is
	// never taken to have been available before its response arrived.
	FetchedAtKind string `json:"fetched_at_kind,omitempty"`
	LastModified  string `json:"last_modified"`
	ETag          string `json:"etag"`
	Bytes         int    `json:"bytes"`
	SHA256        string `json:"sha256"`
	// ReceivedAt and Collector are the lake receipt's fetch time (to the microsecond) and program,
	// kept so a receipt a failed run left out is written again exactly. Absent in older records.
	ReceivedAt string `json:"received_at,omitempty"`
	Collector  string `json:"collector,omitempty"`
}

// KeepFetch keeps one fetch for good: <root>/history/YYYY/MM/DD/HHMMSS-<name>.gz and its
// .meta.json beside it, by fetch time (UTC). received is when the body had been read: callers
// take it after the read, never before the request, and it is rounded UP to the millisecond. A published series is replaced in place by its
// publisher, so the copy at the top of <root> (which the ingesters read) only ever holds the
// latest; these hold every one, and nothing here is ever overwritten. A fetch identical to the
// last one kept is not kept again (it returns ""): the first fetch holding a value is the one that
// dates it, and the frequent downloads would otherwise store the same bytes every few minutes.
func KeepFetch(root, name, src string, resp *http.Response, body []byte, received time.Time) (string, error) {
	sum := sha256.Sum256(body)
	if last, ok := lastKept(filepath.Join(root, "history"), name); ok && last.SHA256 == hex.EncodeToString(sum[:]) {
		// The last kept fetch's receipt, if an earlier run kept the fetch but failed to write it.
		if r, ok := solarReceipt(last); ok && !receipt.Exists(root, r) {
			if _, err := receipt.Write(root, r); err != nil {
				return "", fmt.Errorf("the receipt of the kept %s of %s: %w", name, last.FetchedAt, err)
			}
		}
		return "", nil
	}
	t := ReceiptTime(received)
	dir := filepath.Join(root, "history", t.Format("2006"), t.Format("01"), t.Format("02"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	base := filepath.Join(dir, t.Format("150405")+"-"+name)
	rec := FetchRecord{File: name, URL: safeURL(src), FetchedAt: t.Format(ReceiptLayout), FetchedAtKind: "receipt",
		Bytes: len(body), SHA256: hex.EncodeToString(sum[:]),
		ReceivedAt: receipt.At(received).Format(receipt.TimeLayout), Collector: collector(resp)}
	if resp != nil {
		rec.FinalURL = safeURL(resp.Request.URL.String())
		rec.LastModified = resp.Header.Get("Last-Modified")
		rec.ETag = resp.Header.Get("ETag")
	}
	meta, _ := json.MarshalIndent(rec, "", "  ")
	if err := writeNew(base+".gz", func(f *os.File) error {
		zw := gzip.NewWriter(f)
		if _, err := zw.Write(body); err != nil {
			return err
		}
		return zw.Close()
	}); err != nil {
		return "", err
	}
	if err := writeNew(base+".meta.json", func(f *os.File) error {
		_, err := f.Write(append(meta, '\n'))
		return err
	}); err != nil {
		os.Remove(base + ".gz") // ours, written a moment ago: a body without its record is no entry
		return "", err
	}
	// The lake's receipt (IONIS-LAKE-0010), after the entry it names (its bytes, ungzipped), at the
	// record's millisecond. A failure is returned; the next fetch of the same bytes writes it.
	r, _ := solarReceipt(rec)
	if _, err := receipt.Write(root, r); err != nil {
		return base + ".gz", fmt.Errorf("kept %s, but its receipt: %w", base+".gz", err)
	}
	return base + ".gz", nil
}

// solarReceipt is the receipt of the kept fetch rec, from its record alone; false for a record
// kept before receipts, which the opening inventory covers instead.
func solarReceipt(rec FetchRecord) (receipt.Receipt, bool) {
	t, err := time.Parse(receipt.TimeLayout, rec.ReceivedAt)
	if err != nil || rec.Collector == "" {
		return receipt.Receipt{}, false
	}
	r := receipt.New("solar", map[string]any{"file": rec.File}, t, receipt.Origin{URL: rec.URL}, rec.Collector,
		receipt.File{Name: rec.File, Bytes: int64(rec.Bytes), SHA256: rec.SHA256, RowsBasis: "unknown"})
	r.Upstream = receipt.Upstream{ETag: receipt.Optional(rec.ETag), LastModified: receipt.Optional(rec.LastModified)}
	return r, true
}

// collector names the program that made a fetch: the User-Agent its request carried.
func collector(resp *http.Response) string {
	if resp != nil && resp.Request != nil {
		if ua := resp.Request.Header.Get("User-Agent"); ua != "" {
			return ua
		}
	}
	return filepath.Base(os.Args[0])
}

// ReceiptLayout is FetchedAt's form for a receipt: milliseconds, UTC.
const ReceiptLayout = "2006-01-02T15:04:05.000Z07:00"

// ReceiptTime is t in UTC rounded UP to the millisecond, so a receipt is never stored as earlier
// than it happened.
func ReceiptTime(t time.Time) time.Time {
	t = t.UTC()
	if r := t.Truncate(time.Millisecond); r.Before(t) {
		return r.Add(time.Millisecond)
	}
	return t
}

// safeURL is a URL as kept on disk: without user:password, and with every query value replaced,
// since a configured or redirected URL could carry a token in either. The query's names are kept,
// so the record still says which form of the request was made.
func safeURL(s string) string {
	return SafeURL(s)
}

// SafeURL is safeURL for diagnostics: what a log line may say about a URL.
func SafeURL(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return ""
	}
	u.User = nil
	u.Fragment = ""
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			q[k] = []string{"REDACTED"}
		}
		u.RawQuery = q.Encode()
	}
	return u.String()
}

// writeNew writes a file that must not exist yet, through a temp name and a hard link, so it is
// never overwritten and never seen half-written.
func writeNew(path string, fill func(*os.File) error) error {
	tmp := path + ".partial"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := fill(f); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	defer os.Remove(tmp)
	if err := os.Link(tmp, path); err != nil {
		return fmt.Errorf("keep %s: %w (a fetch at the same second already kept?)", path, err)
	}
	return nil
}

// lastKept reads the record of the newest fetch of name kept under hist (YYYY/MM/DD, newest day first).
func lastKept(hist, name string) (FetchRecord, bool) {
	suffix := "-" + name + ".meta.json"
	var walk func(dir string, depth int) (FetchRecord, bool)
	walk = func(dir string, depth int) (FetchRecord, bool) {
		ents, err := os.ReadDir(dir)
		if err != nil {
			return FetchRecord{}, false
		}
		names := make([]string, 0, len(ents))
		for _, e := range ents {
			if (depth < 3) == e.IsDir() {
				names = append(names, e.Name())
			}
		}
		sort.Sort(sort.Reverse(sort.StringSlice(names)))
		for _, n := range names {
			if depth < 3 {
				if r, ok := walk(filepath.Join(dir, n), depth+1); ok {
					return r, true
				}
			} else if strings.HasSuffix(n, suffix) {
				b, err := os.ReadFile(filepath.Join(dir, n))
				var r FetchRecord
				if err == nil && json.Unmarshal(b, &r) == nil {
					return r, true
				}
			}
		}
		return FetchRecord{}, false
	}
	return walk(hist, 0)
}

// FileReceipt writes the lake receipt (IONIS-LAKE-0010) for a solar file a collector has just put in
// place at path, as name, fetched from url and completed at fetched. spool is the solar data folder,
// the one whose receipts/ the lake's sync reads. The bytes are hashed where they now are, so the
// receipt names exactly what is kept.
func FileReceipt(spool, path, name, url, collector string, fetched time.Time) error {
	n, sum, err := receipt.HashFile(path)
	if err != nil {
		return err
	}
	r := receipt.New("solar", map[string]any{"file": name}, fetched, receipt.Origin{URL: SafeURL(url)}, collector,
		receipt.File{Name: name, Bytes: n, SHA256: sum, RowsBasis: "unknown"})
	_, err = receipt.Write(spool, r)
	return err
}
