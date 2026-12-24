// lake-sync copies each fetch the collectors recorded into the lake's raw zone (IONIS Data Spec
// LAKE.md, IONIS-LAKE-0010 to -0012).
//
// For every receipt in a spool's receipts/ folder it finds the bytes the receipt names, by size and
// SHA-256, in the live file or the copy the collector kept under history/ when a refetch replaced it,
// and copies them to
//
//	<lake>/raw/<source>/<partition>/rev=<rev>/<name>
//
// through a temporary name, reading the lake's copy back and checking its SHA-256 before it is
// given its name. The receipt is copied unchanged to _receipt.json in the same folder, last, so a
// revision with a _receipt.json is complete. A revision already in the lake is skipped when its
// receipt is the same bytes, and is an error when it is not: nothing in the lake is ever replaced.
//
// The spool is only read. A file with no receipt (one fetched before the collectors wrote them) is
// not this program's: the lake's opening inventory gives it its revision. A receipt whose bytes
// can't be found, or any other failure, is reported and makes the run exit non-zero, so the unit
// fails and the morning health check names it; the next run tries again.
package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"

	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/receipt"
)

// Version is set at build time.
var Version = "dev"

// candidate is a file that may hold a receipt's bytes; gz means they are stored gzipped (solar's history).
type candidate struct {
	path string
	gz   bool
	lake bool // a copy in the lake, read back past the cache
}

// source is one collector's spool: where its receipts are, how its partitions are named, and where
// the bytes a receipt names may be.
type source struct {
	name  string
	spool string
	// part is the receipt's partition as the lake's folder path, or an error for one that isn't valid.
	part func(p map[string]any) (string, error)
	// find lists where the bytes of f may be, most likely first.
	find func(spool string, f receipt.File, p map[string]any) []candidate
}

var (
	safeName  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	revFolder = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}\.[0-9]{6}Z$`)
)

func intPart(p map[string]any, k string, lo, hi int) (int, error) {
	v, ok := p[k].(float64)
	if !ok || v != float64(int(v)) || int(v) < lo || int(v) > hi {
		return 0, fmt.Errorf("partition %s = %v", k, p[k])
	}
	return int(v), nil
}

func ymd(p map[string]any, withDay bool) (string, error) {
	y, err := intPart(p, "year", 1900, 9999)
	if err != nil {
		return "", err
	}
	m, err := intPart(p, "month", 1, 12)
	if err != nil {
		return "", err
	}
	s := fmt.Sprintf("year=%04d/month=%02d", y, m)
	if withDay {
		d, err := intPart(p, "day", 1, 31)
		if err != nil {
			return "", err
		}
		s += fmt.Sprintf("/day=%02d", d)
	}
	return s, nil
}

// kept lists dir's files matching pattern whose names carry the first 12 hex of sum, as every
// collector names its kept copies.
func kept(pattern, sum string) []candidate {
	m, _ := filepath.Glob(pattern)
	var out []candidate
	for _, p := range m {
		if strings.Contains(filepath.Base(p), "."+sum[:12]+".") {
			out = append(out, candidate{path: p})
		}
	}
	return out
}

func sources(liveDir, dataDir, solarDir string) []source {
	var out []source
	if liveDir != "" {
		out = append(out, source{name: "wspr.live", spool: liveDir,
			part: func(p map[string]any) (string, error) { return ymd(p, true) },
			find: func(spool string, f receipt.File, p map[string]any) []candidate {
				yi, _ := intPart(p, "year", 1900, 9999)
				mi, _ := intPart(p, "month", 1, 12)
				y, m := fmt.Sprintf("%04d", yi), fmt.Sprintf("%02d", mi)
				day := strings.TrimSuffix(f.Name, ".jsonl.gz")
				return append([]candidate{{path: filepath.Join(spool, y, m, f.Name)}},
					kept(filepath.Join(spool, "history", y, m, day+".*.jsonl.gz.kept"), f.SHA256)...)
			}})
	}
	if dataDir != "" {
		out = append(out, source{name: "wsprnet", spool: dataDir,
			part: func(p map[string]any) (string, error) { return ymd(p, false) },
			find: func(spool string, f receipt.File, _ map[string]any) []candidate {
				return append([]candidate{{path: filepath.Join(spool, f.Name)}},
					kept(filepath.Join(spool, "history", f.Name+".*.kept"), f.SHA256)...)
			}})
		wd := filepath.Join(dataDir, "wsprdaemon")
		out = append(out, source{name: "wsprdaemon", spool: wd,
			part: func(p map[string]any) (string, error) {
				t, _ := p["table"].(string)
				if t != "spots" && t != "noise" {
					return "", fmt.Errorf("partition table = %v", p["table"])
				}
				s, err := ymd(p, true)
				return "table=" + t + "/" + s, err
			},
			find: func(spool string, f receipt.File, p map[string]any) []candidate {
				t, _ := p["table"].(string)
				day := strings.TrimSuffix(f.Name, ".parquet")
				return append([]candidate{{path: filepath.Join(spool, t, f.Name)}},
					kept(filepath.Join(spool, "history", t, day+".*.parquet.kept"), f.SHA256)...)
			}})
	}
	if solarDir != "" {
		out = append(out, source{name: "solar", spool: solarDir,
			part: func(p map[string]any) (string, error) {
				n, _ := p["file"].(string)
				if !safeName.MatchString(n) {
					return "", fmt.Errorf("partition file = %v", p["file"])
				}
				return "file=" + n, nil
			},
			find: func(spool string, f receipt.File, _ map[string]any) []candidate {
				c := []candidate{{path: filepath.Join(spool, f.Name)}}
				m, _ := filepath.Glob(filepath.Join(spool, "history", "*", "*", "*", "*-"+f.Name+".gz"))
				for i := len(m) - 1; i >= 0; i-- { // newest first
					var rec struct {
						SHA256 string `json:"sha256"`
					}
					b, err := os.ReadFile(strings.TrimSuffix(m[i], ".gz") + ".meta.json")
					if err == nil && json.Unmarshal(b, &rec) == nil && rec.SHA256 == f.SHA256 {
						c = append(c, candidate{path: m[i], gz: true})
					}
				}
				return c
			}})
	}
	return out
}

// open is c's bytes as the receipt names them (ungzipped for solar's history). A lake copy is read
// past the page cache.
func (c candidate) open() (io.ReadCloser, error) {
	fi, err := os.Lstat(c.path)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", c.path)
	}
	if c.lake {
		return openUncached(c.path)
	}
	f, err := os.Open(c.path)
	if err != nil || !c.gz {
		return f, err
	}
	zr, err := gzip.NewReader(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{zr, f}, nil
}

func hashOf(r io.Reader) (int64, string, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	return n, hex.EncodeToString(h.Sum(nil)), err
}

// matches says whether c holds exactly f's bytes.
func matches(c candidate, f receipt.File) bool {
	r, err := c.open()
	if err != nil {
		return false
	}
	defer r.Close()
	n, sum, err := hashOf(r)
	return err == nil && n == f.Bytes && sum == f.SHA256
}

// copyVerified copies c's bytes to dst through a temporary name in its folder, reads the copy
// back, and gives it its name only if its size and SHA-256 are f's. A file already at dst must be
// those bytes (a run stopped after the rename).
func copyVerified(c candidate, f receipt.File, dst string) error {
	if _, err := os.Lstat(dst); err == nil {
		if !matches(candidate{path: dst, lake: true}, f) {
			return fmt.Errorf("%s is in the lake with other bytes", dst)
		}
		return nil
	}
	part := filepath.Join(filepath.Dir(dst), "."+filepath.Base(dst)+".part")
	os.Remove(part) // a stopped run's, never anything else's: only this program writes .part here
	r, err := c.open()
	if err != nil {
		return err
	}
	defer r.Close()
	out, err := os.OpenFile(part, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o444)
	if err != nil {
		return err
	}
	defer os.Remove(part)
	_, cerr := io.Copy(out, r)
	serr := out.Sync()
	if err := errors.Join(cerr, serr, out.Close()); err != nil {
		return err
	}
	if !matches(candidate{path: part, lake: true}, f) {
		return fmt.Errorf("the lake's copy of %s does not read back as %s", c.path, f.SHA256)
	}
	return os.Rename(part, dst)
}

// writeReceipt puts the receipt's bytes at dst, unchanged, through a temporary name.
func writeReceipt(b []byte, dst string) error {
	tmp := filepath.Join(filepath.Dir(dst), "._receipt.json.part")
	os.Remove(tmp)
	if err := os.WriteFile(tmp, b, 0o444); err != nil {
		os.Remove(tmp)
		return err
	}
	f, err := os.Open(tmp)
	if err == nil {
		err = errors.Join(f.Sync(), f.Close())
	}
	if err == nil {
		if got, rerr := readUncached(tmp); rerr != nil || !bytes.Equal(got, b) {
			err = fmt.Errorf("the lake's copy of the receipt does not read back: %v", rerr)
		}
	}
	if err == nil {
		err = os.Rename(tmp, dst)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

func readUncached(path string) ([]byte, error) {
	f, err := openUncached(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

type result int

const (
	synced result = iota
	already
)

// syncOne copies one receipt's revision into the lake.
func syncOne(lake string, s source, path string) (result, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	var r receipt.Receipt
	if err := json.Unmarshal(b, &r); err != nil {
		return 0, fmt.Errorf("not a receipt: %w", err)
	}
	if r.ReceiptVersion != receipt.Version || r.Source != s.name || !revFolder.MatchString(r.Rev) || len(r.Files) == 0 {
		return 0, fmt.Errorf("receipt version %d, source %q, rev %q, %d files", r.ReceiptVersion, r.Source, r.Rev, len(r.Files))
	}
	part, err := s.part(r.Partition)
	if err != nil {
		return 0, err
	}
	dir := filepath.Join(lake, "raw", s.name, filepath.FromSlash(part), "rev="+r.Rev)
	rcpt := filepath.Join(dir, "_receipt.json")
	if old, err := os.ReadFile(rcpt); err == nil {
		if !bytes.Equal(old, b) {
			return 0, fmt.Errorf("%s is in the lake with another receipt", dir)
		}
		return already, nil
	}
	for _, f := range r.Files {
		if !safeName.MatchString(f.Name) || f.Name == "_receipt.json" || len(f.SHA256) != 64 {
			return 0, fmt.Errorf("file %q, sha256 %q", f.Name, f.SHA256)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, err
	}
	for _, f := range r.Files {
		var src *candidate
		for _, c := range s.find(s.spool, f, r.Partition) {
			if matches(c, f) {
				src = &c
				break
			}
		}
		if src == nil {
			return 0, fmt.Errorf("no file in %s holds %s (%d bytes, sha256 %s): refused", s.spool, f.Name, f.Bytes, f.SHA256)
		}
		if err := copyVerified(*src, f, filepath.Join(dir, f.Name)); err != nil {
			return 0, err
		}
	}
	return synced, writeReceipt(b, rcpt)
}

// mounted says whether dir is a mount of its own, not a folder on its parent's filesystem: an
// unmounted mount point would take the lake's copies onto the local disk.
func mounted(dir string) bool {
	var a, b syscall.Stat_t
	if syscall.Stat(dir, &a) != nil || syscall.Stat(filepath.Dir(dir), &b) != nil {
		return false
	}
	return a.Dev != b.Dev
}

// run syncs every receipt of every source and returns the counts and the failures.
func run(lake string, srcs []source) (done, skipped int, failures []string) {
	for _, s := range srcs {
		paths, _ := filepath.Glob(filepath.Join(s.spool, "receipts", "*", "*", "*."+s.name+".*.receipt.json"))
		sort.Strings(paths) // by fetch time
		for _, p := range paths {
			res, err := syncOne(lake, s, p)
			switch {
			case err != nil:
				failures = append(failures, fmt.Sprintf("%s: %v", p, err))
			case res == already:
				skipped++
			default:
				done++
				log.Printf("%s: %s", s.name, filepath.Base(p))
			}
		}
	}
	return done, skipped, failures
}

func main() {
	lakeF := flag.String("lake", "", "The lake (default: $IONIS_LAKE_DIR); raw/ under it must be a mount of its own")
	unmounted := flag.Bool("allow-unmounted", false, "Accept a raw/ that is not a mount (tests and trial runs only)")
	version := flag.Bool("version", false, "Print the version and exit")
	flag.Parse()
	if *version {
		fmt.Println("lake-sync", Version)
		return
	}
	lake, err := common.ResolvePath(*lakeF, "IONIS_LAKE_DIR", "lake", "lake directory")
	if err != nil {
		log.Fatal(err)
	}
	if !*unmounted && !mounted(filepath.Join(lake, "raw")) {
		log.Fatalf("%s is not mounted: nothing copied", filepath.Join(lake, "raw"))
	}
	srcs := sources(os.Getenv("IONIS_WSPR_LIVE_DIR"), os.Getenv("IONIS_WSPR_DATA_DIR"), os.Getenv("IONIS_SOLAR_DATA_DIR"))
	if len(srcs) == 0 {
		log.Fatal("no spool configured: IONIS_WSPR_LIVE_DIR, IONIS_WSPR_DATA_DIR, IONIS_SOLAR_DATA_DIR")
	}
	done, skipped, failures := run(lake, srcs)
	for _, f := range failures {
		log.Print(f)
	}
	log.Printf("%d revisions copied, %d already in the lake, %d failed", done, skipped, len(failures))
	if len(failures) > 0 {
		os.Exit(1)
	}
}
