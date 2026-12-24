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
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"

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
	// find lists where the bytes of f, fetched in revision rev, may be, most likely first.
	find func(spool string, f receipt.File, p map[string]any, rev string) []candidate
}

var (
	safeName  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	revFolder = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}\.[0-9]{6}Z$`)
	keptName  = regexp.MustCompile(`^(.+)\.[0-9]{8}T[0-9]{6}Z\.[0-9a-f]{12}\.kept$`)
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
			find: func(spool string, f receipt.File, p map[string]any, _ string) []candidate {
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
			find: func(spool string, f receipt.File, _ map[string]any, _ string) []candidate {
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
			find: func(spool string, f receipt.File, p map[string]any, _ string) []candidate {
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
			find: solarFinder()})
	}
	return out
}

// solarFinder finds a solar fetch's bytes: the top-level copy, else the history entry whose record
// names the same SHA-256 (indexed once, on the first receipt the top-level copy doesn't answer), else
// where the other solar collectors keep theirs: dscovr-ingest's polls under dscovr-rtsw/, named by
// the second they arrived (gzipped), and the NCEI mirrors under goes-xrs/ and dscovr/, by name.
func solarFinder() func(spool string, f receipt.File, _ map[string]any, rev string) []candidate {
	var index map[string][]string   // "<name> <sha256>" -> history entries
	var mirrors map[string][]string // name -> the mirrors' copies, kept ones too
	return func(spool string, f receipt.File, _ map[string]any, rev string) []candidate {
		live := candidate{path: filepath.Join(spool, f.Name)}
		if matches(live, f) {
			return []candidate{live}
		}
		var other []candidate
		if t, err := time.Parse(receipt.RevLayout, rev); err == nil {
			stamp := filepath.Join(spool, "dscovr-rtsw", t.Format("2006"), t.Format("01"), t.Format("02"), t.Format("150405")+"-"+f.Name)
			other = append(other, candidate{path: stamp + ".gz", gz: true})
			m, _ := filepath.Glob(stamp + "-[0-9]*.gz")
			for _, p := range m {
				other = append(other, candidate{path: p, gz: true})
			}
		}
		for _, c := range other {
			if matches(c, f) {
				return []candidate{c}
			}
		}
		if mirrors == nil { // listed once a run, on the first receipt nothing above answers
			mirrors = map[string][]string{}
			for _, pattern := range []string{"goes-xrs/*/*/*/*", "dscovr/*/*/*/*"} {
				m, _ := filepath.Glob(filepath.Join(spool, pattern))
				for _, p := range m {
					n := filepath.Base(p)
					if k := keptName.FindStringSubmatch(n); k != nil {
						n = k[1]
					}
					mirrors[n] = append(mirrors[n], p)
				}
			}
		}
		for _, p := range mirrors[f.Name] {
			if c := (candidate{path: p}); matches(c, f) {
				return []candidate{c}
			}
		}
		if index == nil {
			index = map[string][]string{}
			m, _ := filepath.Glob(filepath.Join(spool, "history", "*", "*", "*", "*.meta.json"))
			for _, meta := range m {
				var rec struct {
					File   string `json:"file"`
					SHA256 string `json:"sha256"`
				}
				b, err := os.ReadFile(meta)
				if err == nil && json.Unmarshal(b, &rec) == nil {
					k := rec.File + " " + rec.SHA256
					index[k] = append(index[k], strings.TrimSuffix(meta, ".meta.json")+".gz")
				}
			}
		}
		var c []candidate
		for _, p := range index[f.Name+" "+f.SHA256] {
			c = append(c, candidate{path: p, gz: true})
		}
		return c
	}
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
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	r, err := c.open()
	if err != nil {
		return err
	}
	defer r.Close()
	return publish(dst, func(w io.Writer) error { _, err := io.Copy(w, r); return err },
		func(tmp string) bool { return matches(candidate{path: tmp, lake: true}, f) })
}

// publish writes dst, which must not exist, through a temporary name of its own in dst's folder:
// fill writes it, verify reads it back, and only then is it linked to dst, which never replaces a
// file. If another run published dst first, dst must pass verify too.
func publish(dst string, fill func(io.Writer) error, verify func(path string) bool) error {
	tmp, err := os.CreateTemp(filepath.Dir(dst), "."+filepath.Base(dst)+".*.part")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	ferr := fill(tmp)
	if err := errors.Join(ferr, tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if afterFill != nil {
		afterFill(tmp.Name())
	}
	if err := os.Chmod(tmp.Name(), 0o444); err != nil {
		return err
	}
	if !verify(tmp.Name()) {
		return fmt.Errorf("the lake's copy of %s does not read back as it was written", filepath.Base(dst))
	}
	if err := os.Link(tmp.Name(), dst); err != nil {
		if errors.Is(err, fs.ErrExist) && verify(dst) {
			return nil
		}
		return fmt.Errorf("publish %s: %w", dst, err)
	}
	return nil
}

// afterFill is a test's: it changes a written copy before it is read back, which must then be refused.
var afterFill func(tmp string)

// writeReceipt puts the receipt's bytes at dst, unchanged.
func writeReceipt(b []byte, dst string) error {
	same := func(p string) bool {
		got, err := readUncached(p)
		return err == nil && bytes.Equal(got, b)
	}
	return publish(dst, func(w io.Writer) error { _, err := w.Write(b); return err }, same)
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
	dir, err := revDir(lake, s, r)
	if err != nil {
		return 0, err
	}
	rcpt := filepath.Join(dir, "_receipt.json")
	if old, err := os.ReadFile(rcpt); err == nil {
		if !bytes.Equal(old, b) {
			return 0, fmt.Errorf("%s is in the lake with another receipt", dir)
		}
		return already, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	for _, f := range r.Files {
		if !safeName.MatchString(f.Name) || f.Name == "_receipt.json" || len(f.SHA256) != 64 {
			return 0, fmt.Errorf("file %q, sha256 %q", f.Name, f.SHA256)
		}
	}
	if err := mkdirUnder(filepath.Join(lake, "raw"), dir); err != nil {
		return 0, err
	}
	for _, f := range r.Files {
		var src *candidate
		for _, c := range s.find(s.spool, f, r.Partition, r.Rev) {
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

// revDir is the lake folder of r's revision.
func revDir(lake string, s source, r receipt.Receipt) (string, error) {
	part, err := s.part(r.Partition)
	if err != nil {
		return "", err
	}
	return filepath.Join(lake, "raw", s.name, filepath.FromSlash(part), "rev="+r.Rev), nil
}

// backlog counts the receipts fetched more than maxAge before now whose revision is not complete in
// the lake (no _receipt.json), and names the oldest. A run's own errors fail it already; this is what
// catches a sync that has stopped getting through, whatever the reason, once it runs again.
func backlog(lake string, srcs []source, maxAge time.Duration, now time.Time) (n int, oldest string) {
	cutoff := now.Add(-maxAge)
	var oldestRev string
	for _, s := range srcs {
		paths, _ := receipts(filepath.Join(s.spool, "receipts"), s.name) // an unreadable folder is a failure of run's
		for _, p := range paths {
			var r receipt.Receipt
			b, err := os.ReadFile(p)
			if err != nil || json.Unmarshal(b, &r) != nil {
				continue // reported by run
			}
			t, err := time.Parse(receipt.RevLayout, r.Rev)
			if err != nil || !t.Before(cutoff) {
				continue
			}
			dir, err := revDir(lake, s, r)
			if err == nil {
				if _, err := os.Lstat(filepath.Join(dir, "_receipt.json")); err == nil {
					continue
				}
			}
			n++
			if oldestRev == "" || r.Rev < oldestRev {
				oldestRev, oldest = r.Rev, r.Rev+" ("+s.name+")"
			}
		}
	}
	return n, oldest
}

// mkdirUnder makes dir, under root, refusing any folder on the way that is a link: a revision
// written through one would land outside the lake while the run reported it copied. root must
// still be a mount of its own (checked again here, for every revision).
func mkdirUnder(root, dir string) error {
	if checkMount && !mounted(root) {
		return fmt.Errorf("%s is no longer mounted", root)
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%s is not under %s", dir, root)
	}
	p := root
	for _, c := range strings.Split(rel, string(filepath.Separator)) {
		p = filepath.Join(p, c)
		fi, err := os.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) {
			if err := os.Mkdir(p, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			fi, err = os.Lstat(p)
		}
		if err != nil {
			return err
		}
		if !fi.IsDir() {
			return fmt.Errorf("%s is not a folder (a link?): refused", p)
		}
	}
	return nil
}

// checkMount is main's: tests and -allow-unmounted run on an ordinary folder.
var checkMount = false

// mounted says whether dir is a mount of its own, not a folder on its parent's filesystem: an
// unmounted mount point would take the lake's copies onto the local disk.
func mounted(dir string) bool {
	var a, b syscall.Stat_t
	if syscall.Stat(dir, &a) != nil || syscall.Stat(filepath.Dir(dir), &b) != nil {
		return false
	}
	return a.Dev != b.Dev
}

// receipts lists dir's receipts of source, by fetch time. A folder that can't be read is an error,
// not an empty list; a spool with no receipts/ yet (nothing fetched since receipts began) is none.
func receipts(dir, source string) ([]string, error) {
	var out []string
	suffix, prefix := ".receipt.json", "."+source+"."
	if fi, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else if !fi.IsDir() {
		return nil, fmt.Errorf("%s is not a folder (a link?): its receipts would not be read", dir)
	}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return fmt.Errorf("%s is a link: its receipts would not be read", p)
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), suffix) && strings.Contains(d.Name(), prefix) {
			out = append(out, p)
		}
		return nil
	})
	sort.Strings(out)
	return out, err
}

// run syncs every receipt of every source and returns the counts and the failures.
func run(lake string, srcs []source) (done, skipped int, failures []string) {
	for _, s := range srcs {
		paths, err := receipts(filepath.Join(s.spool, "receipts"), s.name)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s receipts: %v", s.name, err))
		}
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
	maxAge := flag.Duration("max-age", 24*time.Hour, "Fail when a receipt fetched longer ago than this is not in the lake")
	version := flag.Bool("version", false, "Print the version and exit")
	openingF := flag.String("opening", "", "Make the lake's opening inventory, dated YYYYMMDD (once; see inventory.go)")
	spoolsF := flag.String("spools", "", "-opening: the spools to list, name=dir,name=dir")
	stateF := flag.String("state", "", "-opening: folders to keep as state, name=dir,name=dir")
	out := flag.String("out", "", "-opening: where the inventory goes on a dry run or when it is not certified")
	dry := flag.Bool("dry-run", false, "-opening: list and hash only; copy nothing")
	workers := flag.Int("workers", 4, "-opening: files hashed at once")
	attach := flag.String("attach", "", "-opening: documents to write into the manifest beside the inventory, path,path")
	excludeF := flag.String("exclude", "", "-opening: exact folders inside a spool to leave out unread, by the owner's choice, dir,dir")
	flag.Parse()
	if *version {
		fmt.Println("lake-sync", Version)
		return
	}
	lake, err := common.ResolvePath(*lakeF, "IONIS_LAKE_DIR", "lake", "lake directory")
	if err != nil {
		log.Fatal(err)
	}
	checkMount = !*unmounted
	if *openingF == "" && (*spoolsF != "" || *stateF != "" || *out != "" || *dry || *attach != "" || *excludeF != "") {
		log.Fatal("-spools, -state, -out, -attach, -exclude and -dry-run are -opening's: nothing done")
	}
	if *openingF != "" {
		pairs := func(s string) (map[string]string, error) {
			m := map[string]string{}
			for _, kv := range strings.Split(s, ",") {
				k, v, ok := strings.Cut(kv, "=")
				if kv == "" {
					continue
				}
				if !ok || !safeName.MatchString(k) || !filepath.IsAbs(v) {
					return nil, fmt.Errorf("%q: name=/absolute/dir", kv)
				}
				if _, dup := m[k]; dup {
					return nil, fmt.Errorf("%q: %s named twice", kv, k)
				}
				m[k] = filepath.Clean(v)
			}
			return m, nil
		}
		spools, err := pairs(*spoolsF)
		if err != nil || len(spools) == 0 {
			log.Fatalf("-spools: %v (at least one)", err)
		}
		states, err := pairs(*stateF)
		if err != nil {
			log.Fatalf("-state: %v", err)
		}
		r := roots{live: os.Getenv("IONIS_WSPR_LIVE_DIR"), data: os.Getenv("IONIS_WSPR_DATA_DIR"),
			solar: os.Getenv("IONIS_SOLAR_DATA_DIR"), states: map[string]string{}}
		for _, p := range strings.Split(*attach, ",") {
			if p != "" {
				r.attach = append(r.attach, p)
			}
		}
		r.exclude = map[string]bool{}
		for _, p := range strings.Split(*excludeF, ",") {
			if p == "" {
				continue
			}
			// an exact folder, inside a spool, never a pattern: what is left out is named, not matched
			fi, err := os.Lstat(p)
			inSpool := false
			for _, sp := range spools {
				if rel, rerr := filepath.Rel(sp, p); rerr == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, "../") {
					inSpool = true
				}
			}
			if !filepath.IsAbs(p) || filepath.Clean(p) != p || err != nil || !fi.IsDir() || !inSpool {
				log.Fatalf("-exclude %s: must be an existing folder inside a spool, its exact clean absolute path", p)
			}
			r.exclude[p] = true
		}
		if r.live == "" || r.data == "" || r.solar == "" {
			log.Fatal("-opening needs IONIS_WSPR_LIVE_DIR, IONIS_WSPR_DATA_DIR and IONIS_SOLAR_DATA_DIR: without them every fetch would be unmapped")
		}
		r.wd = filepath.Join(r.data, "wsprdaemon")
		// The walk follows no link, so every root it starts from must be a folder itself.
		for _, d := range append(mapValues(spools), mapValues(states)...) {
			if fi, err := os.Lstat(d); err != nil || !fi.IsDir() {
				log.Fatalf("%s is not a folder (missing, or a link): nothing under it would be listed", d)
			}
		}
		for _, d := range []string{r.live, r.data, r.solar} {
			if fi, err := os.Lstat(d); err != nil || !fi.IsDir() {
				log.Fatalf("%s is not a folder (missing, or a link): its fetches would not be listed", d)
			}
			in := false
			for _, sp := range spools {
				if rel, err := filepath.Rel(sp, d); err == nil && rel != ".." && !strings.HasPrefix(rel, "../") {
					in = true
				}
			}
			if !in {
				log.Fatalf("%s is in none of -spools: its fetches would not be listed", d)
			}
		}
		type root struct{ name, dir string }
		var all []root
		for n, d := range spools {
			all = append(all, root{"spool " + n, d})
		}
		for n, d := range states {
			if _, clash := spools["state-"+n]; clash {
				log.Fatalf("-state %s: a spool is already named state-%s", n, n)
			}
			all = append(all, root{"state " + n, d})
		}
		for _, st := range all {
			if !strings.HasPrefix(st.name, "state ") {
				continue
			}
			dir := st.dir
			for _, o := range all {
				if o == st {
					continue
				}
				other := o.dir
				for _, pair := range [][2]string{{dir, other}, {other, dir}} {
					if rel, err := filepath.Rel(pair[0], pair[1]); err == nil && rel != ".." && !strings.HasPrefix(rel, "../") {
						log.Fatalf("-state %s overlaps %s: its files would be listed twice", dir, other)
					}
				}
			}
		}
		for name, dir := range states {
			r.states[dir] = name
			spools["state-"+name] = dir
		}
		if *dry {
			checkMount = false
		} else {
			for _, z := range []string{"raw", "state", "manifests"} {
				if checkMount && !mounted(filepath.Join(lake, z)) {
					log.Fatalf("%s is not mounted: nothing copied", filepath.Join(lake, z))
				}
			}
		}
		lockDir := os.Getenv("IONIS_STATE_DIR")
		if lockDir == "" {
			lockDir = os.TempDir()
		}
		l, err := common.OpenLock(filepath.Join(lockDir, "lake-inventory.lock"))
		if err != nil {
			log.Fatal(err)
		}
		if err := syscall.Flock(int(l.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			log.Fatal("another lake-sync -opening is running")
		}
		defer l.Close()
		if err := opening(lake, *openingF, *out, spools, r, max(*workers, 1), *dry); err != nil {
			log.Print(err)
			os.Exit(1)
		}
		return
	}
	if checkMount && !mounted(filepath.Join(lake, "raw")) {
		log.Fatalf("%s is not mounted: nothing copied", filepath.Join(lake, "raw"))
	}
	srcs := sources(os.Getenv("IONIS_WSPR_LIVE_DIR"), os.Getenv("IONIS_WSPR_DATA_DIR"), os.Getenv("IONIS_SOLAR_DATA_DIR"))
	if len(srcs) == 0 {
		log.Fatal("no spool configured: IONIS_WSPR_LIVE_DIR, IONIS_WSPR_DATA_DIR, IONIS_SOLAR_DATA_DIR")
	}
	lockDir := os.Getenv("IONIS_STATE_DIR")
	if lockDir == "" {
		lockDir = os.TempDir()
	}
	l, err := common.OpenLock(filepath.Join(lockDir, "lake-sync.lock"))
	if err != nil {
		log.Fatal(err)
	}
	if err := syscall.Flock(int(l.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		log.Fatal("another lake-sync is running")
	}
	defer l.Close()
	done, skipped, failures := run(lake, srcs)
	for _, f := range failures {
		log.Print(f)
	}
	log.Printf("%d revisions copied, %d already in the lake, %d failed", done, skipped, len(failures))
	behind, oldest := backlog(lake, srcs, *maxAge, time.Now())
	if behind > 0 {
		log.Printf("BACKLOG: %d receipts fetched more than %s ago are not in the lake; the oldest is %s", behind, *maxAge, oldest)
	}
	if len(failures) > 0 || behind > 0 {
		os.Exit(1)
	}
}

func mapValues(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}
