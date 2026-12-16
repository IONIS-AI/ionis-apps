package main

// How contest-download treats the sites it reads (#78:C10).
//
// The CQ sites' robots.txt disallow /publiclogs/ and ARRL's disallows /showpubliclog.php. KI7MT
// decided on 2026-12-16 that those lines are aimed at web crawlers and indexers, which this is not:
// it knows what it holds, asks only for what has been added, says who it is, and runs weekly. What
// keeps it that way is in this file:
//
//   - Years come from the links on each site's own public-logs page, never from guessed paths.
//   - A year's listing is read again only while logs still arrive (the newest two years); older ones
//     only with -refresh, by hand.
//   - A log already on disk is never fetched again, and never replaced.
//   - One request at a time, spacedBy apart.
//   - A 429, or a 503 that says when to come back, stops the run, and no request goes to that
//     site until the time it named (clamped to [1 min, 1 h]).

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
)

// spacedBy is the default gap between two requests. Neither CQ nor ARRL states a request limit,
// so this is a judgement, recorded here so it can be revisited: one request every 3 s is at most
// 1,200 an hour, from one connection, at a time the sites are otherwise quiet (Sunday 05:00 UTC).
// A week's run is a few dozen listing pages and the new logs; only a first fetch of a new year is
// thousands, and at this spacing that takes hours, which is fine: nothing waits on it.
const spacedBy = 3 * time.Second

// userAgent says what is asking and where to read about it; it names no person.
var userAgent = fmt.Sprintf("contest-download/%s (IONIS-AI; +https://github.com/IONIS-AI/ionis-apps)", Version)

// recentYears is how many of a series' newest years have their listing read on every run: public
// logs keep appearing for months after a contest.
const recentYears = 2

// ---------------------------------------------------------------------------------------------
// Year discovery from the site's own links
// ---------------------------------------------------------------------------------------------

var (
	// An anchor's href, any case, spaced or not, quoted or not; not data-href or another attribute
	// ending in href. HTML comments are removed first.
	anchorRe   = regexp.MustCompile(`(?is)<a\b[^>]*?\shref\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]+))`)
	commentRe  = regexp.MustCompile(`(?s)<!--.*?-->`)
	yearPathRe = regexp.MustCompile(`^([0-9]{4})(ph|cw)?/$`)
)

// cqFolders reads the year folders a CQ public-logs page (at c.BaseURL) links: <yyyy><mode>/ for
// a series with modes, <yyyy>/ for one without, however the link is spelled, so long as it
// resolves to a folder directly under the page on the same site. Links of another shape, or of a
// mode the series doesn't have, are ignored. Sorted, newest last.
func cqFolders(page []byte, c Contest) []workDir {
	base, err := url.Parse(c.BaseURL)
	if err != nil {
		return nil
	}
	seen := map[string]bool{}
	var out []workDir
	page = commentRe.ReplaceAll(page, nil)
	for _, h := range anchorRe.FindAllSubmatch(page, -1) {
		ref, err := url.Parse(string(h[1]) + string(h[2]) + string(h[3]))
		if err != nil {
			continue
		}
		u := base.ResolveReference(ref)
		if u.Host != base.Host || u.RawQuery != "" || !strings.HasPrefix(u.Path, base.Path) {
			continue
		}
		m := yearPathRe.FindStringSubmatch(strings.TrimPrefix(u.Path, base.Path))
		if m == nil {
			continue
		}
		y, _ := strconv.Atoi(m[1])
		mode := m[2]
		if len(c.Modes) == 0 {
			if mode != "" {
				continue
			}
		} else if !contains(c.Modes, mode) {
			continue
		}
		sub := m[1] + mode
		if y < c.YearMin || seen[sub] {
			continue
		}
		seen[sub] = true
		out = append(out, workDir{year: y, mode: mode, subdir: sub})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].subdir < out[j].subdir })
	return out
}

type workDir struct {
	year   int
	mode   string
	subdir string
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// oldestRecent is the oldest of the newest recentYears years a series publishes (years sorted,
// distinct): published years, not calendar ones, so a year the series skipped doesn't count.
func oldestRecent(years []int) int {
	if len(years) == 0 {
		return 0
	}
	return years[max(len(years)-recentYears, 0)]
}

// readListing reports whether a folder's listing is read this run: always for the newest
// recentYears published (year >= recentFrom), and when there is no saved one or -refresh asks.
func readListing(year, recentFrom int, haveManifest, refresh bool) bool {
	return refresh || !haveManifest || year >= recentFrom
}

// pacer holds each request until gap has passed since the one before. One request at a time:
// the downloader makes them in sequence, and the mutex keeps that true if it ever doesn't.
type pacer struct {
	next    http.RoundTripper
	gap     time.Duration
	timeout time.Duration // per request, from when it is sent; 0: none
	mu      sync.Mutex
	last    time.Time
}

// cancelOnClose ends a request's timeout context when its body is closed, not before: the body is
// read after RoundTrip returns.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

func (p *pacer) RoundTrip(r *http.Request) (*http.Response, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if wait := time.Until(p.last.Add(p.gap)); !p.last.IsZero() && wait > 0 {
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-r.Context().Done():
			t.Stop()
			return nil, r.Context().Err()
		}
	}
	// The gap runs from when an answer is finished with, not from when its request started: a slow
	// connect must not let the next request follow the answer at once.
	defer func() { p.last = time.Now() }()
	ctx, cancel := r.Context(), context.CancelFunc(func() {})
	if p.timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, p.timeout)
	}
	resp, err := p.next.RoundTrip(r.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = cancelOnClose{resp.Body, func() {
		cancel()
		p.mu.Lock()
		p.last = time.Now()
		p.mu.Unlock()
	}}
	return resp, nil
}

// checkArchive refuses an archive root that is the old archive's parent (it holds _v2): the
// first-generation download stops years early, and loading from there would key every log under
// "_v2/..." and load it again (fleet-ops STORAGE-DICTIONARY, 2026-09-22).
func checkArchive(root string) error {
	if fi, err := os.Stat(filepath.Join(root, "_v2")); err == nil && fi.IsDir() {
		return fmt.Errorf("%s holds _v2: it is the old archive's parent; use %s", root, filepath.Join(root, "_v2"))
	}
	return nil
}

// mkdirShared makes path and any missing parents group-writable and setgid whatever the umask,
// so a folder made by a run by hand stays writable by the weekly run's account, and the group
// carries down.
func mkdirShared(path string) error {
	if fi, err := os.Stat(path); err == nil {
		if !fi.IsDir() {
			return fmt.Errorf("%s is not a directory", path)
		}
		return nil
	}
	if parent := filepath.Dir(path); parent != path {
		if err := mkdirShared(parent); err != nil {
			return err
		}
	}
	if err := os.Mkdir(path, 0o775); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	} else if err == nil {
		return os.Chmod(path, 0o775|os.ModeSetgid)
	}
	return nil
}

// logFolders lists every <series>/<folder> under dest; an unreadable one is an error, not a
// folder skipped.
func logFolders(dest string) ([]string, error) {
	series, err := os.ReadDir(dest)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, s := range series {
		if !s.IsDir() || strings.HasPrefix(s.Name(), ".") || strings.HasPrefix(s.Name(), "_") {
			continue
		}
		folders, err := os.ReadDir(filepath.Join(dest, s.Name()))
		if err != nil {
			return nil, err
		}
		for _, f := range folders {
			if f.IsDir() {
				out = append(out, filepath.Join(dest, s.Name(), f.Name()))
			}
		}
	}
	return out, nil
}

// ---------------------------------------------------------------------------------------------
// Being told to wait
// ---------------------------------------------------------------------------------------------

// waitError is a site asking us to stop for a while.
type waitError struct {
	host  string
	until time.Time
	code  int
}

func (e *waitError) Error() string {
	return fmt.Sprintf("%s answered %d: no request to it before %s", e.host, e.code, e.until.Format(time.RFC3339))
}

// askedToWait turns a 429, or a 503 with Retry-After, into a waitError; anything else into nil. A
// 429 without Retry-After waits the longest the clamp allows.
func askedToWait(resp *http.Response, now time.Time) *waitError {
	ra := resp.Header.Get("Retry-After")
	if resp.StatusCode != http.StatusTooManyRequests && !(resp.StatusCode == http.StatusServiceUnavailable && ra != "") {
		return nil
	}
	d := time.Hour
	if s, err := strconv.Atoi(strings.TrimSpace(ra)); err == nil {
		d = time.Duration(s) * time.Second
	} else if t, err := http.ParseTime(ra); err == nil {
		d = t.Sub(now)
	}
	d = min(max(d, time.Minute), time.Hour)
	return &waitError{host: resp.Request.URL.Host, until: now.Add(d), code: resp.StatusCode}
}

// waits is the saved "not before" per host, kept beside the logs so the next run honours it.
type waits map[string]time.Time

const waitsFile = ".contest-download-waits.json"

func loadWaits(dest string) (waits, error) {
	b, err := os.ReadFile(filepath.Join(dest, waitsFile))
	if errors.Is(err, os.ErrNotExist) {
		return waits{}, nil
	}
	if err != nil {
		return nil, err
	}
	w := waits{}
	if err := json.Unmarshal(b, &w); err != nil {
		return nil, fmt.Errorf("%s: %w", waitsFile, err)
	}
	return w, nil
}

func (w waits) save(dest string) error {
	b, _ := json.MarshalIndent(w, "", "  ")
	tmp := filepath.Join(dest, "."+waitsFile+".tmp")
	if err := os.WriteFile(tmp, append(b, '\n'), 0o664); err != nil {
		return err
	}
	// Readable and writable by both accounts whatever this one's umask.
	if err := os.Chmod(tmp, 0o664); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dest, waitsFile))
}

// note records w and saves it at once, so a run that ends early still honours it next time.
func (w waits) note(dest string, e *waitError) {
	w[e.host] = e.until
	if err := w.save(dest); err != nil {
		fmt.Fprintf(os.Stderr, "WARNING: saving %s: %v\n", waitsFile, err)
	}
}

// sameHostRedirects is the client's redirect policy: none followed.
func sameHostRedirects(req *http.Request, via []*http.Request) error {
	// No redirect is followed. The caller gets the redirect itself and fails on its status, naming
	// no Location (which can hold a token). A listing that moved is a site that changed, to be
	// looked at, not a path to follow while resolving links and logs against the old one.
	return http.ErrUseLastResponse
}

func hostOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	return u.Host
}

// ---------------------------------------------------------------------------------------------
// One run at a time
// ---------------------------------------------------------------------------------------------

const lockFile = ".contest-download.lock"

// lockRun takes the run lock beside the logs, without waiting: the weekly timer and a run by hand
// hold the same one, so a second is refused rather than fetching the same logs twice.
func lockRun(dest string) (func(), error) {
	f, err := common.OpenLock(filepath.Join(dest, lockFile))
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("another contest-download run holds %s", filepath.Join(dest, lockFile))
	}
	return func() { f.Close() }, nil
}

// ---------------------------------------------------------------------------------------------
// Arrival records
// ---------------------------------------------------------------------------------------------

// arrivalFile, in each folder, has one line per log: what arrived, when, from where, and its
// SHA-256, so a later change on disk can be told from the site's.
const arrivalFile = "fetched.tsv"

const arrivalHeader = "file\tbytes\tsha256\tfetched_at\turl\tnote\n"

type arrival struct {
	File      string
	Bytes     int64
	SHA256    string
	FetchedAt time.Time // zero: not recorded at arrival
	URL       string
	Note      string
}

func (a arrival) line() string {
	at := ""
	if !a.FetchedAt.IsZero() {
		at = a.FetchedAt.UTC().Format(time.RFC3339)
	}
	clean := func(s string) string { return strings.NewReplacer("\t", " ", "\n", " ", "\r", " ").Replace(s) }
	return strings.Join([]string{clean(a.File), strconv.FormatInt(a.Bytes, 10), a.SHA256, at, clean(a.URL), clean(a.Note)}, "\t") + "\n"
}

// recordArrival appends a's line to dir's fetched.tsv (the header first, for a new file) and syncs it.
func recordArrival(dir string, a arrival) error {
	path := filepath.Join(dir, arrivalFile)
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
		// Group-writable whatever this account's umask: the weekly run (ionis-ingest) and a run by
		// hand both append here.
		if err = f.Chmod(0o664); err == nil {
			_, err = f.WriteString(arrivalHeader)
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

// recorded returns the files dir's fetched.tsv already has a line for.
func recorded(dir string) (map[string]bool, error) {
	b, err := os.ReadFile(filepath.Join(dir, arrivalFile))
	if errors.Is(err, os.ErrNotExist) {
		return map[string]bool{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	lines := strings.Split(string(b), "\n")
	for i, ln := range lines[:len(lines)-1] { // the last is unterminated, or empty
		if name, ok := arrivalName(ln); i > 0 && ok {
			out[name] = true
		}
	}
	return out, nil
}

// notServedFile, in a folder, names the logs its listing names that the site answered 404 for.
const notServedFile = "not-served.txt"

// notServedNames returns the folder's known 404s, or none (and forgets them) when its listing was
// read again this run.
func notServedNames(dir string, listingRead bool) (map[string]bool, error) {
	p := filepath.Join(dir, notServedFile)
	if listingRead {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		return map[string]bool{}, nil
	}
	b, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]bool{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, ln := range strings.Split(string(b), "\n") {
		if ln != "" {
			out[ln] = true
		}
	}
	return out, nil
}

func noteNotServed(dir, name string) error {
	f, err := os.OpenFile(filepath.Join(dir, notServedFile), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o664)
	if err != nil {
		return err
	}
	// Group-writable whatever the umask, as fetched.tsv is: both accounts append here.
	if fi, serr := f.Stat(); serr == nil && fi.Size() == 0 {
		err = f.Chmod(0o664)
	}
	if err == nil {
		_, err = f.WriteString(name + "\n")
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// arrivalName is a fetched.tsv line's file name, if the line is whole: six fields and a
// 64-hex-digit hash. A fragment left by an interrupted write is not a record.
func arrivalName(ln string) (string, bool) {
	f := strings.Split(ln, "\t")
	if len(f) != 6 || f[0] == "" || len(f[2]) != 64 || strings.Trim(f[2], "0123456789abcdef") != "" {
		return "", false
	}
	return f[0], true
}

// recordHeld writes a line, without a fetch time, for every log in dir that has none: logs fetched
// before arrivals were recorded (#78:A). The hash is today's, and the note says so.
func recordHeld(dir string, today time.Time) (int, error) {
	have, err := recorded(dir)
	if err != nil {
		return 0, err
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, e := range ents {
		if !isLog(e.Name()) || have[e.Name()] {
			continue
		}
		// A regular file, or a link to one, as the loader takes it.
		if fi, err := os.Stat(filepath.Join(dir, e.Name())); err != nil || !fi.Mode().IsRegular() {
			continue
		}
		sum, size, err := hashFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return n, err
		}
		if err := recordArrival(dir, arrival{File: e.Name(), Bytes: size, SHA256: sum,
			Note: "recorded " + today.UTC().Format(time.DateOnly) + ", not at arrival (#78:A)"}); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// isLog is the same test contest-ingest and its reconciliation use: a .log of any case, not
// download.log.
func isLog(name string) bool {
	return strings.HasSuffix(strings.ToLower(name), ".log") && !strings.EqualFold(name, "download.log")
}

func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

// errNotServed is a log the listing names but the site answers 404 for: the site's state, reported,
// not a failure of the run.
var errNotServed = errors.New("listed but not served (404)")

// fetchLog downloads url to destPath, which must not exist, and records its arrival. The body goes
// to a temporary file in the same folder, synced, and is published by a link, which never replaces.
func fetchLog(ctx context.Context, client *http.Client, rawURL, destPath string, now func() time.Time) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", rawURL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", userAgent)
	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("HTTP GET: %w", err)
	}
	defer resp.Body.Close()
	if w := askedToWait(resp, now()); w != nil {
		return 0, w
	}
	if resp.StatusCode == http.StatusNotFound {
		return 0, errNotServed
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("HTTP %d: %s", resp.StatusCode, resp.Status)
	}
	dir := filepath.Dir(destPath)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(destPath)+"-*.tmp")
	if err != nil {
		return 0, err
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	n, werr := io.Copy(io.MultiWriter(tmp, h), resp.Body)
	at := now()
	if werr == nil {
		werr = tmp.Sync()
	}
	if err := tmp.Close(); werr == nil {
		werr = err
	}
	if werr == nil {
		werr = os.Chmod(tmp.Name(), 0o644)
	}
	if werr != nil {
		return 0, werr
	}
	// The arrival line is written before the log appears, so a loader can never see a log that
	// has no line. If publishing then fails, the line stays and names a log not on disk; the next
	// run fetches it again and adds a second line, and the later one is the log that arrived.
	if _, err := os.Lstat(destPath); err == nil {
		return 0, fmt.Errorf("%s: already on disk, not replaced", destPath)
	}
	if err := recordArrival(dir, arrival{File: filepath.Base(destPath), Bytes: n,
		SHA256: hex.EncodeToString(h.Sum(nil)), FetchedAt: at, URL: rawURL}); err != nil {
		return 0, fmt.Errorf("recording arrival (log not kept): %w", err)
	}
	if err := os.Link(tmp.Name(), destPath); err != nil {
		return 0, err
	}
	return n, nil
}
