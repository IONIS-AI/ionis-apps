// wspr-live-download — fetch WSPR spots from wspr.live into dated files on disk.
//
// The DOWNLOAD half of the standard IONIS download-then-ingest pair. Writes
// /mnt/wspr-data/live/YYYY/MM/DD.jsonl.gz; wspr-live-ingest loads those files and owns
// the wspr.ingest_log watermark. Same shape as pskr-collector -> pskr-ingest.
//
// WHY THE SPLIT MATTERS HERE, beyond convention. The first version of this fused the
// download and the insert, and re-queried a 3-day window from wspr.live EVERY night:
// ~17.6M rows pulled to insert 2. That is a standing load on a volunteer-run service
// with essentially no return. Writing to disk first makes a fetched day permanent — a
// day already on disk is never requested again — so steady-state cost drops to the
// settle window only, and a re-run after a ClickHouse problem costs wspr.live nothing
// at all because the files are already here.
//
// It also restores the local archive. The wsprnet CSVs were re-ingestable; an API is
// not. Without this, ClickHouse became the ONLY copy of every WSPR spot after 2025-01.
//
// BEING A GOOD CITIZEN of wspr.live (and wsprdaemon, same schema):
//   - One request at a time. No parallelism, ever.
//   - A day already on disk is skipped outright, so historical days are fetched once
//     in their lifetime.
//   - Only days inside -settle-days are re-fetched, because WSPR spots keep arriving
//     for minutes after a decode and a day is not final when it ends.
//   - Some arrive days later (about 0.2% of a day's spots after 3 days, measured
//     2026-12-13), so each scheduled run also asks for the count of every day in the
//     -verify-days before the settle window, in one grouped query, and re-fetches only a
//     day the server now holds more of than its file.
//   - A re-fetched day replaces the live file only after the copy it held is hard-linked into
//     history/YYYY/MM/ with a .meta.json (keep.go): a raw file is never overwritten.
//   - -delay between requests, -max-days to bound any single run.
//   - Identifying User-Agent, so the operators can see who we are and contact us.
//   - A day is asked for in -chunk-hours pieces, so no single query runs into the
//     server's 15 s execution limit (see fetchPiece).
//   - Backoff on failure, never sooner than -delay; a 429 or 503 with Retry-After waits
//     as long as asked, clamped to [1 min, 1 h].
//
// Build: CGO_ENABLED=0 go build -o build/bin/wspr-live-download ./cmd/wspr-live-download
package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/receipt"
)

var Version = "dev"

const (
	defaultEndpoint = "https://db1.wspr.live"
	userAgent       = "ionis-wspr-live-download/1.0 (+https://github.com/IONIS-AI/ionis-apps; KI7MT sovereign AI lab)"
)

// dayPath is the on-disk location for one UTC day.
func dayPath(root string, d time.Time) string {
	return filepath.Join(root, d.Format("2006"), d.Format("01"), d.Format("02")+".jsonl.gz")
}

// A day is asked for in pieces of -chunk-hours. wspr.live stops any query at 15 s of
// execution, and by late 2026 a whole day is ~7.5M rows and growing, which is enough to
// reach it. Four 6-hour pieces keep each answer well inside the limit for years.
//
// WHY A 200 IS NOT ENOUGH. ClickHouse sends the status and starts streaming rows before it
// knows whether the query will finish. When the limit hits mid-stream it cannot take the
// 200 back, so it writes "__exception__ ... Code: 159 TIMEOUT_EXCEEDED" into the body and
// stops. Checking the status and the gzip passes that. Until this check, five truncated
// days were saved as complete, and every later run skipped them as final. So:
//   - each piece's rows are counted on the server first (countPiece), and fewer rows than
//     that count fails the piece, whatever form the cut took;
//   - every line is read as a JSON row and checked to be timed inside the piece;
//   - only a day whose every piece passed is published.

const (
	// The fleet's Retry-After clamp: never sooner than a minute, never longer than an hour.
	minRetryAfter = time.Minute
	maxRetryAfter = time.Hour
	attempts      = 3
	// A window that ended this long ago no longer gains rows: its count must match exactly.
	settledAfter = time.Hour
	// A retry waits at least this, times the attempt squared, even with -delay 0.
	minBackoff = 10 * time.Second
)

// restError is a failed piece together with how long to wait before asking again.
type restError struct {
	err  error
	rest time.Duration
}

func (e *restError) Error() string { return e.err.Error() }
func (e *restError) Unwrap() error { return e.err }

// retryAfter reads a Retry-After value, seconds or an HTTP date, clamped to [1 min, 1 h].
func retryAfter(raw string, now time.Time) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	var wait time.Duration
	if allDigits(raw) {
		// Capped before the multiply: a huge value would overflow time.Duration and read as
		// a short wait. Too many digits to parse at all is the longest wait, not none.
		secs, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || secs > int64(maxRetryAfter/time.Second) {
			return maxRetryAfter, true
		}
		wait = time.Duration(secs) * time.Second
	} else if when, err := http.ParseTime(raw); err == nil {
		wait = when.Sub(now)
	} else {
		return 0, false
	}
	return min(max(wait, minRetryAfter), maxRetryAfter), true
}

func allDigits(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return s != ""
}

// rowTime is the one field read back from each row: enough to prove the line is a whole
// JSON object and that the row belongs to the piece that was asked for.
type rowTime struct {
	T string `json:"t"`
}

// fetchPiece asks for [from, to) and writes the answer's rows to w. It returns the rows
// written. Every line must be a JSON object timed inside [from, to); the first that is not
// fails the piece. The caller discards whatever was written on failure.
func fetchPiece(ctx context.Context, client *http.Client, endpoint string, from, to time.Time, w io.Writer) (int64, error) {
	q := fmt.Sprintf(`SELECT id, toString(time) AS t, rx_sign, rx_loc, snr, frequency,
	                         tx_sign, tx_loc, power, drift, distance, azimuth, version, code
	                  FROM wspr.rx
	                  WHERE time >= '%s' AND time < '%s'
	                  ORDER BY id
	                  FORMAT JSONEachRow`,
		from.Format(time.DateTime), to.Format(time.DateTime))

	resp, err := query(ctx, client, endpoint, q)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	lo, hi := from.Format(time.DateTime), to.Format(time.DateTime)
	r := bufio.NewReaderSize(resp.Body, 64<<10)
	var rows int64
	for {
		line, readErr := r.ReadSlice('\n')
		if readErr == bufio.ErrBufferFull {
			return rows, fmt.Errorf("row %d: a line over %d KiB is not a row", rows+1, 64)
		}
		if len(line) > 0 {
			body := bytes.TrimRight(line, "\r\n")
			if len(body) > 0 {
				var rt rowTime
				if body[0] != '{' || json.Unmarshal(body, &rt) != nil {
					return rows, fmt.Errorf("row %d is not a JSON row (the server stopped mid-answer?): %.120q", rows+1, body)
				}
				// The same text form the query produced; DateTime strings order as times do.
				if rt.T < lo || rt.T >= hi {
					return rows, fmt.Errorf("row %d is timed %q, outside [%s, %s)", rows+1, rt.T, lo, hi)
				}
				if _, err := w.Write(body); err != nil {
					return rows, localError{err}
				}
				if _, err := w.Write([]byte{'\n'}); err != nil {
					return rows, localError{err}
				}
				rows++
			}
		}
		if readErr == io.EOF {
			return rows, nil
		}
		if readErr != nil {
			return rows, fmt.Errorf("reading the answer: %w", readErr)
		}
	}
}

// query sends one request and returns the response for a 200 without an exception header;
// the caller closes its body. Anything else is an error, a 429/503 with Retry-After a
// *restError carrying the wait.
func query(ctx context.Context, client *http.Client, endpoint, q string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", endpoint+"/?query="+url.QueryEscape(q), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", userAgent)

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		// A wait is returned from the headers alone, before any body is read, so it is
		// kept even if the body never arrives.
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			if d, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
				resp.Body.Close()
				return nil, &restError{err: fmt.Errorf("HTTP %d, Retry-After %q", resp.StatusCode, resp.Header.Get("Retry-After")), rest: d}
			}
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if code := resp.Header.Get("X-ClickHouse-Exception-Code"); code != "" {
		resp.Body.Close()
		return nil, fmt.Errorf("ClickHouse exception %s", code)
	}

	return resp, nil
}

// countPiece asks how many rows [from, to) holds. It is asked BEFORE the rows, so a
// window still filling (today, late uploads) can only have grown by the time the rows
// come: fewer rows than this count means the answer was cut short, whatever form the cut
// took. It is one small request, paced like the others.
func countPiece(ctx context.Context, client *http.Client, endpoint string, from, to time.Time) (int64, error) {
	q := fmt.Sprintf(`SELECT count() FROM wspr.rx WHERE time >= '%s' AND time < '%s' FORMAT TSV`,
		from.Format(time.DateTime), to.Format(time.DateTime))
	resp, err := query(ctx, client, endpoint, q)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	if err != nil {
		return 0, fmt.Errorf("reading the count: %w", err)
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(body)), 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("the count is not a number: %.60q", body)
	}
	return n, nil
}

// countDays asks how many rows each UTC day in [from, to) holds, in one grouped query.
// A day with no rows is absent from the answer.
func countDays(ctx context.Context, client *http.Client, endpoint string, from, to time.Time) (map[string]int64, error) {
	q := fmt.Sprintf(`SELECT toDate(time) AS d, count() FROM wspr.rx WHERE time >= '%s' AND time < '%s' GROUP BY d ORDER BY d FORMAT TSV`,
		from.Format(time.DateTime), to.Format(time.DateTime))
	resp, err := query(ctx, client, endpoint, q)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	const most = 64 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, most+1))
	if err != nil {
		return nil, fmt.Errorf("reading the day counts: %w", err)
	}
	if len(body) > most {
		return nil, fmt.Errorf("the day counts are longer than %d bytes: not read as a part", most)
	}
	counts := map[string]int64{}
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		if line == "" {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 2 {
			return nil, fmt.Errorf("a day count is not a date and a number: %.60q", line)
		}
		d, derr := time.Parse(time.DateOnly, f[0])
		n, nerr := strconv.ParseInt(f[1], 10, 64)
		if derr != nil || nerr != nil || n < 0 || d.Before(from) || !d.Before(to) {
			return nil, fmt.Errorf("a day count is not a date in the window and a number: %.60q", line)
		}
		counts[f[0]] = n
	}
	return counts, nil
}

// fileRows counts the rows (non-empty lines) of a day file. Compressed data cut short or
// corrupt is a damagedError, with the rows counted before it.
func fileRows(ctx context.Context, path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	gz, err := gzip.NewReader(bufio.NewReaderSize(f, 1<<20))
	if err != nil {
		if gzipDamage(err) {
			return 0, damagedError{err}
		}
		return 0, err
	}
	defer gz.Close()
	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<22)
	var n int64
	for sc.Scan() {
		if len(sc.Bytes()) > 0 {
			n++
		}
		if n%(1<<16) == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
	}
	if err := sc.Err(); err != nil {
		if gzipDamage(err) {
			return n, damagedError{err} // the rows before the damage: what a re-fetch must hold
		}
		return 0, err
	}
	return n, nil
}

// grown returns the days in [from, to) that the server now holds more rows of than their
// file on disk: spots that arrived after the day was fetched. One request, paced like the
// others. A day the server holds fewer rows of is reported and left alone; a day not on
// disk is not this check's business, and one that cannot be read is reported and skipped,
// so it never stops the night's download. Each day comes with the rows its file holds,
// which a re-fetch must not fall below. At most limit days are returned (0 = all), the
// furthest behind first (server rows minus file rows; ties, the oldest), so a day the
// source caught up on late (wspr.live missing 3.2M of 12-10's spots when it was fetched)
// is not queued behind days missing a few late uploads, and late spots trickling into
// many days cannot turn one night into a month's re-fetch.
func (f *fetcher) grown(ctx context.Context, root string, from, to time.Time, limit int) ([]grownDay, error) {
	var onDisk []time.Time
	for d := from; d.Before(to); d = d.AddDate(0, 0, 1) {
		if fi, err := os.Lstat(dayPath(root, d)); err == nil && fi.Mode().IsRegular() {
			onDisk = append(onDisk, d) // only a plain file: a FIFO would block the open
		}
	}
	if len(onDisk) == 0 {
		return nil, nil // nothing to compare: no request
	}
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	f.requested = true
	counts, err := countDays(ctx, f.client, f.endpoint, from, to)
	if err != nil {
		var re *restError
		if errors.As(err, &re) {
			f.notBefore = time.Now().Add(re.rest)
			if serr := f.saveNotBefore(); serr != nil {
				return nil, localError{fmt.Errorf("keeping the Retry-After: %w", serr)}
			}
		}
		return nil, err
	}
	var all []grownDay
	for _, d := range onDisk {
		path := dayPath(root, d)
		have, err := fileRows(ctx, path)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var de damagedError
		if errors.As(err, &de) {
			// A damaged file is what a re-fetch is for: compared on the rows it can be read to.
			log.Printf("[%s] %s is damaged (%v): %d rows readable", d.Format(time.DateOnly), path, err, have)
		} else if err != nil {
			log.Printf("[%s] cannot count the rows of %s (%v): not verified", d.Format(time.DateOnly), path, err)
			continue
		}
		server := counts[d.Format(time.DateOnly)]
		switch {
		case server > have:
			log.Printf("[%s] the server holds %d rows, the file %d: %d arrived since it was fetched — re-fetching",
				d.Format(time.DateOnly), server, have, server-have)
			all = append(all, grownDay{Day: d, Have: have, Server: server})
		case server < have:
			log.Printf("[%s] the server holds %d rows, fewer than the file's %d: kept as it is", d.Format(time.DateOnly), server, have)
		}
	}
	sort.SliceStable(all, func(i, j int) bool { // onDisk is oldest first, so ties keep that order
		return all[i].Server-all[i].Have > all[j].Server-all[j].Have
	})
	if limit > 0 && len(all) > limit {
		log.Printf("%d days have grown; re-fetching the %d furthest behind tonight, the rest on later nights", len(all), limit)
		all = all[:limit]
	}
	return all, nil
}

// lostIDs counts the spot ids in the published day file at old that none of the pieces
// hold. Ids are compared as sorted lists, not a map: a day is millions of spots.
//
// A file on disk that is damaged (rows that are not spots, as when a server exception was
// written into it before the fetch checked for one, or a truncated gzip) is not a reason to
// keep it: every id that can be read is compared, and damage says what was wrong. Without
// this a damaged day was asked for again every night and never replaced (2026-12-10, cut
// at row 4,316,995 by a ClickHouse timeout). A piece that cannot be read is still an error.
func lostIDs(ctx context.Context, old string, pieces []string) (lost int, damage error, err error) {
	var have []uint64
	if err := readIDs(ctx, old, true, true, func(id uint64) { have = append(have, id) }); err != nil {
		var de damagedError
		if !errors.As(err, &de) {
			return 0, nil, err
		}
		damage = err
	}
	var got []uint64
	for _, p := range pieces {
		if err := eachID(ctx, p, false, func(id uint64) { got = append(got, id) }); err != nil {
			return 0, nil, err
		}
	}
	slices.Sort(have)
	slices.Sort(got)
	j := 0
	for _, id := range have {
		for j < len(got) && got[j] < id {
			j++
		}
		if j == len(got) || got[j] != id {
			lost++
		}
	}
	return lost, damage, nil
}

// damagedError is a file that opened but could not be read to its end: a row that is not
// a spot, or compressed data cut short. A fault in the file, not in this machine.
type damagedError struct{ err error }

func (e damagedError) Error() string { return e.err.Error() }
func (e damagedError) Unwrap() error { return e.err }

// eachID calls fn with the id of every row of a day file (gzipped) or piece (plain).
func eachID(ctx context.Context, path string, gzipped bool, fn func(uint64)) error {
	return readIDs(ctx, path, gzipped, false, fn)
}

// readIDs is eachID; with skipBad a row that is not a spot is passed over, not the end of the
// read, and the first one is returned as damage once every readable row has been read. Only the
// file on disk is read so: a row of this run's own answer that is not a spot fails the day.
func readIDs(ctx context.Context, path string, gzipped, skipBad bool, fn func(uint64)) error {
	f, err := os.Open(path)
	if err != nil {
		return localError{err}
	}
	defer f.Close()
	var r io.Reader = bufio.NewReaderSize(f, 1<<20)
	if gzipped {
		gz, err := gzip.NewReader(r)
		if err != nil {
			return damagedError{fmt.Errorf("%s: %w", path, err)}
		}
		defer gz.Close()
		r = gz
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<22)
	n, bad := 0, 0
	var first error
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var row struct {
			ID json.Number `json:"id"` // ClickHouse may quote a 64-bit integer
		}
		// A row without a readable id fails this day only (the file is kept), never the run.
		var rowErr error
		if err := json.Unmarshal(line, &row); err != nil {
			rowErr = fmt.Errorf("%s row %d: %w", path, n+1, err)
		} else if id, err := strconv.ParseUint(row.ID.String(), 10, 64); err != nil {
			rowErr = fmt.Errorf("%s row %d: id %q: %w", path, n+1, row.ID, err)
		} else {
			fn(id)
		}
		if rowErr != nil {
			if !skipBad {
				return damagedError{rowErr}
			}
			if bad++; first == nil {
				first = rowErr
			}
		}
		if n++; n%(1<<16) == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if err := sc.Err(); err != nil {
		if gzipDamage(err) {
			return damagedError{fmt.Errorf("%s: %w", path, err)}
		}
		return fmt.Errorf("%s: %w", path, err)
	}
	if first != nil {
		return damagedError{fmt.Errorf("%w (%d rows that are not spots)", first, bad)}
	}
	return nil
}

// gzipDamage is compressed data that is cut short or corrupt: a fault in the file.
func gzipDamage(err error) bool {
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, gzip.ErrChecksum) || errors.Is(err, gzip.ErrHeader)
}

// grownDay is a day the server holds more rows of than its file, and the rows the file holds.
type grownDay struct {
	Day    time.Time
	Have   int64 // rows in the file on disk
	Server int64 // rows the server counts for the day
}

// localError is a failure on this machine (disk, permissions), which no retry of the
// request can fix.
type localError struct{ err error }

func (e localError) Error() string { return "on this machine: " + e.err.Error() }
func (e localError) Unwrap() error { return e.err }

// sleepCtx waits d, or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// fetcher holds what every request shares: the endpoint, the pace and the piece size.
type fetcher struct {
	client     *http.Client
	endpoint   string
	delay      time.Duration
	chunkHours int
	minBackoff time.Duration // retry floor, independent of delay (minBackoff in production)
	requested  bool          // a request has been sent this run, so the next one waits -delay
	notBefore  time.Time     // a Retry-After the server sent: no request of any day before it
	statePath  string        // where notBefore is kept between runs ("" = not kept)
}

const (
	lockName      = ".wspr-live-download.lock"
	notBeforeName = ".wspr-live-download.not-before"
)

// The not-before file holds "<endpoint host> <RFC 3339 time>" (the host only: never a
// path, and never credentials a URL might carry), so a rerun straight after a
// Retry-After still waits it out. A time for another endpoint, in the past, or further off
// than the clamp allows is ignored.
// A missing file is no wait; one that exists but cannot be read is an error, because
// ignoring it could mean asking during a wait the server set.
func (f *fetcher) loadNotBefore() error {
	if f.statePath == "" {
		return nil
	}
	// Never follows a link, never blocks on a FIFO, and reads only a regular file, a line long.
	sf, err := os.OpenFile(f.statePath, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer sf.Close()
	if st, err := sf.Stat(); err != nil || !st.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", f.statePath)
	}
	data, err := io.ReadAll(io.LimitReader(sf, 256))
	if err != nil {
		return err
	}
	ep, when, ok := strings.Cut(strings.TrimSpace(string(data)), " ")
	if !ok || ep != endpointHost(f.endpoint) {
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, when)
	if err != nil || time.Until(t) > maxRetryAfter {
		return nil
	}
	if t.After(f.notBefore) {
		f.notBefore = t
	}
	return nil
}

// endpointHost is the key a wait is kept under: the endpoint's host, the same for lookup
// and storage.
func endpointHost(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" {
		return "endpoint"
	}
	// One spelling per server: case-folded, and the scheme's default port dropped.
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if port == "" || (port == "443" && u.Scheme == "https") || (port == "80" && u.Scheme == "http") {
		return host
	}
	return host + ":" + port
}

// notBeforePath is one file per endpoint host, so one endpoint's wait never replaces
// another's.
func notBeforePath(root, endpoint string) string {
	safe := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '-' {
			return r
		}
		return '_'
	}, endpointHost(endpoint))
	return filepath.Join(root, notBeforeName+"."+safe)
}

// saveNotBefore keeps notBefore on disk (temporary file, then rename).
func (f *fetcher) saveNotBefore() error {
	if f.statePath == "" {
		return nil
	}
	tf, err := createStaging(filepath.Dir(f.statePath), filepath.Base(f.statePath)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := tf.Name()
	_, werr := fmt.Fprintf(tf, "%s %s\n", endpointHost(f.endpoint), f.notBefore.UTC().Format(time.RFC3339Nano))
	cerr := tf.Close()
	if werr != nil || cerr != nil {
		os.Remove(tmp)
		return errors.Join(werr, cerr)
	}
	if err := os.Rename(tmp, f.statePath); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// staging matches what a run stages beside a day (DD.jsonl.gz.partial-N, .piece-N), and
// the bare .partial earlier versions used.
var staging = regexp.MustCompile(`^[0-9]{2}\.jsonl\.gz\.(partial|piece)(-[0-9]+)?$`)

// reclaim removes staging files a killed run left behind, at this archive's own
// YYYY/MM/ depth only, so a nested archive with its own lock is never touched. Called
// under the lock, so no other run on this archive is using them.
func reclaim(root string) {
	digits := regexp.MustCompile(`^[0-9]+$`)
	// Real directories only, named from the literal root (no pattern matching on it), so
	// clean-up never follows a link or reaches a neighbouring archive.
	subdirs := func(dir string, n int) []string {
		ents, _ := os.ReadDir(dir)
		var out []string
		for _, e := range ents {
			if e.Type().IsDir() && len(e.Name()) == n && digits.MatchString(e.Name()) {
				out = append(out, filepath.Join(dir, e.Name()))
			}
		}
		return out
	}
	for _, y := range subdirs(root, 4) {
		for _, m := range subdirs(y, 2) {
			ents, _ := os.ReadDir(m)
			for _, e := range ents {
				if !e.Type().IsRegular() || !staging.MatchString(e.Name()) {
					continue
				}
				p := filepath.Join(m, e.Name())
				if os.Remove(p) == nil {
					log.Printf("  removed %s, left by an interrupted run", p)
				}
			}
		}
	}
}

// wait spaces requests: -delay after the previous one, and never before a Retry-After has
// passed, whichever piece or day the request is for.
func (f *fetcher) wait(ctx context.Context) error {
	var d time.Duration
	if f.requested {
		d = f.delay
	}
	if until := time.Until(f.notBefore); until > d {
		d = until
	}
	return sleepCtx(ctx, d)
}

// fetchDay writes one UTC day to a .jsonl.gz, asked for in pieces of chunkHours. Each
// piece goes to a plain temporary file first, so a failed piece is retried without
// touching the others; the day is compressed into a .partial and renamed into place only
// once every piece has passed — so neither a killed process nor a server that stopped
// mid-answer can leave a file that ingest would read as complete.
//
// atLeast is the rows the day's file on disk already holds when it is re-fetched because
// the server's count grew: an answer with fewer is refused before it can replace the file
// (the server can drop rows between the count and the fetch). 0 for a new or settling day.
func (f *fetcher) fetchDay(ctx context.Context, root string, d time.Time, atLeast int64) (int64, int64, error) {
	out := dayPath(root, d)
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return 0, 0, localError{err}
	}
	dir, base := filepath.Dir(out), filepath.Base(out)
	var pieces []string
	defer func() {
		for _, p := range pieces {
			os.Remove(p)
		}
	}()

	var rows int64
	for h := 0; h < 24; h += f.chunkHours {
		from := d.Add(time.Duration(h) * time.Hour)
		to := from.Add(time.Duration(f.chunkHours) * time.Hour)
		var piece string
		var n int64
		var err error
		for attempt := 1; attempt <= attempts; attempt++ {
			if err := f.wait(ctx); err != nil {
				return 0, 0, err
			}
			f.requested = true
			var count int64
			counted := time.Now()
			count, err = countPiece(ctx, f.client, f.endpoint, from, to)
			var started time.Time
			if err == nil {
				if err = f.wait(ctx); err != nil {
					return 0, 0, err
				}
				started = time.Now()
				piece, n, err = f.onePiece(ctx, from, to, dir, base)
			}
			// A closed window (ended over an hour ago, after the late uploads) must match its
			// count exactly. One still filling may have grown since the count, so there fewer
			// rows than counted is the failure; that day is in the settle window and is asked
			// for again on later nights, when the exact rule applies.
			closed := counted.Sub(to) > settledAfter // settled before the count was asked
			if err == nil && (n < count || (closed && n != count)) {
				os.Remove(piece)
				err = fmt.Errorf("got %d rows; the server counted %d just before: the answer is not the whole window", n, count)
			}
			var re *restError
			if errors.As(err, &re) {
				// Kept on the fetcher, so it holds after the last attempt too, for the next day,
				// and on disk, so it holds for the next run.
				f.notBefore = time.Now().Add(re.rest)
				if serr := f.saveNotBefore(); serr != nil {
					return 0, 0, localError{fmt.Errorf("keeping the Retry-After: %w", serr)}
				}
			}
			if err == nil {
				log.Printf("[%s] %s–%s: %d rows in %.1fs (counted %d first; %d arrived since)", d.Format(time.DateOnly),
					from.Format("15:04"), to.Format("15:04"), n, time.Since(started).Seconds(), count, n-count)
				break
			}
			var le localError
			if errors.As(err, &le) || ctx.Err() != nil || attempt == attempts {
				break
			}
			// Back off, never sooner than the pace; a Retry-After is waited out by f.wait.
			rest := time.Duration(attempt*attempt) * max(f.delay, f.minBackoff)
			if re != nil {
				rest = 0
			}
			log.Printf("[%s] %s–%s attempt %d failed: %v — backing off", d.Format(time.DateOnly),
				from.Format("15:04"), to.Format("15:04"), attempt, err)
			if err := sleepCtx(ctx, rest); err != nil {
				return 0, 0, err
			}
		}
		if err != nil {
			return 0, 0, fmt.Errorf("%s–%s: %w", from.Format("15:04"), to.Format("15:04"), err)
		}
		pieces = append(pieces, piece)
		rows += n
	}

	if rows < atLeast {
		return 0, 0, fmt.Errorf("got %d rows, fewer than the %d the file on disk holds: the file is kept", rows, atLeast)
	}
	var damaged string // why the file on disk could not be read to its end, if it could not
	if atLeast > 0 {
		// More rows is not the same as every row: a spot the server has since dropped would
		// be lost from the archive. The new answer must hold every id the file does.
		lost, damage, err := lostIDs(ctx, out, pieces)
		if err != nil {
			return 0, 0, err
		}
		if lost > 0 {
			return 0, 0, fmt.Errorf("the answer lacks %d spots the file on disk holds: the file is kept", lost)
		}
		if damage != nil {
			log.Printf("[%s] the file on disk is damaged (%v): every spot read before the damage is in the answer, so it is replaced and the damaged copy kept",
				d.Format(time.DateOnly), damage)
			damaged = damage.Error()
		}
	}
	reason := fmt.Sprintf("settle window (or -force): re-fetched while spots may still arrive; replaced by a copy of %d rows", rows)
	if atLeast > 0 {
		reason = fmt.Sprintf("verify: the server's count for the day grew past this copy's %d rows; replaced by a copy of %d rows", atLeast, rows)
	}
	if damaged != "" {
		reason += "; this copy is damaged (" + damaged + "): only the spots before the damage were checked against the answer"
	}
	var at time.Time
	var hashedSize int64
	var sum string
	size, err := assemble(dir, base, out, pieces, func(tmp string) error {
		kept, err := keepEarlier(ctx, root, d, reason)
		if err != nil {
			return err
		}
		if kept != "" {
			log.Printf("[%s] earlier copy kept as %s", d.Format(time.DateOnly), kept)
		}
		// Recorded last, just before the rename: a day in place always has its line (#78:A3).
		at = time.Now()
		if hashedSize, sum, err = common.RecordFileHashed(tmp, out, f.endpoint, at); err != nil {
			return fmt.Errorf("record arrival: %w", err)
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	// The lake's receipt (IONIS-LAKE-0010), once the bytes it names are in place: a failure leaves a
	// day without one, which the lake's sync reports, never a receipt for bytes that were not kept.
	r := receipt.New("wspr.live", map[string]any{"year": d.Year(), "month": int(d.Month()), "day": d.Day()}, at,
		receipt.Origin{URL: common.SafeURL(f.endpoint)}, userAgent,
		receipt.File{Name: filepath.Base(out), Bytes: hashedSize, SHA256: sum, Rows: receipt.Count(rows), RowsBasis: "counted"})
	if _, err := receipt.Write(root, r); err != nil {
		return 0, 0, localError{fmt.Errorf("receipt: %w", err)} // stops the run: every later day would lack one too
	}
	return rows, size, nil
}

// createStaging makes a new file beside the day, exclusively (it never opens an existing
// path or follows a link), readable by the other loader accounts whatever the umask.
func createStaging(dir, pattern string) (*os.File, error) {
	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0o644); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return f, nil
}

// onePiece runs one request into a new staging file and returns its path. On failure the
// file is removed.
func (f *fetcher) onePiece(ctx context.Context, from, to time.Time, dir, base string) (string, int64, error) {
	pf, err := createStaging(dir, base+".piece-*")
	if err != nil {
		return "", 0, localError{err}
	}
	path := pf.Name()
	bw := bufio.NewWriterSize(pf, 1<<20)
	n, err := fetchPiece(ctx, f.client, f.endpoint, from, to, bw)
	flushErr := bw.Flush()
	closeErr := pf.Close()
	if err == nil && flushErr != nil {
		err = localError{flushErr}
	}
	if err == nil && closeErr != nil {
		err = localError{closeErr}
	}
	if err != nil {
		os.Remove(path)
		return "", 0, err
	}
	return path, n, nil
}

// assemble compresses the pieces, in order, into a new staging file and renames it to out.
// keep runs just before the rename, to keep the copy out holds (keepEarlier); if it fails, the
// new copy is not published and out is left as it was. It returns the on-disk size: what `ls`
// shows, not the bytes that went into the compressor.
func assemble(dir, base, out string, pieces []string, keep func(tmp string) error) (int64, error) {
	f, err := createStaging(dir, base+".partial-*")
	if err != nil {
		return 0, localError{err}
	}
	tmp := f.Name()
	gz := gzip.NewWriter(f)
	var copyErr error
	for _, p := range pieces {
		pf, err := os.Open(p)
		if err != nil {
			copyErr = err
			break
		}
		_, err = io.Copy(gz, pf)
		pf.Close()
		if err != nil {
			copyErr = err
			break
		}
	}
	gzErr := gz.Close()
	closeErr := f.Close()
	if copyErr != nil || gzErr != nil || closeErr != nil {
		os.Remove(tmp) // never leave a partial where ingest could find it
		return 0, localError{fmt.Errorf("write %s: copy=%v gzip=%v close=%v", tmp, copyErr, gzErr, closeErr)}
	}
	if err := keep(tmp); err != nil {
		os.Remove(tmp)
		return 0, localError{err}
	}
	// Atomic publish: the file appears complete or not at all.
	if err := os.Rename(tmp, out); err != nil {
		os.Remove(tmp)
		return 0, localError{err}
	}
	fi, err := os.Stat(out)
	if err != nil {
		return 0, localError{err}
	}
	return fi.Size(), nil
}

func main() {
	var (
		root     = flag.String("dest", "", "Destination root, YYYY/MM/DD.jsonl.gz (default: $IONIS_WSPR_LIVE_DIR)")
		endpoint = flag.String("endpoint", defaultEndpoint, "ClickHouse HTTP endpoint (wspr.live or wsprdaemon — same schema)")
		startStr = flag.String("start", "", "Start date YYYY-MM-DD (default: settle window)")
		endStr   = flag.String("end", "", "End date YYYY-MM-DD exclusive (default: today)")
		settle   = flag.Int("settle-days", 3, "Re-fetch days newer than this; older days on disk are never re-requested")
		delay    = flag.Duration("delay", 60*time.Second, "Pause between requests, including between the pieces of one day. Keeps us off wspr.live most of the time; there is no deadline on our side.")
		chunk    = flag.Int("chunk-hours", 6, "Ask for each day in pieces of this many hours (1, 2, 3, 4, 6, 8, 12 or 24); smaller pieces stay inside wspr.live's 15 s query limit")
		maxDays  = flag.Int("max-days", 0, "Stop after N days this run (0 = no limit)")
		timeout  = flag.Duration("timeout", 300*time.Second, "HTTP timeout per request")
		dryRun   = flag.Bool("dry-run", false, "Report what would be fetched, request nothing")
		force    = flag.Bool("force", false, "Re-fetch even days already on disk outside the settle window")
		verifyMx = flag.Int("verify-max", 7, "Re-fetch at most this many grown days a night, furthest behind first (server rows minus file rows; ties, the oldest) (0 = no limit)")
		verify   = flag.Int("verify-days", 90, "Each scheduled run, count the server's rows for this many days before the settle window, in one request, and re-fetch any day that has grown since its file was written (0 = off; not done when -start or -end is given)")
	)
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "wspr-live-download v%s — fetch WSPR spots from wspr.live to disk\n\n", Version)
		fmt.Fprintf(os.Stderr, "Download half of the download-then-ingest pair; wspr-live-ingest loads\n")
		fmt.Fprintf(os.Stderr, "the files and owns the wspr.ingest_log watermark.\n\n")
		fmt.Fprintf(os.Stderr, "A day already on disk and older than -settle-days is NEVER re-requested.\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if v, err := common.ResolvePath(*root, "IONIS_WSPR_LIVE_DIR", "dest", "WSPR live capture directory"); err != nil {
		log.Fatal(err)
	} else {
		*root = v
	}

	if *chunk < 1 || *chunk > 24 || 24%*chunk != 0 {
		log.Fatalf("bad -chunk-hours %d: must divide 24 (1, 2, 3, 4, 6, 8, 12 or 24)", *chunk)
	}

	log.Printf("wspr-live-download v%s", Version)
	log.Printf("  endpoint: %s", *endpoint)
	log.Printf("  dest:     %s", *root)
	log.Printf("  pieces:   %d h, %s apart", *chunk, *delay)

	end := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, 1) // include today
	if *endStr != "" {
		t, err := time.Parse("2006-01-02", *endStr)
		if err != nil {
			log.Fatalf("bad -end: %v", err)
		}
		end = t
	}
	start := end.AddDate(0, 0, -(*settle))
	if *startStr != "" {
		t, err := time.Parse("2006-01-02", *startStr)
		if err != nil {
			log.Fatalf("bad -start: %v", err)
		}
		start = t
	}

	// Days at or after this are still settling: WSPR receivers upload a minute or two
	// after each decode, so a day is not final the moment it ends. Re-fetch these;
	// everything older is immutable once on disk.
	settleFrom := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -(*settle))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	f := &fetcher{client: common.HTTPSClient(*timeout), endpoint: *endpoint, delay: *delay, chunkHours: *chunk, minBackoff: minBackoff}
	if !*dryRun {
		// One run per destination. Two runs on the same root would share the staging files
		// of a day (and double the requests to wspr.live); the second refuses instead. The
		// lock is opened read-only (common.OpenLock), so one made by an operator's run does
		// not lock the service account out.
		if err := os.MkdirAll(*root, 0o755); err != nil {
			log.Fatal(err)
		}
		lockFile, err := common.OpenLock(filepath.Join(*root, lockName))
		if err != nil {
			log.Fatal(err)
		}
		defer lockFile.Close()
		if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			log.Fatalf("another wspr-live-download is running on %s: %v", *root, err)
		}
		reclaim(*root)
		f.statePath = notBeforePath(*root, *endpoint)
		if err := f.loadNotBefore(); err != nil {
			log.Fatalf("cannot read the wait %s asked for (%v): not sending", *endpoint, err)
		}
		if until := time.Until(f.notBefore); until > 0 {
			log.Printf("  %s asked us to wait: first request in %s", *endpoint, until.Round(time.Second))
		}
	}

	var fetched, skipped, failed, total int64
	// run fetches the days in order; it returns false when the run must stop (a signal, a
	// failure on this machine, or -max-days reached). grown holds, for a day re-fetched
	// because the server's count grew, the rows its file holds now.
	grown := map[time.Time]int64{}
	run := func(days []time.Time) bool {
		for _, d := range days {
			if ctx.Err() != nil {
				log.Printf("interrupted — re-run to continue; completed days are already on disk")
				return false
			}
			if *maxDays > 0 && int(fetched) >= *maxDays {
				log.Printf("reached -max-days=%d; remaining days left for the next run", *maxDays)
				return false
			}

			path := dayPath(*root, d)
			_, statErr := os.Stat(path)
			onDisk := statErr == nil
			settling := !d.Before(settleFrom)

			// The politeness rule: a complete day already on disk is final. Only the settle
			// window, and a day the server's count shows has grown, are asked about again.
			atLeast, isGrown := grown[d]
			if onDisk && !settling && !*force && !isGrown {
				skipped++
				continue
			}
			if *dryRun {
				reason := "missing"
				if onDisk {
					reason = "settling — would refresh"
				}
				log.Printf("[%s] would fetch (%s)", d.Format("2006-01-02"), reason)
				fetched++
				continue
			}

			rows, n, err := f.fetchDay(ctx, *root, d, atLeast)
			if err != nil {
				if ctx.Err() != nil {
					log.Printf("interrupted — re-run to continue; completed days are already on disk")
					return false
				}
				log.Printf("[%s] FAILED: %v", d.Format("2006-01-02"), err)
				failed++
				var le localError
				if errors.As(err, &le) {
					log.Printf("stopping: a failure on this machine will not clear by asking again")
					return false
				}
				continue
			}

			fetched++
			total += n
			log.Printf("[%s] %s: %d rows (%.1f MB)", d.Format("2006-01-02"), filepath.Base(path), rows, float64(n)/1024/1024)
		}
		return true
	}

	// The regular window first, so current data never waits on the check of older days.
	var days []time.Time
	for d := start; d.Before(end); d = d.AddDate(0, 0, 1) {
		days = append(days, d)
	}
	more := run(days)

	// Then the days before the window: one grouped count, and a re-fetch of any day that
	// has grown since its file was written.
	switch {
	case *verify <= 0 || !more || (*maxDays > 0 && int(fetched) >= *maxDays):
	case *startStr != "" || *endStr != "":
		log.Printf("verify: not done (a -start/-end range run)")
	case *dryRun:
		log.Printf("verify: not done (dry run: no requests)")
	default:
		from := start.AddDate(0, 0, -*verify)
		g, err := f.grown(ctx, *root, from, start, *verifyMx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("checking %s..%s against the server's day counts FAILED: %v", from.Format(time.DateOnly),
					start.AddDate(0, 0, -1).Format(time.DateOnly), err)
				failed++
			}
			break
		}
		days = days[:0]
		for _, gd := range g {
			grown[gd.Day] = gd.Have
			days = append(days, gd.Day)
		}
		run(days)
	}

	log.Printf("---------------------------------------------------------")
	log.Printf("Fetched: %d   Skipped (already final): %d   Failed: %d   %.1f MB",
		fetched, skipped, failed, float64(total)/1024/1024)
	if *dryRun {
		log.Printf("DRY RUN — no requests were made to %s", *endpoint)
	}
	// Stopped by a signal: whatever day was in progress was not published, and later days
	// were not asked for, so this is not a success.
	if failed > 0 || ctx.Err() != nil {
		os.Exit(1)
	}
}
