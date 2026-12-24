// wsprdaemon-download fetches WsprDaemon's spots and noise, one UTC day of one table per request,
// into the files wsprdaemon-ingest loads:
//
//	<dest>/spots/YYYY-MM-DD.parquet   wsprdaemon.spots, every column as served (SELECT *)
//	<dest>/noise/YYYY-MM-DD.parquet   wsprdaemon.noise, the same
//
// <dest> defaults to $IONIS_WSPR_DATA_DIR/wsprdaemon. Beside each file, YYYY-MM-DD.parquet.fetch.json
// records which server answered, when, the query, the byte count, the SHA-256 and the row count
// from the file's footer. The Parquet file is kept exactly as served.
//
// THE SERVER'S COUNT. Before each download the same server is asked for the day's count() (one more
// paced request). A file with fewer rows than that is not the whole day and is not kept; one with
// more holds spots that reached WsprDaemon between the two requests, and is kept. The record holds
// both (server_rows, counted_at). -verify compares the days already fetched with the servers' day
// counts, one request per table per month, and only reports (verify.go).
//
// WHERE. WsprDaemon serves all its spot and noise data from three redundant ClickHouse servers,
// wd10, wd20 and wd30.wsprdaemon.org (Rob Robinett, AI6VN, 2026-12-11), anonymously over HTTPS.
// Requests rotate across them; a server that fails rests and the next request goes to another.
//
// HOW HARD WE ASK. WsprDaemon is run by volunteers and publishes no request limit (checked
// 2026-12-11: none on wsprdaemon.org, its documentation or its repository). This is our judgement,
// recorded so it can be revisited rather than rediscovered:
//   - At most one request every 15 seconds (4 a minute) IN TOTAL, across all three servers: rotating
//     spreads the load, it does not multiply it. wspr.live publishes 20 a minute for the same kind of
//     data, and WsprDaemon's nginx allows 40 a minute per address (as recorded in this repository's
//     wsprdaemon-backfill.sh, 2026-12-09, commit d3cbd28); this is a fifth and a tenth of those.
//     -pace can be raised, never lowered below 15 s.
//   - One request at a time, never parallel. One day of one table per download, after one count
//     request for it; both are paced.
//   - A 429 or 503 with Retry-After rests that server for as long as asked, clamped to [60 s, 1 h].
//     Any other failure rests it for 15 minutes. A day no server can deliver stops the run.
//   - A day is fetched once, when it is -settle-days old (default 8), and never again. Spots reach
//     WsprDaemon late (measured over the 60 days to 2026-12-11: 4% of those with a real arrival time
//     more than 2 days after the spot, 12 thousand of 158 million more than 7), so an earlier fetch
//     would miss them, and a fetch repeated later would cost the servers a whole day again.
//   - An identifying User-Agent.
//
// SAFETY. A download is written beside its file as .<table>-<day>.part (a name the loader ignores, on
// the same filesystem) and becomes the file only by a rename, once its
// Parquet footer reads and the bytes match Content-Length when one was sent, so a stopped run
// leaves nothing half-written where the loader looks. Redirects are refused, and one run at a time on
// the machine holds /tmp/wsprdaemon-download.lock.
//
// Spot and noise data from WsprDaemon (https://wsprdaemon.org), CC BY 4.0.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/parquetmeta"
	"github.com/IONIS-AI/ionis-apps/internal/receipt"
	"github.com/IONIS-AI/ionis-apps/internal/wdlayout"
)

var Version = "dev"

const (
	minPace       = 15 * time.Second
	failRest      = 15 * time.Minute
	minRetryAfter = time.Minute
	maxRetryAfter = time.Hour
	maxBody       = 4 << 30 // a day of spots is tens of MB; this only bounds a runaway answer
	reqTimeout    = 20 * time.Minute
	dialTimeout   = 30 * time.Second
	tlsTimeout    = 30 * time.Second
	connectBound  = dialTimeout + tlsTimeout
	stateSlack    = 10 * time.Second // the longest the state write may take before a request
)

// The servers, in rotation order. Fixed here: a configurable host would let a typo send our
// requests, and our User-Agent, somewhere else.
var servers = []string{"https://wd10.wsprdaemon.org", "https://wd20.wsprdaemon.org", "https://wd30.wsprdaemon.org"}

// Each table's first day on WsprDaemon (measured 2026-12-11), the default start.
var tables = map[string]string{"spots": "2020-03-29", "noise": "2020-06-01"}

func userAgent() string {
	return "ionis-wsprdaemon-download/" + Version + " (+https://github.com/IONIS-AI/ionis-apps)"
}

// writeReceipt writes the lake's receipt (IONIS-LAKE-0010) for the file about to be published at
// final (<dest>/<table>/YYYY-MM-DD.parquet), into <dest>/receipts, from its record.
func writeReceipt(final string, rec FetchRecord, fetched time.Time) error {
	d, err := time.Parse(time.DateOnly, rec.Day)
	if err != nil {
		return fmt.Errorf("receipt: day %q: %w", rec.Day, err)
	}
	r := receipt.New("wsprdaemon", map[string]any{"table": rec.Table, "year": d.Year(), "month": int(d.Month()), "day": d.Day()},
		fetched, receipt.Origin{URL: "https://" + rec.Server, Query: rec.Query, Server: rec.ServerName}, rec.Downloader,
		receipt.File{Name: rec.File, Bytes: rec.Bytes, SHA256: rec.SHA256, Rows: receipt.Count(rec.Rows), RowsBasis: "counted"})
	_, err = receipt.Write(filepath.Dir(filepath.Dir(final)), r)
	return err
}

// FetchRecord is the sidecar kept beside each file.
type FetchRecord struct {
	File       string `json:"file"`
	Table      string `json:"table"`
	Day        string `json:"day"`
	Server     string `json:"server"`
	Query      string `json:"query"`
	FetchedAt  string `json:"fetched_at"`
	ServerName string `json:"server_display_name,omitempty"`
	Bytes      int64  `json:"bytes"`
	SHA256     string `json:"sha256"`
	Rows       int64  `json:"rows"`
	// ServerRows is the count() the same server gave for the day just before the download; Rows
	// is never below it. Rows above it are spots that reached WsprDaemon in between. Absent in
	// records written before 4.21.0, which made no count request.
	ServerRows *int64 `json:"server_rows,omitempty"`
	CountedAt  string `json:"counted_at,omitempty"`
	Downloader string `json:"downloader"`
	// Replaces is the copy this one replaced (-refetch), kept in history/: wsprdaemon-ingest loads
	// this file in place of that copy's rows only when the load log holds that copy.
	Replaces *Replaced `json:"replaces,omitempty"`
	// Consensus is how the servers' counts chose this copy (-refetch -consensus).
	Consensus *Consensus `json:"consensus,omitempty"`
}

// Replaced names the copy a re-fetch replaced, as kept in history/.
type Replaced struct {
	File   string `json:"file"` // the kept copy, relative to the data folder
	Bytes  int64  `json:"bytes"`
	Rows   int64  `json:"rows"`
	SHA256 string `json:"sha256"`
}

// queries are the fixed request texts, one per table, with the day's UTC bounds as %s.
//
// The bounds are written into the SQL, not sent as ClickHouse query parameters, because not every
// WsprDaemon server accepts parameters: on 2026-12-11 wd10 answered a {from:DateTime('UTC')}
// query with "Substitution `from` is not set" while wd20 ran it. What goes in is only ever
// time.Time.Format("2006-01-02 15:04:05") of a date this program parsed, so it holds digits,
// '-', ':' and a space, never a quote.
var queries = map[string]string{
	"spots": "SELECT * FROM wsprdaemon.spots WHERE time >= toDateTime('%s', 'UTC') AND time < toDateTime('%s', 'UTC') FORMAT Parquet",
	"noise": "SELECT * FROM wsprdaemon.noise WHERE time >= toDateTime('%s', 'UTC') AND time < toDateTime('%s', 'UTC') FORMAT Parquet",
}

// request is the query string for the UTC day containing day.
func request(table string, day time.Time) url.Values {
	const layout = "2006-01-02 15:04:05"
	day = day.UTC().Truncate(24 * time.Hour)
	return url.Values{"query": {fmt.Sprintf(queries[table], day.Format(layout), day.AddDate(0, 0, 1).Format(layout))}}
}

type server struct {
	base      string
	restUntil time.Time
}

type fetcher struct {
	client    *http.Client
	servers   []*server
	next      int
	pace      time.Duration
	lastStart time.Time
	now       func() time.Time
	sleep     func(context.Context, time.Duration) error
	statePath string // "" in tests that don't keep state
	// replacing holds, by "table day", the record of each day -refetch fetches again: once
	// replaces that day's file instead of refusing an existing one.
	replacing map[string]FetchRecord
	// consensus holds, by "table day", the agreement a -refetch -consensus day is fetched by: only
	// a server that agrees is asked, and the answer must hold the agreed count (consensus.go).
	consensus map[string]agreement
}

func (f *fetcher) persist() error {
	if f.statePath == "" {
		return nil
	}
	if err := f.saveState(f.statePath); err != nil {
		return localError{err}
	}
	return nil
}

var errNoServer = errors.New("no server could deliver it")

// partName is a download in progress, as once names it; cleanup removes nothing else.
var partName = regexp.MustCompile(`^\.(spots|noise)-\d{4}-\d{2}-\d{2}\.part$`)

// localError is a failure on this machine (the disk, the folder): no other server can fix it, so
// the run stops rather than resting a healthy server and asking the next.
type localError struct{ err error }

func (e localError) Error() string { return "on this machine: " + e.err.Error() }
func (e localError) Unwrap() error { return e.err }

// layoutError is an answer whose columns differ from WsprDaemon's layout as the loader knows it. The
// servers are copies of one database, so asking another would not help: the run stops for a person
// to look, and nothing is kept.
type layoutError struct{ err error }

func (e layoutError) Error() string { return e.err.Error() }
func (e layoutError) Unwrap() error { return e.err }

// keptError is a re-fetched day whose answer would lose rows the file on disk holds: the file is
// kept, and no other server is asked (they serve the same database).
type keptError struct{ err error }

func (e keptError) Error() string { return e.err.Error() }
func (e keptError) Unwrap() error { return e.err }

var layouts = map[string][]wdlayout.Col{"spots": wdlayout.Spots, "noise": wdlayout.Noise}

// pick returns the next server in rotation that is not resting, waiting (at most until the
// earliest rest ends) when every server rests.
func (f *fetcher) pick(ctx context.Context, tried map[*server]bool) (*server, error) {
	for {
		var soonest *server
		for i := 0; i < len(f.servers); i++ {
			s := f.servers[(f.next+i)%len(f.servers)]
			if tried[s] {
				continue
			}
			if !f.now().Before(s.restUntil) {
				f.next = (f.next + i + 1) % len(f.servers)
				return s, nil
			}
			if soonest == nil || s.restUntil.Before(soonest.restUntil) {
				soonest = s
			}
		}
		if soonest == nil {
			return nil, errNoServer
		}
		wait := soonest.restUntil.Sub(f.now())
		fmt.Printf("  every server is resting; waiting %s for %s\n", wait.Round(time.Second), host(soonest.base))
		if err := f.sleep(ctx, wait); err != nil {
			return nil, err
		}
	}
}

// retryAfter reads a Retry-After in seconds or as an HTTP date, clamped to [60 s, 1 h]; ok is false
// when there is none.
func retryAfter(h http.Header, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0, false
	}
	var d time.Duration
	if allDigits(v) {
		// Seconds. A number too large to parse is a long wait, not no wait: it clamps to the most.
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n > int64(maxRetryAfter/time.Second) {
			n = int64(maxRetryAfter / time.Second)
		}
		d = time.Duration(n) * time.Second
	} else if t, err := http.ParseTime(v); err == nil {
		d = t.Sub(now)
	} else {
		return 0, false
	}
	if d < minRetryAfter {
		d = minRetryAfter
	}
	if d > maxRetryAfter {
		d = maxRetryAfter
	}
	return d, true
}

func allDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return s != ""
}

// fetchDay fetches one day of one table into final, trying each server at most once.
func (f *fetcher) fetchDay(ctx context.Context, table, day, final string) (FetchRecord, error) {
	d, err := time.Parse("2006-01-02", day)
	if err != nil {
		return FetchRecord{}, err
	}
	q := request(table, d)
	tried := map[*server]bool{}
	agreed, voting := f.consensus[table+" "+day]
	if voting {
		for _, s := range f.servers {
			if !agreed.agrees(serverName(s.base)) {
				tried[s] = true // only a server holding the agreed copy is asked for it
			}
		}
	}
	var lastErr error
	for {
		s, err := f.pick(ctx, tried)
		if errors.Is(err, errNoServer) {
			return FetchRecord{}, fmt.Errorf("%w (last: %v)", errNoServer, lastErr)
		}
		if err != nil {
			return FetchRecord{}, err
		}
		tried[s] = true
		if wait := f.lastStart.Add(f.pace).Sub(f.now()); wait > 0 {
			if err := f.sleep(ctx, wait); err != nil {
				return FetchRecord{}, err
			}
		}
		// Count first, on the server that will answer: the file must hold at least that many.
		var counted int64
		var countedAt time.Time
		var rest time.Duration
		if voting {
			counted, countedAt = agreed.Agreed, agreed.CountedAt // counted on every server already
		} else {
			counted, countedAt, rest, err = f.countDay(ctx, s, table, d)
		}
		var rec FetchRecord
		if err == nil && voting {
			rec, rest, err = f.once(ctx, s, table, day, q, final, counted, countedAt)
		} else if err == nil {
			f.lastStart = f.now()
			if perr := f.persist(); perr != nil {
				return FetchRecord{}, perr
			}
			if wait := f.lastStart.Add(f.pace).Sub(f.now()); wait > 0 {
				if err := f.sleep(ctx, wait); err != nil {
					return FetchRecord{}, err
				}
			}
			rec, rest, err = f.once(ctx, s, table, day, q, final, counted, countedAt)
		}
		// And from when the answer ended: the most cautious reading of "15 s between requests",
		// so a slow connect or a long download never brings the next request closer.
		f.lastStart = f.now()
		if perr := f.persist(); perr != nil && err == nil {
			return FetchRecord{}, perr
		}
		if err == nil {
			return rec, nil
		}
		if ctx.Err() != nil {
			return FetchRecord{}, ctx.Err()
		}
		var le localError
		var lay layoutError
		var ke keptError
		if errors.As(err, &le) || errors.As(err, &lay) || errors.As(err, &ke) {
			return FetchRecord{}, err
		}
		if !s.restUntil.After(f.now()) { // a rest set from the answer's headers already stands
			s.restUntil = f.now().Add(rest)
		}
		if err := f.persist(); err != nil {
			return FetchRecord{}, err
		}
		rest = s.restUntil.Sub(f.now())
		fmt.Printf("  %s %s: %s: %v; resting it %s\n", table, day, host(s.base), err, rest.Round(time.Second))
		lastErr = err
	}
}

// get sends one request to s and returns the answer once its status is 200 and ClickHouse reports
// no exception in its headers. On failure it returns how long the server should rest. The caller
// closes the body.
func (f *fetcher) get(ctx context.Context, s *server, q url.Values) (*http.Response, time.Time, time.Duration, error) {
	u := s.base + "/?" + q.Encode()
	rctx, cancel := context.WithTimeout(ctx, reqTimeout)
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, u, nil)
	if err != nil {
		cancel()
		return nil, time.Time{}, failRest, err
	}
	req.Header.Set("User-Agent", userAgent())
	// The pace runs from the request itself, and is on disk before it is sent, so a run killed
	// during the request cannot let the next run send one sooner. What is saved is the latest the
	// request can leave (after the longest connect and TLS handshake allowed), so a run killed
	// during a slow connect is covered too; the caller saves the true time once it returns.
	saving := f.now()
	f.lastStart = saving.Add(stateSlack + connectBound)
	if err := f.persist(); err != nil {
		cancel()
		return nil, time.Time{}, 0, err
	}
	if f.now().Sub(saving) > stateSlack {
		cancel()
		return nil, time.Time{}, 0, localError{fmt.Errorf("saving the request state took over %v: not sending", stateSlack)}
	}
	fetched := f.now().UTC()
	resp, err := f.client.Do(req)
	if err != nil {
		cancel()
		return nil, time.Time{}, failRest, err
	}
	resp.Body = cancelOnClose{resp.Body, cancel}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		rest := failRest
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			if d, ok := retryAfter(resp.Header, f.now()); ok {
				rest = d
			}
		}
		// Kept as soon as the headers are in, before the body is read, so an interrupt while it
		// is read still honours the wait.
		s.restUntil = f.now().Add(rest)
		if perr := f.persist(); perr != nil {
			return nil, time.Time{}, 0, perr
		}
		// A few bytes of the answer for the message, and never a long wait for them.
		stop := time.AfterFunc(10*time.Second, func() { resp.Body.Close() })
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		stop.Stop()
		return nil, time.Time{}, rest, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if code := resp.Header.Get("X-ClickHouse-Exception-Code"); code != "" {
		resp.Body.Close()
		return nil, time.Time{}, failRest, fmt.Errorf("ClickHouse exception %s", code)
	}
	return resp, fetched, 0, nil
}

// cancelOnClose ends a request's context when its body is closed.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

// countQueries ask a server how many rows it holds for a UTC day, with the bounds as in queries.
var countQueries = map[string]string{
	"spots": "SELECT count() FROM wsprdaemon.spots WHERE time >= toDateTime('%s', 'UTC') AND time < toDateTime('%s', 'UTC') FORMAT TSV",
	"noise": "SELECT count() FROM wsprdaemon.noise WHERE time >= toDateTime('%s', 'UTC') AND time < toDateTime('%s', 'UTC') FORMAT TSV",
}

// countDay asks s for the day's row count: one small request, paced like the others by the caller.
// The answer must be a single number and nothing else.
func (f *fetcher) countDay(ctx context.Context, s *server, table string, d time.Time) (int64, time.Time, time.Duration, error) {
	const layout = "2006-01-02 15:04:05"
	d = d.UTC().Truncate(24 * time.Hour)
	q := url.Values{"query": {fmt.Sprintf(countQueries[table], d.Format(layout), d.AddDate(0, 0, 1).Format(layout))}}
	resp, at, rest, err := f.get(ctx, s, q)
	if err != nil {
		return 0, time.Time{}, rest, fmt.Errorf("counting the day: %w", err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 65))
	if err != nil {
		return 0, time.Time{}, failRest, fmt.Errorf("counting the day: reading the answer: %w", err)
	}
	v := strings.TrimSuffix(string(b), "\n")
	if len(b) > 64 || !allDigits(v) {
		return 0, time.Time{}, failRest, fmt.Errorf("counting the day: the answer %q is not a row count", truncate(string(b), 40))
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, time.Time{}, failRest, fmt.Errorf("counting the day: %w", err)
	}
	return n, at, 0, nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// once makes one request. On failure it returns how long the server should rest. atLeast is the
// day's row count the same server gave just before (countDay): an answer with fewer rows is not
// the whole day and is not kept; one with more (spots that arrived in between) is kept, and both
// numbers are recorded.
func (f *fetcher) once(ctx context.Context, s *server, table, day string, q url.Values, final string, atLeast int64, countedAt time.Time) (FetchRecord, time.Duration, error) {
	resp, fetched, rest, err := f.get(ctx, s, q)
	if err != nil {
		return FetchRecord{}, rest, err
	}
	defer resp.Body.Close()

	part := filepath.Join(filepath.Dir(final), "."+table+"-"+day+".part")
	out, err := os.OpenFile(part, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return FetchRecord{}, 0, localError{err}
	}
	defer os.Remove(part) // a failed fetch, or the second name of a published one
	h := sha256.New()
	w := &errWriter{w: out}
	n, copyErr := io.Copy(io.MultiWriter(w, h), io.LimitReader(resp.Body, maxBody+1))
	received := f.now() // the body read: the receipt's fetch time (IONIS-LAKE-0010)
	closeErr := out.Close()
	if w.err != nil {
		return FetchRecord{}, 0, localError{w.err}
	}
	if closeErr != nil {
		return FetchRecord{}, 0, localError{closeErr}
	}
	if copyErr != nil {
		return FetchRecord{}, failRest, fmt.Errorf("reading the answer: %w", copyErr)
	}
	if n > maxBody {
		return FetchRecord{}, failRest, fmt.Errorf("the answer is over %d bytes", int64(maxBody))
	}
	if resp.ContentLength >= 0 && n != resp.ContentLength {
		return FetchRecord{}, failRest, fmt.Errorf("got %d of %d bytes", n, resp.ContentLength)
	}
	// A ClickHouse error after the first bytes arrives inside a 200 answer; the footer would then
	// be missing or unreadable, so a file whose footer does not read is not kept.
	meta, err := parquetmeta.Read(part)
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return FetchRecord{}, 0, localError{err} // reading our own file failed, not the answer
	}
	if err != nil {
		return FetchRecord{}, failRest, fmt.Errorf("not a complete Parquet file: %w", err)
	}
	if err := wdlayout.Check(meta.Columns, layouts[table]); err != nil {
		return FetchRecord{}, 0, layoutError{err}
	}
	if err := wdlayout.CheckTypes(part, layouts[table]); errors.Is(err, wdlayout.ErrLayout) {
		return FetchRecord{}, 0, layoutError{err}
	} else if errors.As(err, &pe) {
		return FetchRecord{}, 0, localError{err}
	} else if err != nil {
		return FetchRecord{}, failRest, fmt.Errorf("its columns do not read: %w", err) // a damaged answer
	}
	if meta.Rows < 0 {
		return FetchRecord{}, failRest, fmt.Errorf("the footer gives %d rows", meta.Rows)
	}
	// Timestamps go into DateTime columns, which hold whole seconds: a fraction is a changed layout.
	if err := wdlayout.WholeSeconds(part, meta.Rows, "time", "ingested_at"); errors.Is(err, wdlayout.ErrLayout) {
		return FetchRecord{}, 0, layoutError{err}
	} else if errors.As(err, &pe) {
		return FetchRecord{}, 0, localError{err}
	} else if err != nil {
		return FetchRecord{}, failRest, fmt.Errorf("its timestamps do not read: %w", err) // a damaged answer
	}
	// The time column, read as the loader reads it: its encoding is the layout's, and every row is
	// timed in the day asked for.
	days, timed, err := wdlayout.Days(part)
	if errors.Is(err, wdlayout.ErrTimeEncoding) {
		return FetchRecord{}, 0, layoutError{err}
	}
	if errors.As(err, &pe) {
		return FetchRecord{}, 0, localError{err}
	}
	if err != nil {
		return FetchRecord{}, failRest, fmt.Errorf("its time column does not read: %w", err) // a damaged answer
	}
	if timed != meta.Rows {
		return FetchRecord{}, failRest, fmt.Errorf("its time column holds %d values for %d rows", timed, meta.Rows)
	}
	for d := range days {
		if d != day {
			return FetchRecord{}, failRest, fmt.Errorf("it holds rows timed on %s, not only %s", d, day)
		}
	}
	if meta.Rows < atLeast {
		return FetchRecord{}, failRest, fmt.Errorf("it holds %d rows; the server counted %d for the day just before: not the whole day", meta.Rows, atLeast)
	}
	old, replacing := f.replacing[table+" "+day]
	agreed, voting := f.consensus[table+" "+day]
	var lacks int64
	if replacing && voting {
		// The agreed copy, exactly: no more rows than the servers agree on, as no fewer (above). More
		// is this server changing since the count: the other agreeing server is asked, and if none
		// serves the agreed count the file is kept.
		if meta.Rows != agreed.Agreed {
			return FetchRecord{}, failRest, fmt.Errorf("it holds %d rows, not the %d the agreeing servers count: not the agreed copy", meta.Rows, agreed.Agreed)
		}
		// Byte for byte the file on disk: nothing to replace.
		sum := hex.EncodeToString(h.Sum(nil))
		if n == old.Bytes && sum == old.SHA256 {
			fmt.Printf("  %s %s: the agreed copy is the file on disk, byte for byte: kept as it is\n", table, day)
			return old, 0, nil
		}
		// wsprdaemon-ingest knows a replaced day by its size or its rows changing against the copy
		// it loaded: the file on disk, or the one that file replaced if it is not loaded yet. The
		// agreed copy can have either's rows (ours from an outvoted server of the same count); with
		// its size too, the loader could not tell the two apart, so such a copy is not put in place.
		alike := meta.Rows == old.Rows && n == old.Bytes
		if r := old.Replaces; r != nil && meta.Rows == r.Rows && n == r.Bytes && sum != r.SHA256 {
			alike = true
		}
		if alike {
			return FetchRecord{}, 0, keptError{fmt.Errorf("it has the size and rows of the file on disk, or of the copy that file replaced, but other bytes: wsprdaemon-ingest could not tell them apart; the file is kept")}
		}
		// Not a refusal: how many of our rows the agreed copy lacks is recorded with it.
		if lacks, err = wdlayout.MissingRows(final, part, "ingested_at"); err != nil {
			return FetchRecord{}, 0, localError{fmt.Errorf("comparing with the file on disk: %w", err)}
		}
	} else if replacing {
		// The new copy must hold every row of the one it replaces (refetch.go).
		if meta.Rows < old.Rows {
			return FetchRecord{}, 0, keptError{fmt.Errorf("it holds %d rows, fewer than the %d of the file on disk: the file is kept", meta.Rows, old.Rows)}
		}
		missing, err := wdlayout.MissingRows(final, part, "ingested_at")
		if err != nil {
			return FetchRecord{}, 0, localError{fmt.Errorf("comparing with the file on disk: %w", err)}
		}
		if missing > 0 {
			return FetchRecord{}, 0, keptError{fmt.Errorf("it lacks %d rows the file on disk holds: the file is kept", missing)}
		}
	}
	rec := FetchRecord{
		File: filepath.Base(final), Table: table, Day: day, Server: host(s.base),
		Query:     q.Get("query"),
		FetchedAt: fetched.Format(time.RFC3339), ServerName: resp.Header.Get("X-ClickHouse-Server-Display-Name"),
		Bytes: n, SHA256: hex.EncodeToString(h.Sum(nil)), Rows: meta.Rows, Downloader: userAgent(),
		ServerRows: &atLeast, CountedAt: countedAt.UTC().Format(time.RFC3339),
	}
	if meta.Rows > atLeast {
		fmt.Printf("  %s %s: %d rows, %d more than the server counted just before (arrived in between): kept\n", table, day, meta.Rows, meta.Rows-atLeast)
	}
	if replacing {
		// The file must still be the one planned on; then it and its record are kept, and the new
		// record and file replace them, in that order (refetch.go).
		if fi, err := os.Stat(final); err != nil || fi.Size() != old.Bytes {
			return FetchRecord{}, 0, localError{fmt.Errorf("%s changed while this run was fetching it: another writer?", final)}
		}
		reason := fmt.Sprintf("-refetch: fetched again; replaced by a copy of %d rows holding every row of this copy's %d (all columns but ingested_at)", meta.Rows, old.Rows)
		if voting {
			reason = fmt.Sprintf("-refetch -consensus: %s agree on %d rows (%s); this copy, from %s, holds %d; "+
				"replaced by the agreed copy, from %s, which lacks %d of its rows (all columns but ingested_at)",
				strings.Join(agreed.Servers, " and "), agreed.Agreed, agreed.countsText(), old.Server, old.Rows, host(s.base), lacks)
			rec.Consensus = &Consensus{Counts: agreed.Counts, Agreed: agreed.Agreed, Agreeing: agreed.Servers,
				CountedAt: agreed.CountedAt.UTC().Format(time.RFC3339), Lacks: lacks}
		}
		dest := filepath.Dir(filepath.Dir(final))
		kept, err := keepEarlier(dest, table, day, old, reason, f.now())
		if err != nil {
			return FetchRecord{}, 0, localError{err}
		}
		keptRel, _ := filepath.Rel(dest, kept)
		rec.Replaces = &Replaced{File: filepath.ToSlash(keptRel), Bytes: old.Bytes, Rows: old.Rows, SHA256: old.SHA256}
		if err := writeRecord(final+".fetch.json", rec); err != nil {
			return FetchRecord{}, 0, localError{err}
		}
		if err := os.Rename(part, final); err != nil {
			return FetchRecord{}, 0, localError{err}
		}
		// the lake's receipt, once the file and its record are in place: a failure leaves a day
		// without one, which the lake's sync reports
		if err := writeReceipt(final, rec, received); err != nil {
			return FetchRecord{}, 0, localError{err}
		}
		return rec, 0, nil
	}
	// The record first, then the file: the file's appearing is what makes the day done, and a
	// record left alone by a crash between the two is replaced by the next run's. A file that
	// appeared since the plan (another writer) is never replaced: the link refuses to.
	if _, err := os.Lstat(final); err == nil {
		return FetchRecord{}, 0, localError{fmt.Errorf("%s appeared while this run was fetching it: another writer?", final)}
	}
	if err := writeRecord(final+".fetch.json", rec); err != nil {
		return FetchRecord{}, 0, localError{err}
	}
	if err := os.Link(part, final); err != nil {
		return FetchRecord{}, 0, localError{err}
	}
	if err := writeReceipt(final, rec, received); err != nil {
		return FetchRecord{}, 0, localError{err}
	}
	return rec, 0, nil // the part file, now a second name, goes with the deferred clean-up
}

// errWriter remembers a write error on our file, so it is told apart from a failed read of the answer.
type errWriter struct {
	w   io.Writer
	err error
}

func (e *errWriter) Write(p []byte) (int, error) {
	n, err := e.w.Write(p)
	if err != nil && e.err == nil {
		e.err = err
	}
	return n, err
}

// The servers' rests and the last request's start, kept under the lock between runs, so a rerun
// straight after a stop still honours a Retry-After and the pace.
type restState struct {
	LastStart time.Time            `json:"last_start"`
	RestUntil map[string]time.Time `json:"rest_until"`
	Next      string               `json:"next_server,omitempty"` // so each run carries the rotation on
}

func (f *fetcher) loadState(path string) error {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st restState
	if err := json.Unmarshal(b, &st); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	f.lastStart = st.LastStart
	for i, s := range f.servers {
		s.restUntil = st.RestUntil[host(s.base)]
		if host(s.base) == st.Next {
			f.next = i
		}
	}
	return nil
}

func (f *fetcher) saveState(path string) error {
	st := restState{LastStart: f.lastStart, RestUntil: map[string]time.Time{}}
	if len(f.servers) > 0 {
		st.Next = host(f.servers[f.next%len(f.servers)].base)
	}
	for _, s := range f.servers {
		if s.restUntil.After(f.now()) {
			st.RestUntil[host(s.base)] = s.restUntil
		}
	}
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	return replaceFile(path, append(b, '\n'))
}

// replaceFile writes data to path through a temp file it creates itself in the same folder (never
// a predictable name, which could already be a link to something else), then renames it over path.
func replaceFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp, 0o644)
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

// otherSource names a folder under dest the loader would also load as spots or noise (it loads
// every spots* and noise* folder), such as the old minute 0-9 extract: full days beside it would
// put the same spots in the table twice.
// The loader also walks into subfolders, so a folder inside spots/ or noise/ counts too. Only the
// tables being fetched are checked: noise files can't duplicate spots.
func otherSource(dest string, which []string) (string, error) {
	ents, err := os.ReadDir(dest)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	for _, t := range which {
		for _, e := range ents {
			if n := e.Name(); e.IsDir() && strings.HasPrefix(n, t) && n != t {
				return n, nil
			}
		}
		sub, err := os.ReadDir(filepath.Join(dest, t))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		for _, e := range sub {
			if e.IsDir() {
				return filepath.Join(t, e.Name()), nil
			}
		}
	}
	return "", nil
}

// ownRecord checks the fetch record beside a file: this table and day, the same row count.
func ownRecord(path, table, day string, rows int64) error {
	b, err := os.ReadFile(path + ".fetch.json")
	if err != nil {
		return fmt.Errorf("no fetch record from wsprdaemon-download beside it (%v)", err)
	}
	var rec FetchRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return fmt.Errorf("its fetch record does not read: %v", err)
	}
	if rec.Table != table || rec.Day != day || rec.Rows != rows {
		return fmt.Errorf("its fetch record is for %s %s with %d rows, not %s %s with %d", rec.Table, rec.Day, rec.Rows, table, day, rows)
	}
	// The size, not the SHA-256: hashing every archived file on every run would read the whole
	// archive each day. The record keeps the digest for an audit to check.
	if fi, err := os.Stat(path); err != nil || fi.Size() != rec.Bytes {
		return fmt.Errorf("its size is not the %d bytes its fetch record gives", rec.Bytes)
	}
	return nil
}

// stateRoot holds the request state: fixed, machine-wide, kept across reboots.
const stateRoot = "/var/tmp/ionis-wsprdaemon-download"

// stateDir makes or checks the state folder: a real folder, this account's, closed to others.
func stateDir(dir string) (string, error) {
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", err
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return "", err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !fi.IsDir() || !ok {
		return "", fmt.Errorf("%s is not a folder", dir)
	}
	if int(st.Uid) != os.Getuid() {
		return "", fmt.Errorf("%s belongs to another account (uid %d): run as that account", dir, st.Uid)
	}
	if fi.Mode().Perm() != 0o700 {
		return "", fmt.Errorf("%s is mode %o, not 700", dir, fi.Mode().Perm())
	}
	return dir, nil
}

func writeRecord(path string, rec FetchRecord) error {
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	return replaceFile(path, append(b, '\n'))
}

func host(base string) string {
	if u, err := url.Parse(base); err == nil {
		return u.Hostname()
	}
	return base
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// day is one day of one table still to fetch.
type day struct{ table, date, path string }

// plan lists, in date order, the days not yet on disk from each table's start to the last settled day.
func plan(dest string, which []string, from, last time.Time) ([]day, int, error) {
	var todo []day
	have := 0
	for _, t := range which {
		start, _ := time.Parse("2006-01-02", tables[t])
		if from.After(start) {
			start = from
		}
		for d := start; !d.After(last); d = d.AddDate(0, 0, 1) {
			p := filepath.Join(dest, t, d.Format("2006-01-02")+".parquet")
			fi, err := os.Stat(p)
			switch {
			case err == nil && fi.Mode().IsRegular():
				// Kept only after these checks, so a file failing them was damaged since; it is
				// reported, not fetched over, for a person to look at.
				meta, err := parquetmeta.Read(p)
				if err == nil {
					err = wdlayout.Check(meta.Columns, layouts[t])
				}
				if err == nil && meta.Rows < 0 {
					err = fmt.Errorf("the footer gives %d rows", meta.Rows)
				}
				// Done only if this program fetched it, as a whole day: its own record says so. A
				// file put here another way (the minute 0-9 extract, say) passes the checks above.
				if err == nil {
					err = ownRecord(p, t, d.Format("2006-01-02"), meta.Rows)
				}
				if err != nil {
					return nil, 0, fmt.Errorf("%s is on disk but not a good file: %v (move it aside to fetch the day again)", p, err)
				}
				have++
			case err == nil:
				return nil, 0, fmt.Errorf("%s is not a regular file", p)
			case errors.Is(err, os.ErrNotExist):
				todo = append(todo, day{t, d.Format("2006-01-02"), p})
			default:
				return nil, 0, err
			}
		}
	}
	// Interleave the tables by date, so a run that stops leaves both covering the same days.
	sortDays(todo)
	return todo, have, nil
}

func sortDays(ds []day) {
	sort.Slice(ds, func(i, j int) bool {
		if ds[i].date != ds[j].date {
			return ds[i].date < ds[j].date
		}
		return ds[i].table < ds[j].table
	})
}

func lock(path string) (*os.File, error) {
	f, err := common.OpenLock(path)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("another run holds %s", path)
	}
	return f, nil
}

func main() {
	var (
		destFlag = flag.String("dest", "", "Data folder (default: $IONIS_WSPR_DATA_DIR/wsprdaemon)")
		which    = flag.String("tables", "spots,noise", "Tables to fetch: spots, noise or both")
		fromFlag = flag.String("from", "", "First day, YYYY-MM-DD (default: each table's first day on WsprDaemon)")
		toFlag   = flag.String("to", "", "Last day, YYYY-MM-DD, inclusive (default and latest: the last settled day)")
		settle   = flag.Int("settle-days", 8, "A day is fetched once it is this many days old (at least 8)")
		pace     = flag.Duration("pace", minPace, "Least time between two requests, across all servers (at least 15s)")
		maxDays  = flag.Int("max-days", 0, "Fetch at most this many days in this run (0: no limit)")
		dryRun   = flag.Bool("dry-run", false, "List what would be fetched; send nothing")
		refetch  = flag.String("refetch", "", "Fetch these days again, YYYY-MM-DD,... (with -tables): each replaces its file only holding every row of it; the old file and record are kept in history/")
		consens  = flag.Bool("consensus", false, "With -refetch: count each day on every server and fetch the copy two of the three agree on, in place of the every-row check; with -dry-run, sends only the counts")
		verifyF  = flag.Bool("verify", false, "Compare the fetched days with the servers' day counts, one request per table per month; report only, fetch nothing")
		version  = flag.Bool("version", false, "Print the version")
	)
	flag.Parse()
	if *version {
		fmt.Println("wsprdaemon-download", Version)
		return
	}
	usage := func(format string, a ...any) {
		fmt.Fprintf(os.Stderr, "wsprdaemon-download: "+format+"\n", a...)
		os.Exit(2)
	}
	if *pace < minPace {
		usage("-pace is at least %s", minPace)
	}
	if *settle < 8 {
		usage("-settle-days is at least 8")
	}
	if *maxDays < 0 {
		usage("-max-days is 0 or more")
	}
	var want []string
	for _, t := range strings.Split(*which, ",") {
		t = strings.TrimSpace(t)
		if _, ok := tables[t]; !ok {
			usage("unknown table %q (spots, noise)", t)
		}
		for _, w := range want {
			if w == t {
				usage("table %q named twice", t)
			}
		}
		want = append(want, t)
	}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	last := today.AddDate(0, 0, -*settle)
	if *toFlag != "" {
		t, err := time.Parse("2006-01-02", *toFlag)
		if err != nil {
			usage("-to: %v", err)
		}
		if t.After(last) {
			usage("-to %s is not settled yet: the last settled day is %s", *toFlag, last.Format("2006-01-02"))
		}
		last = t
	}
	var from time.Time
	if *fromFlag != "" {
		t, err := time.Parse("2006-01-02", *fromFlag)
		if err != nil {
			usage("-from: %v", err)
		}
		if t.After(last) {
			usage("-from %s is after the last day to fetch, %s", *fromFlag, last.Format("2006-01-02"))
		}
		from = t
	}

	dest := *destFlag
	if dest == "" {
		base, err := common.ResolvePath("", "IONIS_WSPR_DATA_DIR", "dest", "WSPR data directory")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		dest = filepath.Join(base, "wsprdaemon")
	}

	fail := func(format string, a ...any) {
		fmt.Fprintf(os.Stderr, "wsprdaemon-download: "+format+"\n", a...)
		os.Exit(1)
	}
	// A download beside another source would load spots twice; -verify only reads the full days.
	if n, err := otherSource(dest, want); err != nil {
		fail("%v", err)
	} else if n != "" && !*verifyF {
		fail("%s/%s is also loaded as WsprDaemon data; full days beside it would load its spots twice. "+
			"Move it out of %s first (and reload the table from the full days)", dest, n, dest)
	}

	// The loader does not follow a link into a folder, so files fetched through one would never load.
	for _, p := range append([]string{dest}, func() (ps []string) {
		for _, t := range want {
			ps = append(ps, filepath.Join(dest, t))
		}
		return
	}()...) {
		if fi, err := os.Lstat(p); err == nil && fi.Mode()&os.ModeSymlink != 0 {
			fail("%s is a symbolic link, which wsprdaemon-ingest does not follow; use the real path", p)
		}
	}

	// A real run plans under the lock, so two runs cannot both decide to fetch the same day.
	var lk *os.File
	if *consens && *refetch == "" {
		usage("-consensus is for -refetch")
	}
	if !*dryRun || *consens { // a -consensus dry run sends the counts: paced like any run

		for _, t := range want {
			if *verifyF || *dryRun {
				break // report only: nothing is made
			}
			if err := os.MkdirAll(filepath.Join(dest, t), 0o755); err != nil {
				fail("%v", err)
			}
		}
		var err error
		// One run on this machine at a time, whatever its -dest: the pace is a total, not per folder.
		if lk, err = lock(filepath.Join("/tmp", "wsprdaemon-download.lock")); err != nil {
			fail("%v", err)
		}
		defer lk.Close()
	}
	clearPartial := func() {
		for _, t := range want {
			ents, _ := os.ReadDir(filepath.Join(dest, t))
			for _, e := range ents {
				if partName.MatchString(e.Name()) && e.Type().IsRegular() {
					os.Remove(filepath.Join(dest, t, e.Name()))
				}
			}
		}
	}

	if *verifyF {
		if *dryRun || *fromFlag != "" || *toFlag != "" || *maxDays != 0 || *refetch != "" {
			usage("-verify compares every fetched day; it takes no -dry-run, -from, -to, -max-days or -refetch")
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
		defer stop()
		f, err := newLiveFetcher(*pace)
		if err != nil {
			fail("%v", err)
		}
		fmt.Printf("wsprdaemon-download %s: -verify %s (report only)\n", Version, strings.Join(want, ","))
		if err := f.verify(ctx, os.Stdout, dest, want); err != nil {
			lk.Close()
			fail("verify: %v", err)
		}
		return
	}

	var todo []day
	var olds map[string]FetchRecord
	var consensus map[string]agreement
	if *refetch != "" {
		if *fromFlag != "" || *toFlag != "" || *maxDays != 0 {
			usage("-refetch fetches exactly the days it names; it takes no -from, -to or -max-days")
		}
		var err error
		if todo, olds, err = refetchPlan(dest, want, *refetch, last); err != nil {
			fail("%v", err)
		}
		if *consens {
			fmt.Printf("wsprdaemon-download %s: -refetch -consensus, %d days listed; counting them on every server\n", Version, len(todo))
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
			f, err := newLiveFetcher(*pace)
			if err != nil {
				stop()
				fail("%v", err)
			}
			agr, err := f.agreements(ctx, os.Stdout, todo)
			stop()
			if err != nil {
				lk.Close()
				fail("%v", err)
			}
			var use map[string]agreement
			todo, use = consensusPlan(os.Stdout, todo, olds, agr)
			fmt.Printf("  %d days to fetch from a server that agrees\n", len(todo))
			if *dryRun {
				fmt.Printf("  a run counts again (as here) and then downloads %d days: at least %s more at one request every %s; nothing else sent\n",
					len(todo), (time.Duration(len(todo)) * *pace).Round(time.Minute), *pace)
				return
			}
			consensus = use
		} else {
			fmt.Printf("wsprdaemon-download %s: -refetch, %d days to fetch again\n", Version, len(todo))
			for _, d := range todo {
				o := olds[d.table+" "+d.date]
				fmt.Printf("  %s %s: %d rows on disk, fetched %s from %s\n", d.table, d.date, o.Rows, o.FetchedAt, o.Server)
			}
		}
		if *dryRun {
			fmt.Printf("  at least %s at one request every %s (a count and a download a day); nothing sent\n",
				(time.Duration(2*len(todo)) * *pace).Round(time.Minute), *pace)
			return
		}
	} else {
		var have int
		var err error
		if todo, have, err = plan(dest, want, from, last); err != nil {
			fail("%v", err)
		}
		if *maxDays > 0 && len(todo) > *maxDays {
			todo = todo[:*maxDays]
		}
		fmt.Printf("wsprdaemon-download %s: %d days to fetch, %d already on disk, through %s\n",
			Version, len(todo), have, last.Format("2006-01-02"))
		if *dryRun {
			if len(todo) > 0 {
				fmt.Printf("  first %s %s, last %s %s; at least %s at one request every %s\n",
					todo[0].table, todo[0].date, todo[len(todo)-1].table, todo[len(todo)-1].date,
					(time.Duration(len(todo)) * *pace).Round(time.Minute), *pace)
			}
			return
		}
	}
	if len(todo) == 0 {
		return
	}
	clearPartial()
	defer clearPartial()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	f, err := newLiveFetcher(*pace)
	if err != nil {
		fail("%v", err)
	}
	f.replacing = olds
	f.consensus = consensus

	fetched, rows, bytes := 0, int64(0), int64(0)
	code := 0
	for _, d := range todo {
		rec, err := f.fetchDay(ctx, d.table, d.date, d.path)
		if serr := f.persist(); serr != nil && err == nil {
			err = serr
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "wsprdaemon-download: %s %s: %v; stopping (rerun to resume)\n", d.table, d.date, err)
			code = 1
			break
		}
		fetched++
		rows += rec.Rows
		bytes += rec.Bytes
		fmt.Printf("  %s %s: %d rows, %d bytes, from %s\n", d.table, d.date, rec.Rows, rec.Bytes, rec.Server)
	}
	fmt.Printf("wsprdaemon-download: %d of %d days fetched, %d rows, %d bytes\n", fetched, len(todo), rows, bytes)
	if code != 0 {
		clearPartial()
		lk.Close()
		os.Exit(code)
	}
}

// newLiveFetcher is the fetcher a real run uses: the three servers, direct connections, and the
// machine's request state loaded.
func newLiveFetcher(pace time.Duration) (*fetcher, error) {
	f := &fetcher{
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("redirect refused")
		}},
		pace: pace, now: time.Now, sleep: sleepCtx,
	}
	// No connection reuse: at one request every 15 s it saves nothing, and Go replays a request on a
	// reused connection that fails early, which would be a second request outside the pace.
	// Direct, never through a proxy: a proxy's CONNECT is a step the saved pace bound does not cover.
	f.client.Transport = &http.Transport{Proxy: nil, DisableKeepAlives: true,
		DialContext:         (&net.Dialer{Timeout: dialTimeout}).DialContext,
		TLSHandshakeTimeout: tlsTimeout, ResponseHeaderTimeout: reqTimeout}
	for _, s := range servers {
		f.servers = append(f.servers, &server{base: s})
	}
	// The rests and the pace are the machine's, like the lock, whatever -dest or the environment:
	// one fixed place. It is this account's own; a run under another account is refused rather
	// than starting without them.
	dir, err := stateDir(stateRoot)
	if err != nil {
		return nil, fmt.Errorf("request state: %w", err)
	}
	f.statePath = filepath.Join(dir, "state.json")
	if err := f.loadState(f.statePath); err != nil {
		return nil, err
	}

	return f, nil
}
