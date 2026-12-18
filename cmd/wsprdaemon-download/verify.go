package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/parquetmeta"
)

// VERIFY (-verify) compares the files already fetched with what WsprDaemon's servers hold now:
// one request per table per calendar month, each the day counts of that month, paced and rotated
// like every other request (156 requests for 2020-03..2026-12, about 40 minutes at 15 s). It
// reports and fetches nothing, and changes no file (#78:C3 (a): a difference is reported; a
// re-fetch of a day is a separate, deliberate step).
//
// A server holding more rows of a day than its file is expected in small numbers: spots reach
// WsprDaemon after the 8 days a fetch waits (about 12 thousand of 158 million arrive more than 7
// days late, measured 2026-12-11).

var monthCounts = map[string]string{
	"spots": "SELECT toDate(time, 'UTC') AS d, count() FROM wsprdaemon.spots WHERE time >= toDateTime('%s', 'UTC') AND time < toDateTime('%s', 'UTC') GROUP BY d ORDER BY d FORMAT TSV",
	"noise": "SELECT toDate(time, 'UTC') AS d, count() FROM wsprdaemon.noise WHERE time >= toDateTime('%s', 'UTC') AND time < toDateTime('%s', 'UTC') GROUP BY d ORDER BY d FORMAT TSV",
}

var recordName = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})\.parquet\.fetch\.json$`)

var dayFile = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}\.parquet$`)

// recordedRows reads the rows each fetch record of a table's folder gives, by day. A day counts as
// fetched only if its Parquet file is there and its footer gives the record's rows: the record is
// written before the file is published, so a stopped run can leave one alone. Those are reported
// to w and left out of the comparison.
func recordedRows(w io.Writer, dir string) (map[string]int64, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]int64{}, nil // no folder: no fetched days
	}
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	// A day's file without its record is not this program's whole day as far as anyone can tell:
	// reported, not compared.
	for _, e := range ents {
		if d := strings.TrimSuffix(e.Name(), ".parquet"); d != e.Name() && dayFile.MatchString(e.Name()) {
			if _, err := os.Lstat(filepath.Join(dir, e.Name()+".fetch.json")); errors.Is(err, os.ErrNotExist) {
				fmt.Fprintf(w, "  %s: a file with no fetch record: not compared\n", filepath.Join(dir, e.Name()))
			}
		}
	}
	for _, e := range ents {
		m := recordName.FindStringSubmatch(e.Name())
		if m == nil || !e.Type().IsRegular() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		var rec FetchRecord
		if err := json.Unmarshal(b, &rec); err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		if _, err := time.Parse("2006-01-02", m[1]); err != nil {
			fmt.Fprintf(w, "  %s: not a calendar day: not compared\n", filepath.Join(dir, e.Name()))
			continue
		}
		if rec.Day != m[1] || rec.Rows < 0 {
			return nil, fmt.Errorf("%s: a record for %s with %d rows", e.Name(), rec.Day, rec.Rows)
		}
		file := filepath.Join(dir, m[1]+".parquet")
		meta, err := parquetmeta.Read(file)
		switch {
		case errors.Is(err, os.ErrNotExist):
			fmt.Fprintf(w, "  %s: a fetch record with no file (a stopped run?): not compared\n", file)
			continue
		case err != nil:
			fmt.Fprintf(w, "  %s: its footer does not read (%v): not compared\n", file, err)
			continue
		case meta.Rows != rec.Rows:
			fmt.Fprintf(w, "  %s: its footer gives %d rows, its record %d: not compared\n", file, meta.Rows, rec.Rows)
			continue
		}
		out[m[1]] = rec.Rows
	}
	return out, nil
}

// parseMonthCounts reads a "YYYY-MM-DD\tN" answer; every day must fall in [from, to), once.
func parseMonthCounts(b []byte, from, to time.Time) (map[string]int64, error) {
	out := map[string]int64{}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		f := strings.Split(sc.Text(), "\t")
		if len(f) != 2 || !allDigits(f[1]) {
			return nil, fmt.Errorf("the line %q is not a day and a count", truncate(sc.Text(), 60))
		}
		d, err := time.Parse("2006-01-02", f[0])
		if err != nil || d.Before(from) || !d.Before(to) {
			return nil, fmt.Errorf("the line %q is not a day of %s", truncate(sc.Text(), 60), from.Format("2006-01"))
		}
		if _, dup := out[f[0]]; dup {
			return nil, fmt.Errorf("%s is counted twice", f[0])
		}
		n, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			return nil, err
		}
		out[f[0]] = n
	}
	return out, sc.Err()
}

// ask sends q to the servers in rotation until one answers in full (at most limit bytes), with
// the pace and rests of a download.
// check judges the whole answer; one it refuses rests that server like a failed read, and the next
// server is asked.
func (f *fetcher) ask(ctx context.Context, q url.Values, limit int64, check func([]byte) error) ([]byte, string, error) {
	return f.askTried(ctx, q, limit, check, map[*server]bool{})
}

// askTried is ask, leaving out the servers already in tried.
func (f *fetcher) askTried(ctx context.Context, q url.Values, limit int64, check func([]byte) error, tried map[*server]bool) ([]byte, string, error) {
	var lastErr error
	for {
		s, err := f.pick(ctx, tried)
		if errors.Is(err, errNoServer) {
			return nil, "", fmt.Errorf("%w (last: %v)", errNoServer, lastErr)
		}
		if err != nil {
			return nil, "", err
		}
		tried[s] = true
		if wait := f.lastStart.Add(f.pace).Sub(f.now()); wait > 0 {
			if err := f.sleep(ctx, wait); err != nil {
				return nil, "", err
			}
		}
		var b []byte
		resp, _, rest, err := f.get(ctx, s, q)
		if err == nil {
			b, err = io.ReadAll(io.LimitReader(resp.Body, limit+1))
			resp.Body.Close()
			if err == nil && int64(len(b)) > limit {
				err = fmt.Errorf("the answer is over %d bytes", limit)
			}
			if err == nil {
				err = check(b)
			}
			if err != nil {
				rest = failRest
			}
		}
		f.lastStart = f.now()
		if perr := f.persist(); perr != nil {
			return nil, "", perr
		}
		if err == nil {
			return b, host(s.base), nil
		}
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		var le localError
		if errors.As(err, &le) {
			return nil, "", err
		}
		if !s.restUntil.After(f.now()) {
			s.restUntil = f.now().Add(rest)
		}
		if err := f.persist(); err != nil {
			return nil, "", err
		}
		fmt.Printf("  %s: %v; resting it %s\n", host(s.base), err, s.restUntil.Sub(f.now()).Round(time.Second))
		lastErr = err
	}
}

// verifyStats is one table's comparison.
type verifyStats struct {
	Days, Equal              int
	More, Fewer              int   // days the server holds more / fewer rows of than the file
	MoreRows, FewerRows      int64 // the rows of those differences
	OnlyServer, OnlyFile     int   // days held on one side only
	OnlyServerRows, FileRows int64
	ServerRows               int64
}

// compare puts a table's files beside the server's day counts and prints each day that differs.
func compare(w io.Writer, table string, files, server map[string]int64) verifyStats {
	days := map[string]bool{}
	for d := range files {
		days[d] = true
	}
	for d := range server {
		days[d] = true
	}
	var all []string
	for d := range days {
		all = append(all, d)
	}
	sort.Strings(all)
	var st verifyStats
	for _, d := range all {
		fr, inFile := files[d]
		sr, onServer := server[d]
		st.FileRows += fr
		st.ServerRows += sr
		switch {
		case inFile && onServer && fr == sr:
			st.Days++
			st.Equal++
		case inFile && onServer && sr > fr:
			st.Days++
			st.More++
			st.MoreRows += sr - fr
			fmt.Fprintf(w, "  %s %s: file %d, server %d (+%d)\n", table, d, fr, sr, sr-fr)
		case inFile && onServer:
			st.Days++
			st.Fewer++
			st.FewerRows += fr - sr
			fmt.Fprintf(w, "  %s %s: file %d, server %d (-%d)\n", table, d, fr, sr, fr-sr)
		case inFile:
			if fr != 0 {
				st.OnlyFile++
				fmt.Fprintf(w, "  %s %s: file %d, server none\n", table, d, fr)
			} else {
				st.Days++
				st.Equal++ // an empty day both ways
			}
		default:
			st.OnlyServer++
			st.OnlyServerRows += sr
			fmt.Fprintf(w, "  %s %s: no file, server %d\n", table, d, sr)
		}
	}
	return st
}

// verify runs the comparison for each table over [first file's month, last file's month].
func (f *fetcher) verify(ctx context.Context, w io.Writer, dest string, which []string) error {
	const layout = "2006-01-02 15:04:05"
	for _, t := range which {
		files, err := recordedRows(w, filepath.Join(dest, t))
		if err != nil {
			return localError{err}
		}
		if len(files) == 0 {
			fmt.Fprintf(w, "%s: no fetched days to compare\n", t)
			continue
		}
		var first, last string
		for d := range files {
			if first == "" || d < first {
				first = d
			}
			if d > last {
				last = d
			}
		}
		fd, _ := time.Parse("2006-01-02", first)
		ld, _ := time.Parse("2006-01-02", last)
		server := map[string]int64{}
		for m := time.Date(fd.Year(), fd.Month(), 1, 0, 0, 0, 0, time.UTC); !m.After(ld); m = m.AddDate(0, 1, 0) {
			to := m.AddDate(0, 1, 0)
			if to.After(ld.AddDate(0, 0, 1)) {
				to = ld.AddDate(0, 0, 1) // never past the last day fetched: newer days aren't settled
			}
			from := m
			if from.Before(fd) {
				from = fd
			}
			q := url.Values{"query": {fmt.Sprintf(monthCounts[t], from.Format(layout), to.Format(layout))}}
			var got map[string]int64
			_, srv, err := f.ask(ctx, q, 4<<10, func(b []byte) (err error) {
				got, err = parseMonthCounts(b, from, to)
				return err
			})
			if err != nil {
				return fmt.Errorf("%s %s: %w", t, m.Format("2006-01"), err)
			}
			for d, n := range got {
				server[d] = n
			}
			fmt.Fprintf(w, "  %s %s: %d days counted by %s\n", t, m.Format("2006-01"), len(got), srv)
		}
		// Days in the range with no file: only those the server holds rows of are reported.
		st := compare(w, t, files, server)
		fmt.Fprintf(w, "%s %s..%s: %d days compared, %d equal; server more on %d days (+%d rows), fewer on %d days (-%d rows); "+
			"server only %d days (%d rows), file only %d days; files %d rows, server %d rows\n",
			t, first, last, st.Days, st.Equal, st.More, st.MoreRows, st.Fewer, st.FewerRows,
			st.OnlyServer, st.OnlyServerRows, st.OnlyFile, st.FileRows, st.ServerRows)
	}
	return nil
}
