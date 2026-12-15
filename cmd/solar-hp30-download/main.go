// solar-hp30-download fetches GFZ's Hp30/ap30 series: the half-hourly, open-ended member of the
// Hpo geomagnetic index family, 1985 to yesterday (KI7MT/ki7mt-ai-lab-devel#78, B6). Kp's 3 hours
// are too coarse for storm history; HamSCI's review of the V28 plan asked for Hp30.
//
// LICENCE: CC BY 4.0. Produced by Geomagnetic Observatory Niemegk, GFZ Helmholtz Centre for
// Geosciences. Cite Yamazaki et al. (2024), ESS Open Archive,
// doi:10.22541/essoar.171838396.68563140/v1, and Matzka et al. (2024), Geomagnetic Hpo index
// V. 3.0, GFZ Data Services, doi:10.5880/Hpo.0003.
//
// ONE FETCH A DAY. The file is ~44 MB and GFZ updates it once a day; its timer runs daily and
// nothing else fetches it. Like solar-kp-download it asserts on content, not status, and keeps
// every changed fetch under history/ (common.FetchArchive).
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/solarparse"
)

var Version = "dev"

const (
	defaultURL = "https://kp.gfz.de/app/files/Hp30_ap30_complete_series.txt"
	userAgent  = "ionis-solar-hp30-download/1.0 (+https://github.com/IONIS-AI/ionis-apps; KI7MT sovereign AI lab)"
	// ~44 MB. Under 16 MB is an error page, a redirect page or a truncated transfer.
	minBytes = 16 << 20
)

// lines returns the first and last data lines.
func lines(body []byte) (first, last string) {
	for _, line := range strings.Split(string(body), "\n") {
		if line == "" || line[0] == '#' {
			continue
		}
		if first == "" {
			first = line
		}
		last = line
	}
	return first, last
}

// halfHour reads a data line's start: date, then the hour (00.0, 00.5, ... 23.5).
func halfHour(line string) (time.Time, error) {
	f := strings.Fields(line)
	if len(f) < 4 {
		return time.Time{}, fmt.Errorf("not a data line: %q", line)
	}
	d, err := time.Parse("2006 01 02", fmt.Sprintf("%s %02s %02s", f[0], f[1], f[2]))
	if err != nil {
		return time.Time{}, err
	}
	h, err := strconv.ParseFloat(f[3], 64)
	// On the half-hour grid exactly: the ingester rounds minutes, so 12.509 would pass here as
	// 12:30 and be stored as 12:31.
	if err != nil || h < 0 || h > 23.5 || h*2 != float64(int(h*2)) {
		return time.Time{}, fmt.Errorf("hour %q is not a half-hour", f[3])
	}
	return d.Add(time.Duration(h*60) * time.Minute), nil
}

// seriesEnd is the start of the last half-hour in the series.
func seriesEnd(body []byte) (time.Time, error) {
	_, last := lines(body)
	return halfHour(last)
}

// coverage refuses a series that does not run from 1985-01-01 00:00 to the 23:30 of a day within
// three days of the fetch:
// a 200 that stops early passes every size and header test, and loaded it would replace bronze
// with less and withdraw the rest from the versions.
func coverage(body []byte, received time.Time) error {
	first, last := lines(body)
	start, err := halfHour(first)
	if err != nil {
		return fmt.Errorf("first line: %w", err)
	}
	end, err := halfHour(last)
	if err != nil {
		return fmt.Errorf("last line (a truncated transfer?): %w", err)
	}
	if !start.Equal(time.Date(1985, 1, 1, 0, 0, 0, 0, time.UTC)) {
		return fmt.Errorf("series starts %s, not 1985-01-01 00:00", start.Format(time.RFC3339))
	}
	// GFZ publishes whole days; a series ending mid-day is a transfer cut short.
	if end.Hour() != 23 || end.Minute() != 30 {
		return fmt.Errorf("series ends %s, not a day's last half-hour: cut short", end.Format(time.RFC3339))
	}
	// The last record whole, as the ingester reads it: a transfer cut inside it still has the
	// right date and hour.
	if r := solarparse.ParseGFZLine(0, last); r.ParseErr != "" {
		return fmt.Errorf("last line cannot be read (%s): cut short", r.ParseErr)
	}
	if received.UTC().Sub(end) > 3*24*time.Hour {
		return fmt.Errorf("series ends %s, more than 3 days before the fetch: cut short", end.Format("2006-01-02"))
	}
	if end.After(received.UTC()) {
		return fmt.Errorf("series ends %s, after the fetch", end.Format(time.RFC3339))
	}
	// Every half-hour once, in order: a day missing in the middle passes every test above.
	want := start
	n := 0
	for _, line := range strings.Split(string(body), "\n") {
		if line == "" || line[0] == '#' {
			continue
		}
		t, err := halfHour(line)
		if err != nil {
			return fmt.Errorf("data line %d: %w", n+1, err)
		}
		if !t.Equal(want) {
			return fmt.Errorf("data line %d is %s, expected %s: a gap or a repeat", n+1, t.Format(time.RFC3339), want.Format(time.RFC3339))
		}
		want = want.Add(30 * time.Minute)
		n++
	}
	return nil
}

func main() {
	var (
		url     = flag.String("url", defaultURL, "GFZ Hp30 series URL")
		dest    = flag.String("dest", "", "Destination directory (default: $IONIS_SOLAR_DATA_DIR)")
		timeout = flag.Duration("timeout", 5*time.Minute, "HTTP timeout")
		minAge  = flag.Duration("min-age", 20*time.Hour, "Do not fetch again if the file on disk is younger (0 = always fetch)")
	)
	flag.Parse()
	dir, err := common.ResolvePath(*dest, "IONIS_SOLAR_DATA_DIR", "dest", "solar raw data directory")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	out := filepath.Join(dir, "gfz_hp30_ap30_complete_series.txt")
	fmt.Printf("solar-hp30-download v%s\n", Version)
	// The unit retries on failure. If the fetch worked and the ingest failed, the retry finds
	// today's file here and goes straight to the ingest: one 44 MB fetch a day, not one per retry.
	if st, err := os.Stat(out); err == nil && *minAge > 0 && time.Since(st.ModTime()) < *minAge {
		fmt.Printf("  %s fetched %s ago (under -min-age %s): not fetching again\n", out, time.Since(st.ModTime()).Round(time.Minute), *minAge)
		return
	}
	fmt.Printf("  GET %s\n", common.SafeURL(*url))
	// Never step back: the new series must end no earlier than the good copy on disk.
	var prevEnd time.Time
	if old, err := os.ReadFile(out); err == nil {
		if e, err := seriesEnd(old); err == nil {
			prevEnd = e
		}
	}
	check := func(body []byte, received time.Time) error {
		if err := coverage(body, received); err != nil {
			return err
		}
		end, _ := seriesEnd(body)
		if end.Before(prevEnd) {
			return fmt.Errorf("series ends %s, before the copy on disk (%s)", end.Format(time.RFC3339), prevEnd.Format(time.RFC3339))
		}
		return nil
	}
	n, err := common.FetchArchiveChecked(*url, out, "Hp30", minBytes, *timeout, userAgent, check)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("  wrote %s (%d bytes)\n", out, n)
}
