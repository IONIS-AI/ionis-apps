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
	"strings"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
)

var Version = "dev"

const (
	defaultURL = "https://kp.gfz.de/app/files/Hp30_ap30_complete_series.txt"
	userAgent  = "ionis-solar-hp30-download/1.0 (+https://github.com/IONIS-AI/ionis-apps; KI7MT sovereign AI lab)"
	// ~44 MB. Under 16 MB is an error page, a redirect page or a truncated transfer.
	minBytes = 16 << 20
)

// coverage refuses a series that does not run from 1985-01-01 to within three days of the fetch:
// a 200 that stops early passes every size and header test, and loaded it would replace bronze
// with less and withdraw the rest from the versions.
func coverage(body []byte, received time.Time) error {
	var first, last string
	for _, line := range strings.Split(string(body), "\n") {
		if line == "" || line[0] == '#' {
			continue
		}
		if first == "" {
			first = line
		}
		last = line
	}
	day := func(line string) (time.Time, error) {
		f := strings.Fields(line)
		if len(f) < 3 {
			return time.Time{}, fmt.Errorf("not a data line: %q", line)
		}
		return time.Parse("2006 01 02", fmt.Sprintf("%s %02s %02s", f[0], f[1], f[2]))
	}
	start, err := day(first)
	if err != nil {
		return fmt.Errorf("first line: %w", err)
	}
	end, err := day(last)
	if err != nil {
		return fmt.Errorf("last line (a truncated transfer?): %w", err)
	}
	if !start.Equal(time.Date(1985, 1, 1, 0, 0, 0, 0, time.UTC)) {
		return fmt.Errorf("series starts %s, not 1985-01-01", start.Format("2006-01-02"))
	}
	if received.UTC().Sub(end) > 3*24*time.Hour {
		return fmt.Errorf("series ends %s, more than 3 days before the fetch: cut short", end.Format("2006-01-02"))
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
	fmt.Printf("  GET %s\n", *url)
	n, err := common.FetchArchiveChecked(*url, out, "Hp30", minBytes, *timeout, userAgent, coverage)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("  wrote %s (%d bytes)\n", out, n)
}
