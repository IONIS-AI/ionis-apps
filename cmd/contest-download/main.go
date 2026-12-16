// contest-download - Download public Cabrillo logs from contest sites
//
// Supported sources:
//   - CQ contests (cqww.com, cqwpx.com, etc.) — directory-listing index
//   - ARRL contests (contests.arrl.org) — hash-based public log URLs
//
// Good neighbor policy:
//   - Sequential downloads only, zero parallelism
//   - Configurable delay between requests (default 3s)
//   - Honest User-Agent identification
//   - Resume-friendly: skip files that already exist on disk
//   - Index caching via manifest files
//   - Graceful shutdown on Ctrl+C
//
// Build: CGO_ENABLED=0 go build -ldflags="-s -w" -o build/contest-download ./cmd/contest-download

package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Version can be overridden at build time via -ldflags
var Version = "dev"

// Contest defines a contest data source.
type Contest struct {
	Key       string
	Name      string
	BaseURL   string
	Modes     []string // e.g. ["ph","cw"] or nil for single-mode contests
	YearMin   int
	YearMax   int
	IndexType string      // "cq" (directory listing) or "arrl" (hash-based)
	EID       int         // ARRL event ID (only for IndexType "arrl")
	YearIIDs  map[int]int // ARRL year → instance ID (only for IndexType "arrl")
}

var contests = []Contest{
	// === CQ Contests (directory-listing pattern) ===
	{
		Key:       "cq-ww",
		Name:      "CQ WW",
		BaseURL:   "https://cqww.com/publiclogs/",
		Modes:     []string{"ph", "cw"},
		YearMin:   2005,
		YearMax:   2025,
		IndexType: "cq",
	},
	{
		Key:       "cq-wpx",
		Name:      "CQ WPX",
		BaseURL:   "https://cqwpx.com/publiclogs/",
		Modes:     []string{"ph", "cw"},
		YearMin:   2008,
		YearMax:   2025,
		IndexType: "cq",
	},
	{
		Key:       "cq-ww-rtty",
		Name:      "CQ WW RTTY",
		BaseURL:   "https://cqwwrtty.com/publiclogs/",
		Modes:     nil,
		YearMin:   2009,
		YearMax:   2024,
		IndexType: "cq",
	},
	{
		Key:       "cq-wpx-rtty",
		Name:      "CQ WPX RTTY",
		BaseURL:   "https://cqwpxrtty.com/publiclogs/",
		Modes:     nil,
		YearMin:   2012,
		YearMax:   2025,
		IndexType: "cq",
	},
	{
		Key:       "cq-160",
		Name:      "CQ 160",
		BaseURL:   "https://cq160.com/publiclogs/",
		Modes:     []string{"ph", "cw"},
		YearMin:   2022,
		YearMax:   2025,
		IndexType: "cq",
	},
	{
		Key:       "ww-digi",
		Name:      "WW Digi",
		BaseURL:   "https://ww-digi.com/publiclogs/",
		Modes:     nil,
		YearMin:   2019,
		YearMax:   2025,
		IndexType: "cq",
	},

	// === ARRL Contests (hash-based pattern) ===
	{
		Key:       "arrl-dx-cw",
		Name:      "ARRL DX CW",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2025,
		IndexType: "arrl",
		EID:       13,
		YearIIDs:  map[int]int{2018: 82, 2019: 582, 2020: 707, 2021: 960, 2022: 1006, 2023: 1032, 2024: 1059, 2025: 1096},
	},
	{
		Key:       "arrl-dx-ph",
		Name:      "ARRL DX Phone",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2025,
		IndexType: "arrl",
		EID:       14,
		YearIIDs:  map[int]int{2018: 106, 2019: 597, 2020: 709, 2021: 961, 2022: 1007, 2023: 1033, 2024: 1060, 2025: 1097},
	},
	{
		Key:       "arrl-10m",
		Name:      "ARRL 10m",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2024,
		IndexType: "arrl",
		EID:       21,
		YearIIDs:  map[int]int{2018: 135, 2019: 688, 2020: 725, 2021: 988, 2022: 1013, 2023: 1045, 2024: 1073},
	},
	{
		Key:       "arrl-160m",
		Name:      "ARRL 160m",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2024,
		IndexType: "arrl",
		EID:       20,
		YearIIDs:  map[int]int{2018: 164, 2019: 689, 2020: 726, 2021: 989, 2022: 1014, 2023: 1046, 2024: 1074},
	},
	{
		Key:       "arrl-ss-cw",
		Name:      "ARRL SS CW",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2024,
		IndexType: "arrl",
		EID:       17,
		YearIIDs:  map[int]int{2018: 18, 2019: 693, 2020: 719, 2021: 991, 2022: 1016, 2023: 1048, 2024: 1070},
	},
	{
		Key:       "arrl-ss-ph",
		Name:      "ARRL SS Phone",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2024,
		IndexType: "arrl",
		EID:       18,
		YearIIDs:  map[int]int{2018: 54, 2019: 694, 2020: 720, 2021: 992, 2022: 1017, 2023: 1049, 2024: 1071},
	},
	{
		Key:       "arrl-rtty",
		Name:      "ARRL RTTY RU",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2025,
		IndexType: "arrl",
		EID:       6,
		YearIIDs:  map[int]int{2018: 184, 2019: 581, 2020: 705, 2021: 730, 2022: 1004, 2023: 1029, 2024: 1058, 2025: 1095},
	},
	{
		Key:       "arrl-digi",
		Name:      "ARRL Digital",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2022,
		YearMax:   2025,
		IndexType: "arrl",
		EID:       31,
		YearIIDs:  map[int]int{2022: 1023, 2023: 1036, 2024: 1068, 2025: 1100},
	},
	{
		Key:       "iaru-hf",
		Name:      "IARU HF",
		BaseURL:   "https://contests.arrl.org/",
		Modes:     nil,
		YearMin:   2018,
		YearMax:   2025,
		IndexType: "arrl",
		EID:       4,
		YearIIDs:  map[int]int{2018: 202, 2019: 683, 2020: 714, 2021: 997, 2022: 1022, 2023: 1053, 2024: 1064, 2025: 1110},
	},
}

// logLinkRe extracts .log file links from CQ contest index pages.
var logLinkRe = regexp.MustCompile(`href=['"]([^'"]+\.log)['"]`)

// arrlLogRe extracts callsign+hash pairs from ARRL public log pages.
// ARRL moved from hash-based log links to parameter-based ones:
//
//	old: <a href="showpubliclog.php?q=HASH" target="_new">CALLSIGN</a>
//	new: <a href="showpubliclog.php?cn=dxcw&yr=2018&call=2E0CVN" target="_new">CALLSIGN</a>
//
// The old pattern matched zero links against the new pages and reported success
// while downloading nothing — 72 ARRL year-indexes, silently empty. Capturing the
// whole query string instead of one named parameter handles both forms and will
// not need touching if they change the parameter names again.
// ARRL prints its own count on each year index. Holding the parse to that number
// turns "the regex silently matched fewer links than exist" into a hard failure -
// the partial-parse cousin of the zero-parse bug, and just as quiet.
var arrlCountRe = regexp.MustCompile(`Number of logs found[^:]*:\s*([\d,]+)`)

var arrlLogRe = regexp.MustCompile(`showpubliclog\.php\?([^"]+)"[^>]*>([^<]+)</a>`)

// logEntry holds a callsign and optional ARRL hash for manifest storage.
type logEntry struct {
	Callsign string
	Hash     string // ARRL only: the log link's full query string. Empty for CQ.
}

func main() {
	destDir := flag.String("dest", "", "Destination directory (default: $IONIS_CONTEST_LOGS_DIR)")
	contestKey := flag.String("contest", "all", "Contest key (use --list to see options, or 'all')")
	year := flag.Int("year", 0, "Download only this year (0 = all years)")
	mode := flag.String("mode", "", "Download only this mode: ph, cw (empty = all modes)")
	delay := flag.Duration("delay", spacedBy, "Delay between HTTP requests (see spacedBy for why 3s)")
	timeout := flag.Duration("timeout", 60*time.Second, "HTTP request timeout")
	refresh := flag.Bool("refresh", false, "Read every year's listing again, not only the newest two (by hand, about quarterly)")
	recordHeldF := flag.Bool("record-held", false, "Write fetched.tsv lines, without a fetch time, for logs on disk that have none (#78:A); no network")
	dryRun := flag.Bool("dry-run", false, "Fetch indexes and build manifests only, no log downloads")
	listContests := flag.Bool("list", false, "List available contests and exit")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "contest-download v%s — Contest Log Downloader\n\n", Version)
		fmt.Fprintf(os.Stderr, "Usage: %s [flags]\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Downloads public Cabrillo logs from CQ and ARRL contest websites.\n")
		fmt.Fprintf(os.Stderr, "Good neighbor: sequential requests, configurable delay, resume-friendly.\n\n")
		flag.PrintDefaults()
		fmt.Fprintf(os.Stderr, "\nContests:\n")
		printContestTable(os.Stderr)
		fmt.Fprintf(os.Stderr, "\nExamples:\n")
		fmt.Fprintf(os.Stderr, "  contest-download --list\n")
		fmt.Fprintf(os.Stderr, "  contest-download --contest cq-ww --year 2024 --mode cw\n")
		fmt.Fprintf(os.Stderr, "  contest-download --contest arrl-dx-cw --year 2024\n")
		fmt.Fprintf(os.Stderr, "  contest-download --dry-run\n")
		fmt.Fprintf(os.Stderr, "  contest-download --delay 5s\n")
	}

	flag.Parse()

	if v, err := common.ResolvePath(*destDir, "IONIS_CONTEST_LOGS_DIR", "dest", "contest log directory"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	} else {
		*destDir = v
	}

	if *listContests {
		fmt.Printf("contest-download v%s\n\n", Version)
		fmt.Printf("Available contests:\n\n")
		printContestTable(os.Stdout)
		return
	}
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "Error: unexpected argument %q: every option is a flag\n", flag.Arg(0))
		os.Exit(1)
	}

	// The archive root must already exist: made here, a missing mount would become an empty
	// archive on the root filesystem and a full download into it. Folders under it are made.
	if fi, err := os.Stat(*destDir); err != nil || !fi.IsDir() {
		fmt.Fprintf(os.Stderr, "Error: %s is not a directory (not mounted? a new archive is made by hand, once)\n", *destDir)
		os.Exit(1)
	}
	if err := checkArchive(*destDir); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
	unlock, err := lockRun(*destDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
	defer unlock()

	if *recordHeldF {
		if *contestKey != "all" || *year != 0 || *mode != "" {
			fmt.Fprintln(os.Stderr, "Error: -record-held covers the whole archive; -contest, -year and -mode don't apply")
			os.Exit(1)
		}
		os.Exit(recordAllHeld(*destDir))
	}

	held, err := loadWaits(*destDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}

	// Validate --contest flag
	if *contestKey != "all" {
		found := false
		for _, c := range contests {
			if c.Key == *contestKey {
				found = true
				break
			}
		}
		if !found {
			fmt.Fprintf(os.Stderr, "Error: unknown contest %q (use --list to see available contests)\n", *contestKey)
			os.Exit(1)
		}
	}

	// Validate --mode flag
	if *mode != "" && *mode != "ph" && *mode != "cw" {
		fmt.Fprintf(os.Stderr, "Error: invalid mode %q (must be ph or cw)\n", *mode)
		os.Exit(1)
	}

	// Set up graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Fprintf(os.Stderr, "\nInterrupt received, finishing current download...\n")
		cancel()
	}()

	// HTTP client
	client := common.HTTPSClient(*timeout)
	client.CheckRedirect = sameHostRedirects
	// Every request, redirect hops included, goes through the pacer: spacing is kept where the
	// requests are made, not by sleeps at each call site. The pacer applies -timeout itself, after
	// its wait, so the wait never eats the time the server has to answer.
	client.Transport = &pacer{next: client.Transport, gap: *delay, timeout: *timeout}
	client.Timeout = 0

	// Banner
	fmt.Printf("contest-download v%s\n", Version)
	fmt.Printf("User-Agent: %s\n", userAgent)
	fmt.Printf("Delay: %v between requests\n", *delay)
	fmt.Printf("Destination: %s\n", *destDir)
	if *dryRun {
		fmt.Printf("Mode: dry-run (manifests only, no log downloads)\n")
	}
	fmt.Println()

	// Build work list
	type workItem struct {
		contest Contest
		year    int
		mode    string // "ph", "cw", or "" for single-mode
		subdir  string // e.g. "2024cw" or "2024"
	}

	var work []workItem
	discoveryFailed := 0
	waited := 0
	recentFrom := map[string]int{} // series -> the oldest of its newest recentYears published years
	for _, c := range contests {
		if *contestKey != "all" && c.Key != *contestKey {
			continue
		}
		if until, ok := held[hostOf(c.BaseURL)]; ok && time.Now().Before(until) {
			fmt.Printf("  %s: %s asked us to wait until %s; not asked this run\n", c.Name, hostOf(c.BaseURL), until.Format(time.RFC3339))
			waited++
			continue
		}
		// Ask the site what it publishes rather than trusting a hardcoded ceiling.
		// c is a range copy, so reassigning YearIIDs here is local to this pass.
		var years []int
		var folders []workDir
		if c.IndexType == "arrl" {
			discovered, derr := discoverARRLYears(ctx, client, c)
			if w := (*waitError)(nil); errors.As(derr, &w) {
				held.note(*destDir, w)
				fmt.Printf("  %s: %v\n", c.Name, w)
				waited++
				continue
			}
			if derr != nil {
				fmt.Printf("  WARNING: %s: instance-ID discovery failed (%v) - using the built-in map\n", c.Name, derr)
				discovered = c.YearIIDs
				discoveryFailed++
			}
			c.YearIIDs = discovered
			for y := range discovered {
				years = append(years, y)
			}
			sort.Ints(years)
			for _, y := range years {
				folders = append(folders, workDir{year: y, subdir: fmt.Sprintf("%d", y)})
			}
		} else {
			// The site's public-logs page links each year it publishes; nothing is guessed.
			page, err := httpGet(ctx, client, c.BaseURL)
			if w := (*waitError)(nil); errors.As(err, &w) {
				held.note(*destDir, w)
				fmt.Printf("  %s: %v\n", c.Name, w)
				waited++
				continue
			}
			if err != nil {
				fmt.Printf("  WARNING: %s: %s: %v\n", c.Name, c.BaseURL, err)
				discoveryFailed++
			} else {
				folders = cqFolders(page, c)
				if len(folders) == 0 {
					// A page that links no year is a page that changed, not a series with none.
					fmt.Printf("  WARNING: %s: %s links no year folders - the page has changed\n", c.Name, c.BaseURL)
					discoveryFailed++
				}
				for _, f := range folders {
					if len(years) == 0 || years[len(years)-1] != f.year {
						years = append(years, f.year)
					}
				}
			}
		}
		if len(years) > 0 {
			fmt.Printf("  %s: site publishes %d-%d (%d years)\n", c.Name, years[0], years[len(years)-1], len(years))
		} else {
			fmt.Printf("  WARNING: %s: no published years discovered\n", c.Name)
			discoveryFailed++
		}

		recentFrom[c.Key] = oldestRecent(years)
		for _, f := range folders {
			if *year != 0 && f.year != *year {
				continue
			}
			if *mode != "" && f.mode != *mode {
				continue
			}
			work = append(work, workItem{contest: c, year: f.year, mode: f.mode, subdir: f.subdir})
		}
	}

	if len(work) == 0 {
		fmt.Println("No matching contest/year/mode combinations found.")
		if err := held.save(*destDir); err != nil {
			fmt.Fprintf(os.Stderr, "Error: saving %s: %v\n", waitsFile, err)
			os.Exit(1)
		}
		if waited > 0 {
			fmt.Printf("  Told to wait: %d time(s): nothing was asked of that site, so this is not \"up to date\"\n", waited)
			os.Exit(1)
		}
		// Returning here used to skip the summary and exit 0. If discovery failed
		// for every source, "nothing to do" and "we could not find out what to do"
		// looked identical to a scheduler, which is the failure this whole exercise
		// is about.
		if discoveryFailed > 0 {
			fmt.Printf("  Discovery failures: %d - the empty work list is NOT evidence there is nothing to fetch\n", discoveryFailed)
			os.Exit(1)
		}
		return
	}

	// Totals across all work items
	var totalDownloaded, totalSkipped, totalFailed, totalRemaining, totalNotServed int

	for _, w := range work {
		if ctx.Err() != nil {
			break
		}
		if until, ok := held[hostOf(w.contest.BaseURL)]; ok && time.Now().Before(until) {
			continue // told to wait during this run
		}

		contestDir := filepath.Join(*destDir, w.contest.Key, w.subdir)
		if err := mkdirShared(contestDir); err != nil {
			fmt.Fprintf(os.Stderr, "Error: cannot create %s: %v\n", contestDir, err)
			totalFailed++
			continue
		}

		fmt.Printf("=== %s %s ===\n", w.contest.Key, w.subdir)

		// Phase 1: Get or load manifest
		manifestPath := filepath.Join(contestDir, "manifest.txt")
		var entries []logEntry

		existing, merr := readManifest(manifestPath)
		if errors.Is(merr, os.ErrPermission) {
			// Unreadable is not missing: re-asking the site for an old listing would hide it.
			fmt.Fprintf(os.Stderr, "  ERROR: %v\n", merr)
			totalFailed++
			continue
		}
		listingRead := readListing(w.year, recentFrom[w.contest.Key], merr == nil && len(existing) > 0, *refresh)
		if !listingRead {
			entries = existing
			fmt.Printf("  Listing saved: %d logs (older than the newest %d years; -refresh reads it again)\n", len(entries), recentYears)
		}

		if entries == nil {
			var fetched []logEntry
			var err error

			switch w.contest.IndexType {
			case "arrl":
				iid := w.contest.YearIIDs[w.year]
				indexURL := fmt.Sprintf("%spubliclogs.php?eid=%d&iid=%d", w.contest.BaseURL, w.contest.EID, iid)
				fmt.Printf("  Fetching index: %s\n", indexURL)
				fetched, err = fetchARRLIndex(ctx, client, indexURL)
			default: // "cq"
				indexURL := w.contest.BaseURL + w.subdir + "/"
				fmt.Printf("  Fetching index: %s\n", indexURL)
				fetched, err = fetchCQIndex(ctx, client, indexURL)
			}

			if w := (*waitError)(nil); errors.As(err, &w) {
				held.note(*destDir, w)
				fmt.Printf("  %v\n", w)
				waited++
				continue
			}
			if err != nil {
				fmt.Printf("  WARNING: index fetch failed: %v (skipping)\n", err)
				fmt.Println()
				totalFailed++
				continue
			}

			// A 200 that yields zero entries is a parser that no longer matches
			// the page, not a contest with no logs. Treating those as success is
			// how 72 ARRL year-indexes reported "Downloaded: 0, Failed: 0" while
			// the site was advertising 3,968 logs apiece.
			if len(fetched) == 0 {
				fmt.Printf("  ERROR: index returned 200 but parsed 0 log links - parser likely stale for this site\n")
				fmt.Println()
				totalFailed++
				continue
			}

			entries = fetched
			fmt.Printf("  %d logs found\n", len(entries))

			// A new listing makes the folder's known 404s stale, dry run or not.
			if err := os.Remove(filepath.Join(contestDir, notServedFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
				fmt.Fprintf(os.Stderr, "  ERROR: %v\n", err)
				totalFailed++
			}
			if err := writeManifest(manifestPath, entries); err != nil {
				// The reconcile table would show the old listing as the latest: a failure.
				fmt.Fprintf(os.Stderr, "  ERROR: cannot save the listing: %v\n", err)
				totalFailed++
			}

		}

		if len(entries) == 0 {
			fmt.Printf("  No logs to download\n")
			fmt.Println()
			continue
		}

		if *dryRun {
			fmt.Println()
			continue
		}

		// Phase 2: Download logs
		// A log the site answered 404 for isn't asked again until its listing is read again: an
		// unchanged listing can't have changed the answer.
		knownNotServed, err := notServedNames(contestDir, listingRead)
		if err != nil {
			fmt.Fprintf(os.Stderr, "  Error: %v\n", err)
			totalFailed++
			continue
		}
		downloaded, skipped, failed := 0, 0, 0
		for i, e := range entries {
			if ctx.Err() != nil {
				remaining := len(entries) - i
				totalRemaining += remaining
				fmt.Printf("  [%*d/%d] %s — interrupted (Ctrl+C)\n",
					countWidth(len(entries)), i+1, len(entries), e.Callsign+".log")
				break
			}

			logFile := filepath.Join(contestDir, e.Callsign+".log")

			// Resume: skip if file already exists
			if _, err := os.Stat(logFile); err == nil {
				skipped++
				continue
			}
			if knownNotServed[e.Callsign+".log"] {
				totalNotServed++
				continue
			}

			// Construct download URL based on index type
			var logURL string
			switch w.contest.IndexType {
			case "arrl":
				logURL = w.contest.BaseURL + "showpubliclog.php?" + e.Hash
			default:
				logURL = w.contest.BaseURL + w.subdir + "/" + e.Callsign + ".log"
			}

			size, err := fetchLog(ctx, client, logURL, logFile, time.Now)
			if w := (*waitError)(nil); errors.As(err, &w) {
				held.note(*destDir, w)
				fmt.Printf("  %v; the rest of this folder waits\n", w)
				waited++
				totalRemaining += len(entries) - i
				break
			}
			if errors.Is(err, errNotServed) {
				fmt.Printf("  [%*d/%d] %s: %v\n", countWidth(len(entries)), i+1, len(entries), e.Callsign+".log", err)
				totalNotServed++
				if err := noteNotServed(contestDir, e.Callsign+".log"); err != nil {
					fmt.Fprintf(os.Stderr, "  Error: %v\n", err)
					failed++
				}
			} else if err != nil {
				fmt.Printf("  [%*d/%d] %s FAILED: %v\n",
					countWidth(len(entries)), i+1, len(entries), e.Callsign+".log", err)
				failed++
			} else {
				fmt.Printf("  [%*d/%d] %s (%s) OK\n",
					countWidth(len(entries)), i+1, len(entries), e.Callsign+".log", formatBytes(size))
				downloaded++
			}

		}

		totalDownloaded += downloaded
		totalSkipped += skipped
		totalFailed += failed

		fmt.Println()
	}

	// Summary
	fmt.Println("Summary:")
	fmt.Printf("  Downloaded: %d logs\n", totalDownloaded)
	fmt.Printf("  Skipped:    %d (already on disk)\n", totalSkipped)
	fmt.Printf("  Failed:     %d\n", totalFailed)
	fmt.Printf("  Not served: %d (listed, but the site answers 404: its state, not a failure)\n", totalNotServed)
	if totalRemaining > 0 {
		fmt.Printf("  Remaining:  %d\n", totalRemaining)
		fmt.Println("  Run again to resume.")
	}

	if discoveryFailed > 0 {
		fmt.Printf("  Discovery failures: %d (a series fell back to the built-in map or found nothing)\n", discoveryFailed)
	}
	if waited > 0 {
		fmt.Printf("  Told to wait: %d time(s); saved in %s, so the next run honours it\n", waited, waitsFile)
	}
	if err := held.save(*destDir); err != nil {
		fmt.Fprintf(os.Stderr, "Error: saving %s: %v\n", waitsFile, err)
		os.Exit(1)
	}
	if totalFailed > 0 || discoveryFailed > 0 || waited > 0 {
		os.Exit(1)
	}
}

// recordAllHeld runs recordHeld on every <series>/<folder> under dest.
func recordAllHeld(dest string) int {
	dirs, err := logFolders(dest)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 1
	}
	total := 0
	for _, d := range dirs {
		n, err := recordHeld(d, time.Now())
		total += n
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %s: %v\n", d, err)
			return 1
		}
	}
	fmt.Printf("Recorded %d logs held before arrivals were recorded\n", total)
	return 0
}

// fetchCQIndex fetches a CQ-style directory listing and extracts .log links.
// ---------------------------------------------------------------------------
// Year discovery
//
// Every source used to carry a hardcoded YearMax, and every ARRL source a
// hand-written map of per-year instance IDs. Both were a standing promise to
// edit this file every January. Nobody did, and nothing measured the result:
// cq-ww stopped at 2016 while cqww.com went on publishing through 2025, and
// iaru-hf stopped at 2021 even though its instance IDs were already sitting in
// the map. Thirty-two year-sets went missing that way, roughly 115M QSOs.
//
// The sites already know what they publish. Ask them.
// ---------------------------------------------------------------------------

var arrlIIDRe = regexp.MustCompile(`iid=(\d+)[^>]*>\s*([^<]*?(20\d{2})[^<]*?)<`)

// discoverARRLYears reads an event's public-logs page and returns year -> instance ID.
func discoverARRLYears(ctx context.Context, client *http.Client, c Contest) (map[int]int, error) {
	url := fmt.Sprintf("%spubliclogs.php?eid=%d", c.BaseURL, c.EID)
	body, err := httpGet(ctx, client, url)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", url, err)
	}
	out := make(map[int]int)
	for _, m := range arrlIIDRe.FindAllSubmatch(body, -1) {
		iid, err1 := strconv.Atoi(string(m[1]))
		yr, err2 := strconv.Atoi(string(m[3]))
		if err1 != nil || err2 != nil || yr < 1990 || yr > 2100 {
			continue
		}
		// Keep the lowest iid per year: a page can link the same instance more
		// than once, and the first occurrence is the canonical results link.
		if prev, ok := out[yr]; !ok || iid < prev {
			out[yr] = iid
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no instance IDs found", url)
	}
	return out, nil
}

func fetchCQIndex(ctx context.Context, client *http.Client, url string) ([]logEntry, error) {
	body, err := httpGet(ctx, client, url)
	if err != nil {
		return nil, err
	}
	return parseCQIndex(body), nil
}

// parseCQIndex extracts .log filenames from HTML directory listing.
func parseCQIndex(html []byte) []logEntry {
	matches := logLinkRe.FindAllSubmatch(html, -1)
	seen := make(map[string]bool, len(matches))
	var entries []logEntry

	for _, m := range matches {
		filename := string(m[1])
		filename = filepath.Base(filename)
		cs := strings.TrimSuffix(filename, ".log")
		cs = strings.ToLower(cs)
		if cs != "" && !seen[cs] {
			seen[cs] = true
			entries = append(entries, logEntry{Callsign: cs})
		}
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Callsign < entries[j].Callsign
	})
	return entries
}

// fetchARRLIndex fetches an ARRL public logs page and extracts callsign+hash pairs.
func fetchARRLIndex(ctx context.Context, client *http.Client, url string) ([]logEntry, error) {
	body, err := httpGet(ctx, client, url)
	if err != nil {
		return nil, err
	}
	entries := parseARRLIndex(body)
	if want := arrlAdvertisedCount(body); want >= 0 && len(entries) != want {
		return nil, fmt.Errorf("index advertises %d logs but parsed %d - parser is stale or partial", want, len(entries))
	}
	return entries, nil
}

// parseARRLIndex extracts callsign and hash pairs from ARRL HTML.
// Format: showpubliclog.php?q=HASH" target="_new">CALLSIGN</a>
// arrlAdvertisedCount returns the log count the index page states, or -1.
func arrlAdvertisedCount(html []byte) int {
	m := arrlCountRe.FindSubmatch(html)
	if m == nil {
		return -1
	}
	n, err := strconv.Atoi(strings.ReplaceAll(string(m[1]), ",", ""))
	if err != nil {
		return -1
	}
	return n
}

func parseARRLIndex(html []byte) []logEntry {
	matches := arrlLogRe.FindAllSubmatch(html, -1)
	seen := make(map[string]bool, len(matches))
	var entries []logEntry

	for _, m := range matches {
		hash := strings.ReplaceAll(string(m[1]), "&amp;", "&")
		callsign := strings.TrimSpace(string(m[2]))
		callsign = strings.ToLower(callsign)
		// Normalize callsign for filename safety (replace / with -)
		callsign = strings.ReplaceAll(callsign, "/", "-")
		if callsign != "" && !seen[callsign] {
			seen[callsign] = true
			entries = append(entries, logEntry{Callsign: callsign, Hash: hash})
		}
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Callsign < entries[j].Callsign
	})
	return entries
}

// httpGet performs a GET request and returns the response body.
func httpGet(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", userAgent)

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP GET: %w", err)
	}
	defer resp.Body.Close()

	if w := askedToWait(resp, time.Now()); w != nil {
		return nil, w
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, resp.Status)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}

	return body, nil
}

// writeManifest writes log entries to a manifest file.
// CQ entries: one callsign per line.
// ARRL entries: callsign<tab>hash per line.
func writeManifest(path string, entries []logEntry) error {
	tmpPath := path + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return err
	}

	w := bufio.NewWriter(f)
	for _, e := range entries {
		if e.Hash != "" {
			fmt.Fprintf(w, "%s\t%s\n", e.Callsign, e.Hash)
		} else {
			fmt.Fprintln(w, e.Callsign)
		}
	}
	err = w.Flush()
	if err == nil {
		// Readable by both accounts whatever this one's umask: the weekly run and a run by hand
		// read each other's listings, and the reconciliation reads them all.
		err = f.Chmod(0o664)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmpPath)
		return err
	}

	return os.Rename(tmpPath, path)
}

// readManifest reads log entries from an existing manifest file.
// Supports both formats: "callsign" and "callsign\thash".
func readManifest(path string) ([]logEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var entries []logEntry
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "\t", 2)
		e := logEntry{Callsign: parts[0]}
		if len(parts) == 2 {
			e.Hash = parts[1]
			// Manifests written before ARRL moved to parameter-based links hold a
			// bare hash. Reusing one would build showpubliclog.php?<hash>, which
			// 404s for every log in the year. Discard the cache and re-fetch.
			if e.Hash != "" && !strings.Contains(e.Hash, "=") {
				return nil, fmt.Errorf("manifest predates the ARRL URL change (bare hash %q) - delete it to re-fetch", e.Hash)
			}
		}
		entries = append(entries, e)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return entries, nil
}

// printContestTable prints the contest list in a formatted table.
func printContestTable(w io.Writer) {
	for _, c := range contests {
		modes := "(single mode)"
		if len(c.Modes) > 0 {
			modes = strings.Join(c.Modes, ", ")
		}
		src := "CQ"
		if c.IndexType == "arrl" {
			src = "ARRL"
		}
		fmt.Fprintf(w, "  %-16s %-14s %-6s modes: %-14s years: %d–%d\n",
			c.Key, c.Name, src, modes, c.YearMin, c.YearMax)
	}
}

// countWidth returns the number of digits needed to display n.
func countWidth(n int) int {
	if n <= 0 {
		return 1
	}
	w := 0
	for n > 0 {
		w++
		n /= 10
	}
	return w
}

// formatBytes returns a human-readable byte size.
func formatBytes(b int64) string {
	switch {
	case b >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(b)/float64(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(b)/float64(1<<10))
	default:
		return fmt.Sprintf("%d B", b)
	}
}
