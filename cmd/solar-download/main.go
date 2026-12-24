// solar-download - Download solar flux data from NOAA and SIDC
//
// Data sources:
//   - SIDC SILSO: Daily sunspot numbers from Royal Observatory of Belgium
//   - NOAA SWPC: Solar cycle indices from Space Weather Prediction Center
//
// Build: CGO_ENABLED=0 go build -ldflags="-s -w" -o build/solar-download ./cmd/solar-download

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/solarparse"
)

// Version can be overridden at build time via -ldflags
var Version = "dev"

// DataSource defines a solar data source
type DataSource struct {
	Name     string
	URL      string
	Filename string
	Desc     string
}

var sources = []DataSource{
	{
		Name:     "sidc_daily",
		URL:      "https://www.sidc.be/SILSO/DATA/SN_d_tot_V2.0.csv",
		Filename: "sidc_ssn_daily.csv",
		Desc:     "SIDC daily sunspot numbers (1818-present)",
	},
	{
		Name:     "sidc_monthly",
		URL:      "https://www.sidc.be/SILSO/DATA/SN_m_tot_V2.0.csv",
		Filename: "sidc_ssn_monthly.csv",
		Desc:     "SIDC monthly sunspot numbers (1749-present)",
	},
	{
		Name:     "noaa_sfi",
		URL:      "https://services.swpc.noaa.gov/json/solar-cycle/observed-solar-cycle-indices.json",
		Filename: "sfi_daily_flux.txt",
		Desc:     "NOAA solar cycle indices (F10.7 flux, SSN)",
	},
	{
		Name:     "noaa_predicted",
		URL:      "https://services.swpc.noaa.gov/json/solar-cycle/predicted-solar-cycle.json",
		Filename: "sfi_predicted.json",
		Desc:     "NOAA predicted solar cycle",
	},
	{
		Name:     "penticton_daily",
		URL:      "https://www.spaceweather.gc.ca/forecast-prevision/solar-solaire/solarflux/sx-5-flux-en.php?type=d",
		Filename: "penticton_flux.txt",
		Desc:     "Penticton 10.7cm daily flux",
	},
	// Solar Flux (Live)
	{
		Name:     "noaa_sfi_summary",
		URL:      "https://services.swpc.noaa.gov/products/summary/10cm-flux.json",
		Filename: "noaa_solar_flux.json",
		Desc:     "NOAA 10.7cm solar flux summary (live)",
	},
	{
		Name:     "noaa_sfi_30day",
		URL:      "https://services.swpc.noaa.gov/products/10cm-flux-30-day.json",
		Filename: "noaa_sfi_30day.json",
		Desc:     "NOAA 10.7cm solar flux (30-day history)",
	},
	// Geomagnetic indices (Earth Response)
	{
		Name:     "noaa_kp",
		URL:      "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json",
		Filename: "noaa_kp_index.json",
		Desc:     "NOAA planetary K-index (3-hourly geomagnetic)",
	},
	// X-Ray flux (Radio Blackouts)
	{
		Name:     "goes_xray",
		URL:      "https://services.swpc.noaa.gov/json/goes/primary/xrays-6-hour.json",
		Filename: "goes_xray_flux.json",
		Desc:     "GOES X-ray flux (6-hour rolling window)",
	},
}

// minNOAAKp is the fewest readings a NOAA Kp response may hold to be kept: the 7-day window is
// 56 to 64 three-hour readings. A shorter one is a partial response, and kept it would read as
// the rest of the window withdrawn.
const minNOAAKp = 48

// checkBody refuses a body that cannot be what the file holds, before it is kept: any .json must
// parse, and NOAA's Kp must be a whole window solar-versions can read. Nulls are allowed: they
// are NOAA's to send, the versions record them, and solar-live-update refuses a last reading
// without Kp or a_running itself, as it always has.
func checkBody(name string, body []byte) error {
	if strings.HasSuffix(name, ".json") && !json.Valid(body) {
		return fmt.Errorf("%s: not valid JSON (%d bytes)", name, len(body))
	}
	if name == "noaa_kp_index.json" {
		rows, err := solarparse.ParseNOAAKp(body)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if len(rows) < minNOAAKp {
			return fmt.Errorf("%s: %d readings, fewer than %d: a partial window", name, len(rows), minNOAAKp)
		}
		if last := rows[len(rows)-1]; last.ParseErr != "" {
			return fmt.Errorf("%s: the last reading cannot be read: %s", name, last.ParseErr)
		}
		// solar-versions refuses a copy with one time twice, and would stop at it.
		seen := map[time.Time]bool{}
		for _, r := range rows {
			if r.ParseErr == "" && seen[r.T] {
				return fmt.Errorf("%s: %s appears twice", name, r.T.Format(time.RFC3339))
			}
			seen[r.T] = true
		}
	}
	return nil
}

func downloadFile(url, destPath string, timeout time.Duration) error {
	client := common.HTTPSClient(timeout)

	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	// Identifies us to each provider, and names the collector, with its version, in each receipt.
	req.Header.Set("User-Agent", "ionis-solar-download/"+Version+" (+https://github.com/IONIS-AI/ionis-apps)")
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("HTTP GET failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, resp.Status)
	}

	// A temp file of this run's own, so an overlapping run can't swap the bytes kept below.
	f, err := os.CreateTemp(filepath.Dir(destPath), filepath.Base(destPath)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create file failed: %w", err)
	}
	tmpPath := f.Name()
	if err := f.Chmod(0o644); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("chmod failed: %w", err)
	}

	n, err := io.Copy(f, resp.Body)
	f.Close()
	received := time.Now() // the receipt: after the body, never before the request

	if err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("download failed: %w", err)
	}

	// Kept for good first, from this run's own bytes, with the server's Last-Modified (the
	// publication time); unchanged content is not kept again. Then the live copy is replaced.
	body, err := os.ReadFile(tmpPath)
	if err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("re-read for history: %w", err)
	}
	// A 200 that is not the data (an error page, a changed shape) is not kept: in the history
	// it would be a copy every later reader has to step around. It still replaces the live file,
	// as it always has, so solar-live-update refuses it instead of republishing the last good
	// values under a new time (it ignores this program's exit status).
	if err := checkBody(filepath.Base(destPath), body); err != nil {
		fmt.Printf("  NOTE not kept in history: %v\n", err)
	} else if _, err := common.KeepFetch(filepath.Dir(destPath), filepath.Base(destPath), url, resp, body, received); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("keeping the fetch (the current copy is untouched): %w", err)
	}

	// Atomic rename
	if err := os.Rename(tmpPath, destPath); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("rename failed: %w", err)
	}

	fmt.Printf("  Downloaded %s (%d bytes)\n", filepath.Base(destPath), n)
	return nil
}

func main() {
	destDir := flag.String("dest", "", "Destination directory (default: $IONIS_SOLAR_DATA_DIR)")
	timeout := flag.Duration("timeout", 60*time.Second, "HTTP timeout per download")
	listSources := flag.Bool("list", false, "List available data sources")
	source := flag.String("source", "all", "Source to download (or 'all')")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "solar-download v%s - Solar Data Downloader\n\n", Version)
		fmt.Fprintf(os.Stderr, "Usage: %s [OPTIONS]\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Downloads solar flux data from NOAA and SIDC sources.\n\n")
		flag.PrintDefaults()
		fmt.Fprintf(os.Stderr, "\nData Sources:\n")
		for _, s := range sources {
			fmt.Fprintf(os.Stderr, "  %-15s %s\n", s.Name, s.Desc)
		}
	}

	flag.Parse()

	if v, err := common.ResolvePath(*destDir, "IONIS_SOLAR_DATA_DIR", "dest", "solar raw data directory"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	} else {
		*destDir = v
	}

	if *listSources {
		fmt.Printf("Available solar data sources:\n\n")
		for _, s := range sources {
			fmt.Printf("  %-15s %s\n", s.Name, s.Desc)
			fmt.Printf("                  URL: %s\n", s.URL)
			fmt.Printf("                  File: %s\n\n", s.Filename)
		}
		return
	}

	fmt.Println("=========================================================")
	fmt.Printf("Solar Download v%s\n", Version)
	fmt.Println("=========================================================")
	fmt.Printf("Destination: %s\n", *destDir)
	fmt.Printf("Timeout:     %v\n", *timeout)
	fmt.Println()

	// Create destination directory
	if err := os.MkdirAll(*destDir, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "Error: Cannot create directory: %v\n", err)
		os.Exit(1)
	}

	startTime := time.Now()
	downloaded := 0
	failed := 0

	for _, src := range sources {
		if *source != "all" && *source != src.Name {
			continue
		}

		destPath := filepath.Join(*destDir, src.Filename)
		fmt.Printf("[%s] Downloading from %s...\n", src.Name, src.URL)

		if err := downloadFile(src.URL, destPath, *timeout); err != nil {
			fmt.Printf("  ERROR: %v\n", err)
			failed++
		} else {
			downloaded++
		}
	}

	elapsed := time.Since(startTime)

	fmt.Println()
	fmt.Println("=========================================================")
	fmt.Println("Download Summary")
	fmt.Println("=========================================================")
	fmt.Printf("Downloaded: %d files\n", downloaded)
	fmt.Printf("Failed:     %d files\n", failed)
	fmt.Printf("Elapsed:    %v\n", elapsed.Round(time.Millisecond))
	fmt.Println("=========================================================")

	if failed > 0 {
		os.Exit(1)
	}
}
