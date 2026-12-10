// pota-spots - Parks on the Air spot ingestion into ClickHouse
//
// Source: https://api.pota.app/spot/activator (public, no account required)
// Format: JSON array of objects, one current spot per activator, with
// frequency in kHz and a UTC timestamp without a zone suffix.
//
// The feed is a snapshot. Spots replaced or expired between polls can be
// missed, and past snapshots cannot be backfilled from this endpoint. Spots
// show reported operating frequencies and modes. POTA's public QSO counts
// are grouped by mode and come from a separate source.
//
// POTA states no request limit and is volunteer-run. Polling every two
// minutes makes 720 requests per day, one per run, well below the request
// rate of a POTA spotting page or QG DX Cluster's pota node. If POTA asks
// us to wait via Retry-After, the wait (clamped to between one minute and one
// hour) is written to the state directory, and every run until it passes exits
// at once without a request: the timer keeps firing, POTA hears nothing. A bare
// 503 is an outage, not a limit, and only fails that run.
// ReplacingMergeTree collapses repeated snapshots of the same spot ID.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/bands"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/rawsave"
)

var Version = "dev"

const (
	spotURL         = "https://api.pota.app/spot/activator"
	httpTimeout     = 15 * time.Second
	maxResponseSize = 4 << 20
	spotTimeLayout  = "2006-01-02T15:04:05"
	// The fleet's Retry-After clamp: never sooner than a minute, never longer than an hour.
	minRetryAfter = time.Minute
	maxRetryAfter = time.Hour
	notBeforeFile = "pota-spots.not-before"
)

// retryAfterError is POTA asking us to wait: a 429 or 503 carrying Retry-After.
type retryAfterError struct {
	status int
	raw    string
	wait   time.Duration
}

func (e *retryAfterError) Error() string {
	return fmt.Sprintf("HTTP %d, Retry-After: %q", e.status, e.raw)
}

// retryAfterWait reads a Retry-After value, seconds or an HTTP date, and clamps it.
func retryAfterWait(raw string, now time.Time) time.Duration {
	wait := minRetryAfter
	if seconds, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
		wait = time.Duration(seconds) * time.Second
	} else if when, err := http.ParseTime(raw); err == nil {
		wait = when.Sub(now)
	}
	return min(max(wait, minRetryAfter), maxRetryAfter)
}

// waitingUntil returns the time POTA asked us to wait until, if it is still in the future.
func waitingUntil(stateDir string, now time.Time) (time.Time, bool) {
	data, err := os.ReadFile(filepath.Join(stateDir, notBeforeFile))
	if err != nil {
		return time.Time{}, false
	}
	until, err := time.Parse(time.RFC3339, strings.TrimSpace(string(data)))
	if err != nil || !now.Before(until) || until.Sub(now) > maxRetryAfter {
		return time.Time{}, false
	}
	return until, true
}

func recordWait(stateDir string, until time.Time) error {
	path := filepath.Join(stateDir, notBeforeFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(until.UTC().Format(time.RFC3339)+"\n"), 0o640); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

type spot struct {
	id           uint64
	time         time.Time
	frequencyKHz float64
	band         int32
	bandName     string
	activator    string
	mode         string
	reference    string
	parkName     string
	locationDesc string
	grid6        string
	spotter      string
	source       string
	comments     string
}

type skipCounts struct {
	id, frequency, frequencyRange, time int
}

func fetchSpots(ctx context.Context, url string) ([]byte, error) {
	client := &http.Client{
		Timeout: httpTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "ionis-pota-spots/"+Version)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		retryAfter := resp.Header.Get("Retry-After")
		if retryAfter != "" && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable) {
			return nil, &retryAfterError{status: resp.StatusCode, raw: retryAfter, wait: retryAfterWait(retryAfter, time.Now())}
		}
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseSize+1))
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if len(data) > maxResponseSize {
		return nil, fmt.Errorf("response exceeds 4 MiB")
	}
	return data, nil
}

func parseSpots(data []byte) ([]spot, skipCounts, error) {
	// Keep the object fields raw so the type of a single field cannot make
	// an otherwise well-formed response fail.
	var objects []map[string]json.RawMessage
	var skipped skipCounts
	if err := json.Unmarshal(data, &objects); err != nil {
		return nil, skipped, fmt.Errorf("expected a JSON array of objects: %w", err)
	}
	if objects == nil {
		return nil, skipped, fmt.Errorf("expected a JSON array of objects, got null")
	}
	rows := make([]spot, 0, len(objects))
	for i, obj := range objects {
		if obj == nil {
			return nil, skipCounts{}, fmt.Errorf("expected an object at array index %d, got null", i)
		}
		var id uint64
		if err := json.Unmarshal(obj["spotId"], &id); err != nil || id == 0 {
			skipped.id++
			continue
		}
		freq, err := strconv.ParseFloat(strings.TrimSpace(jsonString(obj["frequency"])), 64)
		if err != nil || math.IsNaN(freq) || math.IsInf(freq, 0) {
			skipped.frequency++
			continue
		}
		if freq < 1000 || freq > 450000 {
			skipped.frequencyRange++
			continue
		}
		when, err := time.Parse(spotTimeLayout, jsonString(obj["spotTime"]))
		// ClickHouse DateTime stores unsigned Unix seconds.
		if err != nil || when.Unix() < 0 || when.Unix() > math.MaxUint32 {
			skipped.time++
			continue
		}
		band, bandName := bands.GetBand(freq / 1000) // GetBand takes MHz.
		rows = append(rows, spot{
			id:           id,
			time:         when,
			frequencyKHz: freq,
			band:         band,
			bandName:     bandName,
			activator:    cappedString(obj["activator"], 20),
			mode:         cappedString(obj["mode"], 16),
			reference:    cappedString(obj["reference"], 16),
			parkName:     cappedString(obj["name"], 256),
			locationDesc: cappedString(obj["locationDesc"], 64),
			grid6:        cappedString(obj["grid6"], 6),
			spotter:      cappedString(obj["spotter"], 20),
			source:       cappedString(obj["source"], 64),
			comments:     cappedString(obj["comments"], 256),
		})
	}
	return rows, skipped, nil
}

func jsonString(raw json.RawMessage) string {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return value
}

func cappedString(raw json.RawMessage, limit int) string {
	value := jsonString(raw)
	if len(value) <= limit {
		return value
	}
	for !utf8.RuneStart(value[limit]) {
		limit--
	}
	return value[:limit]
}

func spotInput(rows []spot) proto.Input {
	var id proto.ColUInt64
	var when proto.ColDateTime
	var frequency proto.ColFloat64
	var band proto.ColInt32
	var activator, reference, parkName, grid6, spotter, comments proto.ColStr
	bandName := new(proto.ColStr).LowCardinality()
	mode := new(proto.ColStr).LowCardinality()
	locationDesc := new(proto.ColStr).LowCardinality()
	source := new(proto.ColStr).LowCardinality()
	for _, row := range rows {
		id.Append(row.id)
		when.Append(row.time)
		activator.Append(row.activator)
		frequency.Append(row.frequencyKHz)
		band.Append(row.band)
		bandName.Append(row.bandName)
		mode.Append(row.mode)
		reference.Append(row.reference)
		parkName.Append(row.parkName)
		locationDesc.Append(row.locationDesc)
		grid6.Append(row.grid6)
		spotter.Append(row.spotter)
		source.Append(row.source)
		comments.Append(row.comments)
	}
	return proto.Input{
		{Name: "spot_id", Data: &id},
		{Name: "spot_time", Data: &when},
		{Name: "activator", Data: &activator},
		{Name: "frequency_khz", Data: &frequency},
		{Name: "band", Data: &band},
		{Name: "band_name", Data: bandName},
		{Name: "mode", Data: mode},
		{Name: "reference", Data: &reference},
		{Name: "park_name", Data: &parkName},
		{Name: "location_desc", Data: locationDesc},
		{Name: "grid6", Data: &grid6},
		{Name: "spotter", Data: &spotter},
		{Name: "source", Data: source},
		{Name: "comments", Data: &comments},
	}
}

func run(ctx context.Context, chHost, stateDir, rawDir string, dryRun bool) error {
	if !dryRun && chHost == "" {
		return fmt.Errorf("empty -ch-host (set IONIS_CH_HOST in /etc/ionis-apps/paths.conf for systemd)")
	}
	if until, waiting := waitingUntil(stateDir, time.Now()); waiting {
		log.Printf("POTA asked us to wait until %s UTC; no request this run", until.UTC().Format(time.DateTime))
		return nil
	}
	log.Printf("Downloading current spots from %s", spotURL)
	data, err := fetchSpots(ctx, spotURL)
	var limited *retryAfterError
	if errors.As(err, &limited) {
		until := time.Now().Add(limited.wait)
		if werr := recordWait(stateDir, until); werr != nil {
			return fmt.Errorf("spot download refused (%w), and the wait could not be recorded: %v", err, werr)
		}
		return fmt.Errorf("spot download refused (%w); no requests until %s UTC", err, until.UTC().Format(time.DateTime))
	}
	if err != nil {
		return fmt.Errorf("spot download failed: %w", err)
	}
	log.Printf("  Received %d bytes", len(data))
	// Keep the response exactly as received before parsing it: raw is how pota.spots is checked and
	// rebuilt. Nothing is inserted without its raw file.
	if !dryRun {
		path, err := rawsave.Save(rawDir, "spots", data, time.Now())
		if err != nil {
			return fmt.Errorf("keeping the raw response failed, so nothing was inserted: %w", err)
		}
		log.Printf("  Raw response kept in %s", path)
	}
	rows, skipped, err := parseSpots(data)
	if err != nil {
		return fmt.Errorf("spot parse failed: %w", err)
	}
	log.Printf("Parsed %d spots", len(rows))
	log.Printf("Skipped %d spots (invalid spot ID: %d, invalid frequency: %d, frequency out of range: %d, invalid spot time: %d)",
		skipped.id+skipped.frequency+skipped.frequencyRange+skipped.time, skipped.id, skipped.frequency, skipped.frequencyRange, skipped.time)
	if dryRun {
		counts := make(map[string]int)
		for _, row := range rows {
			counts[row.bandName]++
		}
		names := make([]string, 0, len(counts))
		for name := range counts {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			log.Printf("  %s: %d", name, counts[name])
		}
		log.Println("Dry run — skipping ClickHouse insert")
		return nil
	}
	if len(rows) == 0 {
		log.Println("No spots to insert")
		return nil
	}

	log.Printf("Connecting to ClickHouse at %s...", chHost)
	conn, err := ch.Dial(ctx, ch.Options{
		Address:     chHost,
		Database:    "pota",
		Compression: ch.CompressionLZ4,
	})
	if err != nil {
		return fmt.Errorf("ClickHouse connection failed: %w", err)
	}
	defer conn.Close()

	input := spotInput(rows)
	query := "INSERT INTO pota.spots " + input.Columns() + " VALUES"
	if err := conn.Do(ctx, ch.Query{Body: query, Input: input}); err != nil {
		return fmt.Errorf("insert failed: %w", err)
	}
	log.Printf("Ingestion complete — inserted %d spots into pota.spots", len(rows))
	return nil
}

func main() {
	chHost := flag.String("ch-host", "192.168.1.90:9000", "ClickHouse native protocol address")
	dryRun := flag.Bool("dry-run", false, "Fetch and summarize spots without inserting")
	stateDir := flag.String("state-dir", "", "Directory that holds POTA's Retry-After wait between runs (default $IONIS_STATE_DIR)")
	rawFlag := flag.String("raw-dir", "", "Directory that keeps every response as received (default $IONIS_POTA_DATA_DIR/spots)")
	flag.Parse()

	log.Println("=========================================================")
	log.Printf("pota-spots v%s — Parks on the Air Spot Ingester", Version)
	log.Println("=========================================================")

	dir, err := common.ResolvePath(*stateDir, "IONIS_STATE_DIR", "state-dir", "state directory for POTA's Retry-After wait")
	if err != nil {
		log.Fatal(err)
	}
	rawDir := *rawFlag
	if rawDir == "" && !*dryRun {
		base, err := common.ResolvePath("", "IONIS_POTA_DATA_DIR", "raw-dir", "POTA raw data directory")
		if err != nil {
			log.Fatal(err)
		}
		rawDir = filepath.Join(base, "spots")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *chHost, dir, rawDir, *dryRun); err != nil {
		log.Fatal(err)
	}
}
