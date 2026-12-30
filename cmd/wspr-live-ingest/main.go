// wspr-live-ingest — load wspr-live-download's files into wspr.bronze.
//
// The INGEST half of the standard download-then-ingest pair, modelled on pskr-ingest.
// Reads /mnt/wspr-data/live/YYYY/MM/DD.jsonl.gz, inserts into wspr.bronze, and records
// each file in wspr.ingest_log via the shared internal/watermark package.
//
// ONE SET OF RULES WITH THE RELOAD. wspr.bronze is rebuilt from its kept inputs by
// wspr-reload, and this tool adds each day's spots to it afterwards. Both read a
// wspr.live line with wspr.ParseLive, make the row with wspr.Convert (frequency in Hz, a
// signed code, the whole version; a value the column can't hold is a counted reject,
// never wrapped or cut), refuse a target that is not wspr.BronzeColumns, and keep one
// copy of an id the file holds twice by wspr.CopyOrder, evaluated by ClickHouse as the
// reload's merge does. A row is therefore the same whichever of the two wrote it, and
// is marked frequency_precision 'Hz', source 'wspr.live daily' (IONIS Data Spec,
// wspr.bronze derived_from.merge).
//
// TWO-KEY IDEMPOTENCE. A WSPR day is NOT final when it ends: receivers upload a minute
// or two after each decode, and wspr-live-download fetches recent days again and
// REPLACES their files. So the watermark alone is not a sufficient skip test.
//
//  1. Watermark (file_path + file_size): unchanged file -> skip entirely, zero work.
//  2. Id set: when a file IS new or has grown, insert only ids not already held for
//     that day. bronze is a plain MergeTree with no deduplication, so this key is
//     load-bearing: a re-read of a grown file would otherwise duplicate every row.
//
// An id already held keeps its row. CopyOrder ranks the copies inside the file being loaded; a
// copy that reaches a later, grown file of the same day is not compared with the one held. The
// reload, reading only the final file, could pick the later copy. Measured against the reload
// (2026-12-14, days 2026-08..12, the old ingest held the first copy the same way): of the rows
// that differ, none differs in timestamp, distance, snr, drift or reporter, so a copy choice
// never decided one. Replacing a held row would need a DELETE on wspr.bronze in the daily path.
//
// Build: CGO_ENABLED=0 go build -o build/bin/wspr-live-ingest ./cmd/wspr-live-ingest
package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"

	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/units"
	"github.com/IONIS-AI/ionis-apps/internal/watermark"
	"github.com/IONIS-AI/ionis-apps/internal/wspr"
)

var Version = "dev"

// sourceDaily is the source column's value for a row this tool writes: the reload's name
// for the same input.
const sourceDaily = "wspr.live daily"

// copiesTable holds one file's candidate rows, every copy of each id, on this connection only,
// so ClickHouse ranks the copies by wspr.CopyOrder exactly as the reload's merge does. Its
// columns are typed as the reload's staging table, so wspr.RowHash is the same value there.
const copiesTable = "wspr_live_ingest_copies"

const copiesDDL = `CREATE TEMPORARY TABLE ` + copiesTable + ` (
    id UInt64, timestamp DateTime,
    reporter FixedString(16), reporter_grid FixedString(8), snr Int8, frequency UInt64,
    callsign FixedString(16), grid FixedString(8), power Int8, drift Int8,
    distance UInt32, azimuth UInt16, band Int32, version String, code Int8
) ENGINE = Memory`

// batchRows is how many copies go to copiesTable in one insert. ch-go compresses an insert as one
// block, and ClickHouse 26.12 refuses a block over 256 MiB uncompressed (a whole day is about
// 500 MiB). A row is about 100 bytes, so this is about 50 MB.
const batchRows = 500_000

// parsed is what one file held: the rows Convert kept, and the lines it rejected, by reason.
type parsed struct {
	rows    []wspr.Row
	lines   int
	rejects map[string]int
	example map[string]string
}

func (p *parsed) reject(reason, where string) {
	if p.rejects == nil {
		p.rejects, p.example = map[string]int{}, map[string]string{}
	}
	if p.rejects[reason] == 0 {
		p.example[reason] = where
	}
	p.rejects[reason]++
}

func (p *parsed) rejected() (n int) {
	for _, c := range p.rejects {
		n += c
	}
	return n
}

// parseFile reads one .jsonl.gz. day is the UTC day its name says it holds. An error refuses the
// whole file: a wspr.live server error inside it (the day is cut short), a spot of another day
// (the file is under the wrong name), or a file that can't be read to its end.
func parseFile(path string, day time.Time) (parsed, error) {
	var p parsed
	f, err := os.Open(path)
	if err != nil {
		return p, err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return p, fmt.Errorf("gzip: %w", err)
	}
	defer gz.Close()
	return parse(gz, day.Format("2006-01-02"))
}

func parse(r io.Reader, day string) (parsed, error) {
	var p parsed
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<20)
	n := 0
	for sc.Scan() {
		n++
		line := strings.TrimSuffix(sc.Text(), "\r")
		if line == "" {
			continue // a blank line is not a spot
		}
		p.lines++
		src, id, reason, err := wspr.ParseLive(line)
		where := "line " + strconv.Itoa(n)
		if err != nil {
			return p, fmt.Errorf("%s: %w", where, err)
		}
		if id != "" {
			where = id
		}
		if reason != "" {
			p.reject(reason, where)
			continue
		}
		if units.DateTimeFits(src.Time) && src.Time.UTC().Format("2006-01-02") != day {
			return p, fmt.Errorf("line %d is a spot of %s, in the file of %s; the file is under the wrong name", n, src.Time.UTC().Format("2006-01-02"), day)
		}
		row, reason := wspr.Convert(src)
		if reason != "" {
			p.reject(reason, where)
			continue
		}
		p.rows = append(p.rows, row)
	}
	return p, sc.Err()
}

// parseSkips reads -skip-files: REL=BYTES entries naming files kept for audit (a day wspr.live cut
// short, whose clean copy came from a refetch). A file is passed over only while it is that copy,
// the same path at the same size; once the downloader replaces it, it loads as any other.
func parseSkips(s string) (map[string]uint64, error) {
	out := map[string]uint64{}
	for _, e := range strings.Split(s, ",") {
		if e = strings.TrimSpace(e); e == "" {
			continue
		}
		rel, size, ok := strings.Cut(e, "=")
		n, err := strconv.ParseUint(size, 10, 64)
		if !ok || err != nil || n == 0 {
			return nil, fmt.Errorf("-skip-files: %q is not YYYY/MM/DD.jsonl.gz=BYTES", e)
		}
		if _, err := dayFromPath(rel); err != nil || !strings.HasSuffix(rel, ".jsonl.gz") {
			return nil, fmt.Errorf("-skip-files: %q is not YYYY/MM/DD.jsonl.gz=BYTES", e)
		}
		out[filepath.ToSlash(rel)] = n
	}
	return out, nil
}

// Reasons a converted row is not loaded, beside Convert's own rejects, in the load log.
const (
	reasonHeld = "id already held"
	reasonCopy = "second copy of an id"
)

// loadRecord is one file's line in the load log: every line read is loaded, or not loaded for a
// counted reason (Convert's rejects, an id the table already holds, a second copy of an id in the
// file), so rows_read = row_count + the rejects and watermark.InsertLoads can check it adds up.
func loadRecord(rel string, size uint64, p parsed, held, fresh, loaded int, elapsed uint32) watermark.Load {
	rejects := map[string]uint64{}
	for r, n := range p.rejects {
		rejects[r] = uint64(n)
	}
	if held > 0 {
		rejects[reasonHeld] = uint64(held)
	}
	if fresh > loaded {
		rejects[reasonCopy] = uint64(fresh - loaded)
	}
	return watermark.Load{FilePath: rel, FileSize: size, RowsRead: uint64(p.lines), RowsLoaded: uint64(loaded), Rejects: rejects, ElapsedMs: elapsed}
}

// dayFromPath recovers the UTC day a file covers from YYYY/MM/DD.jsonl.gz.
func dayFromPath(rel string) (time.Time, error) {
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) < 3 {
		return time.Time{}, fmt.Errorf("unexpected layout: %s", rel)
	}
	dd := strings.TrimSuffix(parts[len(parts)-1], ".jsonl.gz")
	return time.Parse("2006/01/02", parts[len(parts)-3]+"/"+parts[len(parts)-2]+"/"+dd)
}

// existingIDs returns ids already held for a day, widened an hour each side. The window
// is wider than the file because the upstream sometimes carries one spot id at two
// timestamps a minute apart; a day-exact lookup misses the copy sitting at :59 of the
// previous day and re-inserts it.
func existingIDs(ctx context.Context, conn *ch.Client, table string, day time.Time) (map[uint64]struct{}, error) {
	next := day.AddDate(0, 0, 1)
	ids := make(map[uint64]struct{}, 1<<21)
	var col proto.ColUInt64
	err := conn.Do(ctx, ch.Query{
		Body: fmt.Sprintf(`SELECT id FROM %s WHERE timestamp >= toDateTime('%s') - INTERVAL 1 HOUR AND timestamp < toDateTime('%s') + INTERVAL 1 HOUR`,
			table, day.Format("2006-01-02 15:04:05"), next.Format("2006-01-02 15:04:05")),
		Result: proto.Results{{Name: "id", Data: &col}},
		OnResult: func(ctx context.Context, b proto.Block) error {
			for _, v := range col {
				ids[v] = struct{}{}
			}
			return nil
		},
	})
	return ids, err
}

func pad(s string, n int) []byte {
	b := make([]byte, n)
	copy(b, s) // Convert has already refused anything longer than n
	return b
}

// copies is rows in the column form of copiesTable.
type copies struct {
	id                       proto.ColUInt64
	ts                       proto.ColDateTime
	rep, repGrid, call, grid proto.ColFixedStr
	snr, power, drift, code  proto.ColInt8
	freq                     proto.ColUInt64
	dist                     proto.ColUInt32
	az                       proto.ColUInt16
	band                     proto.ColInt32
	version                  proto.ColStr
}

func newCopies(rows []wspr.Row) *copies {
	c := &copies{}
	c.rep.SetSize(wspr.CallWidth)
	c.call.SetSize(wspr.CallWidth)
	c.repGrid.SetSize(wspr.GridWidth)
	c.grid.SetSize(wspr.GridWidth)
	for _, r := range rows {
		c.id.Append(r.ID)
		c.ts.Append(r.Timestamp)
		c.rep.Append(pad(r.Reporter, wspr.CallWidth))
		c.repGrid.Append(pad(r.ReporterGrid, wspr.GridWidth))
		c.snr.Append(r.SNR)
		c.freq.Append(r.FrequencyHz)
		c.call.Append(pad(r.Callsign, wspr.CallWidth))
		c.grid.Append(pad(r.Grid, wspr.GridWidth))
		c.power.Append(r.Power)
		c.drift.Append(r.Drift)
		c.dist.Append(r.Distance)
		c.az.Append(r.Azimuth)
		c.band.Append(r.Band)
		c.version.Append(r.Version)
		c.code.Append(r.Code)
	}
	return c
}

func (c *copies) input() proto.Input {
	return proto.Input{
		{Name: "id", Data: &c.id}, {Name: "timestamp", Data: &c.ts},
		{Name: "reporter", Data: &c.rep}, {Name: "reporter_grid", Data: &c.repGrid},
		{Name: "snr", Data: &c.snr}, {Name: "frequency", Data: &c.freq},
		{Name: "callsign", Data: &c.call}, {Name: "grid", Data: &c.grid},
		{Name: "power", Data: &c.power}, {Name: "drift", Data: &c.drift},
		{Name: "distance", Data: &c.dist}, {Name: "azimuth", Data: &c.az},
		{Name: "band", Data: &c.band}, {Name: "version", Data: &c.version},
		{Name: "code", Data: &c.code},
	}
}

// insertSQL writes one row per id from copiesTable into the target, the first by wspr.CopyOrder,
// in wspr.BronzeColumns' order and with the values the reload's merge gives a wspr.live daily row.
func insertSQL(target string) string {
	return "INSERT INTO " + target + ` (id, timestamp, reporter, reporter_grid, snr, frequency, frequency_precision,
    callsign, grid, power, drift, distance, azimuth, band, mode, version, code, column_count, source)
SELECT id, timestamp, reporter, reporter_grid, snr, frequency, 'Hz',
       callsign, grid, power, drift, distance, azimuth, band, 'WSPR', version, code, 15, '` + sourceDaily + `'
FROM ` + copiesTable + `
ORDER BY id, ` + wspr.CopyOrder + `
LIMIT 1 BY id`
}

// sendCopies passes every row to send, in order, at most size rows at a time.
func sendCopies(rows []wspr.Row, size int, send func(proto.Input) error) error {
	for len(rows) > 0 {
		n := min(size, len(rows))
		if err := send(newCopies(rows[:n]).input()); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// insertRows writes rows, every copy of each id, through copiesTable. The caller has removed ids
// the target already holds. The copies go in batches, but the target gets one insert after the last
// of them, so a batch that fails leaves the target as it was.
func insertRows(ctx context.Context, conn *ch.Client, target string, rows []wspr.Row) error {
	for _, q := range []string{"DROP TEMPORARY TABLE IF EXISTS " + copiesTable, copiesDDL} {
		if err := conn.Do(ctx, ch.Query{Body: q}); err != nil {
			return err
		}
	}
	err := sendCopies(rows, batchRows, func(in proto.Input) error {
		return conn.Do(ctx, ch.Query{Body: "INSERT INTO " + copiesTable + " VALUES", Input: in})
	})
	if err != nil {
		return fmt.Errorf("sending copies: %w", err)
	}
	return conn.Do(ctx, ch.Query{Body: insertSQL(target)})
}

// checkTarget refuses a target that is not in wspr.bronze's current shape. This version writes Hz,
// a signed code and the source column; against the old shape (whole MHz, code UInt8) it would mix
// two encodings in one column, so it writes nothing until the reloaded table is in place.
func checkTarget(ctx context.Context, conn *ch.Client, target string) error {
	cols, err := wspr.ColumnTypes(ctx, conn, target)
	if err != nil {
		return err
	}
	if err := wspr.SameShape(target, cols, wspr.BronzeColumns); err != nil {
		return fmt.Errorf("%w; this version writes only the reloaded wspr.bronze (frequency in Hz, frequency_precision, source)", err)
	}
	return wspr.PlainMergeTree(ctx, conn, target)
}

// checkLog refuses a load log without rows_read and rejects (ionis-core 51-ingest_log_reconcile.sql),
// before any spot is inserted: otherwise a file's rows would go in, its log line fail, and every
// later run load the file again only to fail the same way.
func checkLog(ctx context.Context, conn *ch.Client, table string) error {
	cols, err := wspr.ColumnTypes(ctx, conn, table)
	if err != nil {
		return err
	}
	have := map[string]string{}
	for _, c := range cols {
		have[c.Name] = c.Type
	}
	for name, typ := range map[string]string{"rows_read": "Nullable(UInt64)", "rejects": "Map(String, UInt64)"} {
		if have[name] != typ {
			return fmt.Errorf("%s has no %s %s; apply ionis-core's 51-ingest_log_reconcile.sql", table, name, typ)
		}
	}
	return nil
}

func discoverFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // a missing subtree is not fatal; report what exists
		}
		// history/ holds the earlier copies wspr-live-download keeps when a re-fetch replaces a
		// day (DD.<time>.jsonl.gz.kept): the live YYYY/MM/DD.jsonl.gz is the copy that is loaded.
		if d.IsDir() && p == filepath.Join(root, "history") {
			return filepath.SkipDir
		}
		if !d.IsDir() && strings.HasSuffix(p, ".jsonl.gz") {
			files = append(files, p)
		}
		return nil
	})
	sort.Strings(files)
	return files, err
}

func rejectSummary(p parsed) string {
	if len(p.rejects) == 0 {
		return ""
	}
	var reasons []string
	for r := range p.rejects {
		reasons = append(reasons, r)
	}
	sort.Strings(reasons)
	var b strings.Builder
	for _, r := range reasons {
		fmt.Fprintf(&b, " [%s: %d, e.g. %s]", r, p.rejects[r], p.example[r])
	}
	return b.String()
}

func main() {
	var (
		src    = flag.String("src", "", "Source root, YYYY/MM/DD.jsonl.gz (default: $IONIS_WSPR_LIVE_DIR)")
		host   = flag.String("host", "10.60.1.1:9000", "ClickHouse host:port")
		db     = flag.String("db", "wspr", "ClickHouse database")
		table  = flag.String("table", "bronze", "ClickHouse table")
		dryRun = flag.Bool("dry-run", false, "List files that would load; write nothing")
		prime  = flag.Bool("prime", false, "Mark all existing files as loaded without loading (bootstrap)")
		full   = flag.Bool("full", false, "Ignore the watermark and reconsider every file (id-dedup still applies)")
		skip   = flag.String("skip-files", "", "Comma-separated YYYY/MM/DD.jsonl.gz=BYTES: files kept for audit, passed over while they are that size")
	)
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "wspr-live-ingest v%s — load wspr-live-download files into wspr.bronze\n\n", Version)
		fmt.Fprintf(os.Stderr, "  wspr-live-ingest                  # load new/grown files\n")
		fmt.Fprintf(os.Stderr, "  wspr-live-ingest --dry-run        # show what would load\n")
		fmt.Fprintf(os.Stderr, "  wspr-live-ingest --prime          # bootstrap watermark, load nothing\n")
		fmt.Fprintf(os.Stderr, "  wspr-live-ingest --full           # reconsider every file\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if v, err := common.ResolvePath(*src, "IONIS_WSPR_LIVE_DIR", "src", "WSPR live capture directory"); err != nil {
		log.Fatal(err)
	} else {
		*src = v
	}

	skips, err := parseSkips(*skip)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("wspr-live-ingest v%s", Version)
	fq := *db + "." + *table

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	files, err := discoverFiles(*src)
	if err != nil {
		log.Fatalf("discover %s: %v", *src, err)
	}
	log.Printf("Found %d file(s) under %s", len(files), *src)

	if *prime {
		var infos []watermark.FileInfo
		for _, f := range files {
			fi, err := os.Stat(f)
			if err != nil {
				continue
			}
			rel, _ := filepath.Rel(*src, f)
			infos = append(infos, watermark.FileInfo{RelPath: rel, Size: uint64(fi.Size())})
		}
		n, err := watermark.PrimeFiles(ctx, *host, *db, infos)
		if err != nil {
			log.Fatalf("prime: %v", err)
		}
		log.Printf("Primed %d file(s) — nothing loaded", n)
		return
	}

	// The insert sorts a day's copies on the server and may send nothing for longer than ch-go's
	// default 3 s read timeout; the context still cancels it.
	conn, err := ch.Dial(ctx, ch.Options{Address: *host, Compression: ch.CompressionLZ4, ReadTimeout: time.Hour})
	if err != nil {
		log.Fatalf("ClickHouse dial %s: %v", *host, err)
	}
	defer conn.Close()
	// A read waits up to ReadTimeout and cancelling the context does not wake it; closing the
	// socket does, so Ctrl-C and SIGTERM stop a query the server has gone quiet on.
	go func() { <-ctx.Done(); conn.Close() }()
	if err := checkTarget(ctx, conn, fq); err != nil {
		log.Fatalf("refusing to load: %v", err)
	}
	if err := checkLog(ctx, conn, *db+".ingest_log"); err != nil {
		log.Fatalf("refusing to load: %v", err)
	}

	wm, err := watermark.LoadWatermark(ctx, *host, *db)
	if err != nil {
		log.Fatalf("load watermark: %v", err)
	}
	log.Printf("Watermark holds %d file(s)", len(wm))

	// failed counts files a run should have loaded and did not; any makes the exit status 1, so
	// systemd shows the run failed.
	var loaded, skipped, refused, failed, inserted, held, rejected int
	for _, path := range files {
		if ctx.Err() != nil {
			log.Printf("interrupted — re-run to continue")
			break
		}
		rel, _ := filepath.Rel(*src, path)
		fi, err := os.Stat(path)
		if err != nil {
			log.Printf("[%s] stat failed: %v", rel, err)
			failed++
			continue
		}

		// Key 1 — watermark. A file whose size matches what we already loaded cannot
		// have gained rows, so it is skipped without touching ClickHouse at all.
		if !*full {
			if e, ok := wm[rel]; ok && e.FileSize == uint64(fi.Size()) {
				skipped++
				continue
			}
		}

		day, err := dayFromPath(rel)
		if err != nil {
			log.Printf("[%s] not a day file: %v", rel, err)
			failed++
			continue
		}
		if size, ok := skips[filepath.ToSlash(rel)]; ok {
			if size == uint64(fi.Size()) {
				log.Printf("[%s] skipped (-skip-files): the copy kept for audit, not loaded", rel)
				continue
			}
			log.Printf("[%s] is no longer the audited copy (%d bytes, not %d); loading it", rel, fi.Size(), size)
		}

		p, err := parseFile(path, day)
		if err != nil {
			// Not watermarked, so the next run tries it again once the file is fetched again.
			log.Printf("[%s] REFUSED, nothing loaded: %v", rel, err)
			refused++
			continue
		}
		// Every file is a day of WSPR: one with no valid spot is broken (an empty gzip, say), not
		// a quiet day, and watermarking it would hide it once a fix could read it (as the reload).
		if len(p.rows) == 0 {
			log.Printf("[%s] REFUSED, nothing loaded: holds no spots (%d lines, all rejected or none)%s", rel, p.lines, rejectSummary(p))
			refused++
			continue
		}

		// Key 2 — id set. The file may be a REPLACEMENT of one already partly loaded
		// (a settling day that grew). bronze is a plain MergeTree with no dedup, so
		// inserting the whole file again would duplicate every row it already gave us.
		have, err := existingIDs(ctx, conn, fq, day)
		if err != nil {
			log.Printf("[%s] existing-id lookup failed: %v", rel, err)
			failed++
			continue
		}
		var fresh []wspr.Row
		ids := make(map[uint64]struct{}, len(p.rows))
		for _, r := range p.rows {
			if _, ok := have[r.ID]; ok {
				continue
			}
			ids[r.ID] = struct{}{} // every copy goes in; ClickHouse keeps one by CopyOrder
			fresh = append(fresh, r)
		}
		kept := len(p.rows) - len(fresh)

		if *dryRun {
			log.Printf("[%s] would load %d new id(s); lines=%d already-held=%d rejected=%d%s", rel, len(ids), p.lines, kept, p.rejected(), rejectSummary(p))
			loaded++
			continue
		}

		start := time.Now()
		if len(fresh) > 0 {
			if err := insertRows(ctx, conn, fq, fresh); err != nil {
				log.Printf("[%s] INSERT FAILED: %v", rel, err)
				failed++
				continue
			}
		}
		elapsed := uint32(time.Since(start).Milliseconds())

		// Watermark only AFTER a successful insert. A failed file stays unwatermarked so
		// the next run retries it rather than silently leaving a hole.
		if err := watermark.InsertLoads(ctx, conn, *db+".ingest_log", []watermark.Load{loadRecord(rel, uint64(fi.Size()), p, kept, len(fresh), len(ids), elapsed)}); err != nil {
			log.Printf("[%s] loaded %d rows but WATERMARK FAILED: %v", rel, len(ids), err)
			failed++ // the id set keeps a re-run from loading them twice
		}

		loaded++
		inserted += len(ids)
		held += kept
		rejected += p.rejected()
		log.Printf("[%s] lines=%-8d new=%-8d already-held=%-8d rejected=%d%s %dms", rel, p.lines, len(ids), kept, p.rejected(), rejectSummary(p), elapsed)
	}

	log.Printf("---------------------------------------------------------")
	log.Printf("Files loaded: %d   skipped (watermark): %d   refused: %d   failed: %d", loaded, skipped, refused, failed)
	log.Printf("Rows inserted: %d   already held: %d   rejected: %d", inserted, held, rejected)
	if *dryRun {
		log.Printf("DRY RUN — nothing was written")
	}
	if ctx.Err() != nil || refused > 0 || failed > 0 {
		os.Exit(1)
	}
}
