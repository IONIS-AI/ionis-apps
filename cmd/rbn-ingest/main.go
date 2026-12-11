// rbn-ingest - load RBN daily ZIP files into rbn.bronze (ClickHouse native protocol).
//
// Reads {src}/{year}/YYYYMMDD.zip and loads each day's CSV through internal/rbn, the one place a spot
// becomes a bronze row: frequency in Hz with RBN's tenth of a kHz kept, speed signed, and a value the
// column cannot hold rejected and counted rather than cut.
//
// Each file is read whole, then inserted as one block, then recorded in the load log with rows read,
// rows loaded and rejects by reason (rows read = loaded + rejects, or nothing is recorded). A file is
// refused if the table already holds rows in its time range while the log has no record of it: that
// is how 2026-01/02 came to be held three times (OURS-2). A failed file is not logged, and the run
// exits 1.
//
// --full loads every file into an EMPTY table and log (a reload built alongside the live table, then
// swapped in); it never deletes anything.
//
// CSV eras: 2009-02-21..2010-06-14 no header, 11 columns; 2010-06-15..2010-12-31 header, 11 columns;
// 2011 onwards header, 13 columns (speed, tx_mode). A zip loads the member named for its own day;
// another member is counted as "member for another day" and not loaded (20090226.zip also carries a
// copy of 20090225.csv).
//
// Build: CGO_ENABLED=0 go build -ldflags="-s -w" -o build/rbn-ingest ./cmd/rbn-ingest

package main

import (
	"archive/zip"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/rbn"
	"github.com/IONIS-AI/ionis-apps/internal/watermark"
)

var Version = "dev"

const DefaultWorkers = 8

// identifier is what -db, -table and -log-table may be: they are written into SQL.
var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// fileResult is one zip read in full: its rows, and the reconciliation record to log once inserted.
type fileResult struct {
	rows []rbn.Row
	load watermark.Load
}

// readZIP reads and converts one day's file. It touches no database.
func readZIP(zipPath, relPath string) (fileResult, error) {
	var res fileResult
	fi, err := os.Stat(zipPath)
	if err != nil {
		return res, err
	}
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return res, err
	}
	defer zr.Close()
	day := strings.TrimSuffix(filepath.Base(zipPath), ".zip")
	res.load = watermark.Load{FilePath: relPath, FileSize: uint64(fi.Size()), Rejects: map[string]uint64{}}

	var own []*zip.File
	for _, m := range zr.File {
		if strings.TrimSuffix(filepath.Base(m.Name), ".csv") == day || len(zr.File) == 1 {
			own = append(own, m)
		}
	}
	if len(own) != 1 {
		return res, fmt.Errorf("%d members, none (or several) named %s.csv", len(zr.File), day)
	}
	for _, m := range zr.File {
		rc, err := m.Open()
		if err != nil {
			return res, fmt.Errorf("%s: %w", m.Name, err)
		}
		err = readMember(rc, m == own[0], &res)
		rc.Close()
		if err != nil {
			return res, fmt.Errorf("%s: %w", m.Name, err)
		}
	}
	return res, nil
}

func readMember(r io.Reader, load bool, res *fileResult) error {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	cr.LazyQuotes = true
	cr.ReuseRecord = true
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			// The CSV layer could not split a line; count it rather than stop (0 in the archive today).
			res.load.RowsRead++
			res.load.Rejects["csv unreadable"]++
			continue
		}
		if rbn.Header(rec) {
			continue
		}
		res.load.RowsRead++
		if !load {
			res.load.Rejects["member for another day"]++
			continue
		}
		row, reason := rbn.Convert(rec)
		if reason != "" {
			res.load.Rejects[reason]++
			continue
		}
		res.rows = append(res.rows, row)
		res.load.RowsLoaded++
	}
}

func input(rows []rbn.Row) proto.Input {
	ts := new(proto.ColDateTime)
	deCall, dePfx, deCont := new(proto.ColStr), new(proto.ColStr), new(proto.ColStr)
	freq, band := new(proto.ColUInt64), new(proto.ColInt32)
	dxCall, dxPfx, dxCont := new(proto.ColStr), new(proto.ColStr), new(proto.ColStr)
	spotType, txMode := new(proto.ColStr).LowCardinality(), new(proto.ColStr).LowCardinality()
	snr, speed := new(proto.ColInt16), new(proto.ColInt16)
	for _, r := range rows {
		ts.Append(r.Timestamp)
		deCall.Append(r.DeCall)
		dePfx.Append(r.DePfx)
		deCont.Append(r.DeCont)
		freq.Append(r.FrequencyHz)
		band.Append(r.Band)
		dxCall.Append(r.DxCall)
		dxPfx.Append(r.DxPfx)
		dxCont.Append(r.DxCont)
		spotType.Append(r.SpotType)
		snr.Append(r.SNR)
		speed.Append(r.Speed)
		txMode.Append(r.TxMode)
	}
	return proto.Input{
		{Name: "timestamp", Data: ts}, {Name: "de_call", Data: deCall}, {Name: "de_pfx", Data: dePfx},
		{Name: "de_cont", Data: deCont}, {Name: "frequency", Data: freq}, {Name: "band", Data: band},
		{Name: "dx_call", Data: dxCall}, {Name: "dx_pfx", Data: dxPfx}, {Name: "dx_cont", Data: dxCont},
		{Name: "spot_type", Data: spotType}, {Name: "snr", Data: snr}, {Name: "speed", Data: speed},
		{Name: "tx_mode", Data: txMode},
	}
}

func count(ctx context.Context, conn *ch.Client, query string) (uint64, error) {
	var col proto.ColUInt64
	err := conn.Do(ctx, ch.Query{Body: query, Result: proto.Results{{Name: "c", Data: &col}}})
	if err != nil || col.Rows() == 0 {
		return 0, err
	}
	return col.Row(0), nil
}

// loadFile reads, checks, inserts and logs one file.
func loadFile(ctx context.Context, conn *ch.Client, zipPath, relPath, table, logTable string) (watermark.Load, error) {
	start := time.Now()
	res, err := readZIP(zipPath, relPath)
	if err != nil {
		return res.load, err
	}
	if len(res.rows) > 0 {
		lo, hi := res.rows[0].Timestamp, res.rows[0].Timestamp
		for _, r := range res.rows {
			if r.Timestamp.Before(lo) {
				lo = r.Timestamp
			}
			if r.Timestamp.After(hi) {
				hi = r.Timestamp
			}
		}
		held, err := count(ctx, conn, fmt.Sprintf("SELECT count() AS c FROM %s WHERE timestamp BETWEEN %d AND %d", table, lo.Unix(), hi.Unix()))
		if err != nil {
			return res.load, fmt.Errorf("checking for rows already held: %w", err)
		}
		if held > 0 {
			return res.load, fmt.Errorf("%s already holds %d rows in %s..%s but the log has no record of this file; "+
				"remove them first (refusing to load a second copy)", table, held, lo.UTC().Format(time.DateTime), hi.UTC().Format(time.DateTime))
		}
		err = conn.Do(ctx, ch.Query{
			Body:     fmt.Sprintf("INSERT INTO %s (timestamp, de_call, de_pfx, de_cont, frequency, band, dx_call, dx_pfx, dx_cont, spot_type, snr, speed, tx_mode) VALUES", table),
			Input:    input(res.rows),
			Settings: []ch.Setting{ch.SettingInt("max_insert_block_size", len(res.rows)+1)},
		})
		if err != nil {
			return res.load, fmt.Errorf("insert: %w", err)
		}
	}
	res.load.ElapsedMs = uint32(time.Since(start).Milliseconds())
	if err := watermark.InsertLoads(ctx, conn, logTable, []watermark.Load{res.load}); err != nil {
		return res.load, fmt.Errorf("inserted %d rows but could not log them: %w", res.load.RowsLoaded, err)
	}
	return res.load, nil
}

func relPathFrom(srcDir, fullPath string) string {
	rel, err := filepath.Rel(srcDir, fullPath)
	if err != nil {
		return filepath.Base(fullPath)
	}
	return rel
}

// discoverFiles lists {src}/{year}/*.zip, optionally one year. An unreadable directory is an error.
func discoverFiles(srcDir string, year int) ([]string, error) {
	var files []string
	root := srcDir
	if year > 0 {
		root = filepath.Join(srcDir, strconv.Itoa(year))
	}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(path, ".zip") {
			files = append(files, path)
		}
		return nil
	})
	sort.Strings(files)
	return files, err
}

func main() {
	src := flag.String("src", "", "Source directory with {year}/*.zip (default: $IONIS_RBN_DATA_DIR)")
	host := flag.String("host", "192.168.1.90:9000", "ClickHouse host:port")
	db := flag.String("db", "rbn", "ClickHouse database")
	table := flag.String("table", "bronze", "Table to load")
	logTable := flag.String("log-table", "ingest_log", "Load log table (a reload uses its own)")
	workers := flag.Int("workers", DefaultWorkers, "Parallel files")
	year := flag.Int("year", 0, "Only this year (0 = all)")
	fullMode := flag.Bool("full", false, "Load every file into an EMPTY table and log (a reload built alongside, then swapped in)")
	dryRun := flag.Bool("dry-run", false, "List files that would be loaded, then exit")
	flag.Parse()

	v, err := common.ResolvePath(*src, "IONIS_RBN_DATA_DIR", "src", "RBN archive directory")
	if err != nil {
		log.Fatal(err)
	}
	*src = v
	for _, id := range []string{*db, *table, *logTable} {
		if !identifier.MatchString(id) {
			log.Fatalf("%q is not a plain table or database name", id)
		}
	}
	tableFQN, logFQN := *db+"."+*table, *db+"."+*logTable
	log.Printf("rbn-ingest %s: %s -> %s (log %s)", Version, *src, tableFQN, logFQN)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; log.Println("shutdown requested"); cancel() }()

	conn, err := ch.Dial(ctx, ch.Options{Address: *host, Database: *db, Compression: ch.CompressionLZ4})
	if err != nil {
		log.Fatalf("ClickHouse: %v", err)
	}
	// Refuse a table still on the old layout (kHz UInt32, unsigned speed) or a log without the
	// reconciliation columns: writing Hz into it would be silently wrong.
	for _, c := range [][3]string{{*db, *table, "frequency UInt64"}, {*db, *table, "speed Int16"},
		{*db, *logTable, "rows_read Nullable(UInt64)"}, {*db, *logTable, "rejects Map(String, UInt64)"}} {
		name, typ, _ := strings.Cut(c[2], " ")
		n, err := count(ctx, conn, fmt.Sprintf("SELECT count() AS c FROM system.columns WHERE database = '%s' AND table = '%s' AND name = '%s' AND type = '%s'",
			c[0], c[1], name, typ))
		if err != nil {
			log.Fatalf("checking %s.%s: %v", c[0], c[1], err)
		}
		if n != 1 {
			log.Fatalf("%s.%s has no column %s %s: this loader needs the rbn.bronze layout from ionis-core's RBN reload", c[0], c[1], name, typ)
		}
	}
	if *fullMode {
		for _, t := range []string{tableFQN, logFQN} {
			n, err := count(ctx, conn, "SELECT count() AS c FROM "+t)
			if err != nil {
				log.Fatalf("%s: %v", t, err)
			}
			if n > 0 {
				log.Fatalf("--full loads only into an empty table and log; %s holds %d rows", t, n)
			}
		}
	}
	conn.Close()

	files, err := discoverFiles(*src, *year)
	if err != nil {
		log.Fatalf("file discovery: %v", err)
	}
	wm, err := watermark.LoadWatermarkTable(ctx, *host, logFQN)
	if err != nil {
		log.Fatalf("load log: %v", err)
	}
	var todo []string
	for _, fp := range files {
		if _, done := wm[relPathFrom(*src, fp)]; !done {
			todo = append(todo, fp)
		}
	}
	log.Printf("%d files on disk, %d already logged, %d to load", len(files), len(files)-len(todo), len(todo))
	if *dryRun {
		for _, fp := range todo {
			fmt.Println(relPathFrom(*src, fp))
		}
		return
	}

	var loaded, rejected, failed, done atomic.Uint64
	start := time.Now()
	jobs := make(chan string)
	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := ch.Dial(ctx, ch.Options{Address: *host, Database: *db, Compression: ch.CompressionLZ4})
			if err != nil {
				log.Printf("ClickHouse: %v", err)
				for range jobs {
					failed.Add(1)
				}
				return
			}
			defer c.Close()
			for fp := range jobs {
				rel := relPathFrom(*src, fp)
				l, err := loadFile(ctx, c, fp, rel, tableFQN, logFQN)
				if err != nil {
					log.Printf("[%s] FAILED: %v", rel, err)
					failed.Add(1)
					continue
				}
				loaded.Add(l.RowsLoaded)
				rejected.Add(l.RowsRead - l.RowsLoaded)
				done.Add(1)
				if len(l.Rejects) > 0 {
					log.Printf("[%s] %d loaded, rejected %v", rel, l.RowsLoaded, l.Rejects)
				}
			}
		}()
	}
	for _, fp := range todo {
		if ctx.Err() != nil {
			break
		}
		jobs <- fp
	}
	close(jobs)
	wg.Wait()

	log.Printf("%d files loaded, %d failed; %d rows loaded, %d rejected; %s",
		done.Load(), failed.Load(), loaded.Load(), rejected.Load(), time.Since(start).Round(time.Second))
	if failed.Load() > 0 || ctx.Err() != nil {
		os.Exit(1)
	}
}
