// pskr-capture-ingest loads pskr-capture's files into pskr.capture_bronze.
//
// It reads $IONIS_PSKR_DATA_DIR/capture/YYYY/MM/DD/capture-*.jsonl.gz and never touches
// the network. ONE ROW PER LINE, message or event (ionis-core 50-pskr_capture_bronze.sql):
// every payload field in its own column, any field the feed adds later in `extra` (raw
// JSON text), a known field of an unexpected type also in `extra` -- no value is dropped
// and no line is rejected. A line that is not readable at all -- e.g. the cut-off last
// line of a crashed hour -- is a row with raw_line and parse_error.
//
// WHICH FILES. Completed hours (capture-*.jsonl.gz). A .partial file is the hour being
// written, or an hour whose process crashed: it is loaded only once its mtime is older
// than -stale-partial, i.e. once nothing is writing it, and its path keeps the .partial
// suffix so the loss is visible in bronze. A .partial that is later completed would be a
// different path; that cannot happen, because pskr-capture never reopens a file.
//
// Watermarked per file in pskr.capture_ingest_log, only after the file's rows are in, with its
// reconciliation: every line read is a row (rows_read = row_count, no rejects).
//
// A JSON null for a known field is that column's NULL and nothing else: it used to go to `extra`
// too (106,991,392 rows of "rp":null / "ra":null), which hid any genuinely new field there. A
// time the column can't hold (t or t_tx before 1970 or past 2106) is NULL with the value in
// `extra`, never wrapped: the feed once sent t_tx -15, which became 2106-02-07.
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
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/bands"
	"github.com/IONIS-AI/ionis-apps/internal/chparam"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/watermark"
)

var Version = "dev"

// row is one line of a capture file.
type row struct {
	lineNo                     uint32
	rx                         *time.Time
	topic, event, detail       string
	count                      *uint64
	sq, f                      *uint64
	md, sc, sl, rc, rl, b      string
	rp                         *int16
	t, ttx                     *time.Time
	sa, ra                     *uint16
	extra                      map[string]string
	bandADIF                   *int32
	payloadText, raw, parseErr string
}

type line struct {
	RX          string          `json:"rx"`
	Topic       string          `json:"topic"`
	Payload     json.RawMessage `json:"payload"`
	PayloadText *string         `json:"payload_text"`
	Event       string          `json:"event"`
	Detail      string          `json:"detail"`
	Count       *uint64         `json:"count"`
}

func parseLine(n uint32, raw []byte) row {
	r := row{lineNo: n, extra: map[string]string{}}
	var l line
	if err := json.Unmarshal(raw, &l); err != nil {
		r.raw, r.parseErr = string(raw), "line: "+err.Error()
		return r
	}
	if ts, err := time.Parse(time.RFC3339Nano, l.RX); err == nil {
		r.rx = &ts
	} else {
		r.raw, r.parseErr = string(raw), "rx: "+err.Error()
	}
	r.topic, r.event, r.detail, r.count = l.Topic, l.Event, l.Detail, l.Count
	if l.PayloadText != nil {
		r.payloadText = *l.PayloadText
	}
	if len(l.Payload) == 0 {
		return r
	}
	var p map[string]json.RawMessage
	if err := json.Unmarshal(l.Payload, &p); err != nil {
		r.raw, r.parseErr = string(raw), "payload: "+err.Error()
		return r
	}
	for k, v := range p {
		if !field(&r, k, v) {
			r.extra[k] = string(v) // unknown field, or known field of an unexpected type
		}
	}
	if r.f != nil {
		if id, _ := bands.GetBand(float64(*r.f) / 1e6); id != 0 {
			r.bandADIF = &id
		}
	}
	return r
}

// known are the payload fields with a column of their own.
var known = map[string]bool{"sq": true, "f": true, "rp": true, "t": true, "t_tx": true, "sa": true, "ra": true,
	"md": true, "sc": true, "sl": true, "rc": true, "rl": true, "b": true}

// field stores one known payload field; false means "keep it in extra instead".
func field(r *row, k string, v json.RawMessage) bool {
	if known[k] && string(v) == "null" {
		return true // the column's NULL (or empty string) says it; nothing for extra
	}
	u := func(bits int) (uint64, bool) {
		x, err := strconv.ParseUint(string(v), 10, bits)
		return x, err == nil
	}
	i := func(bits int) (int64, bool) {
		x, err := strconv.ParseInt(string(v), 10, bits)
		return x, err == nil
	}
	s := func(dst *string) bool { return json.Unmarshal(v, dst) == nil }
	switch k {
	case "sq", "f":
		x, ok := u(64)
		if ok {
			if k == "sq" {
				r.sq = &x
			} else {
				r.f = &x
			}
		}
		return ok
	case "rp":
		x, ok := i(16)
		if ok {
			y := int16(x)
			r.rp = &y
		}
		return ok
	case "t", "t_tx":
		x, ok := i(64)
		if ok && (x < 0 || x > math.MaxUint32) {
			return false // DateTime holds 1970..2106: kept as sent in extra, the column NULL
		}
		if ok {
			ts := time.Unix(x, 0).UTC()
			if k == "t" {
				r.t = &ts
			} else {
				r.ttx = &ts
			}
		}
		return ok
	case "sa", "ra":
		x, ok := u(16)
		if ok {
			y := uint16(x)
			if k == "sa" {
				r.sa = &y
			} else {
				r.ra = &y
			}
		}
		return ok
	case "md":
		return s(&r.md)
	case "sc":
		return s(&r.sc)
	case "sl":
		return s(&r.sl)
	case "rc":
		return s(&r.rc)
	case "rl":
		return s(&r.rl)
	case "b":
		return s(&r.b)
	}
	return false
}

// parseFile reads every line; a gzip stream cut short by a crash yields what it holds,
// its last (possibly cut) line kept as a row with parse_error, and truncated=true.
func parseFile(path string) (rows []row, truncated bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return nil, false, err
	}
	br := bufio.NewReaderSize(zr, 1<<20)
	var n uint32
	for {
		b, rerr := br.ReadBytes('\n')
		if len(b) > 0 {
			n++
			rows = append(rows, parseLine(n, bytes.TrimRight(b, "\n")))
		}
		if rerr == io.EOF {
			return rows, false, nil
		}
		if rerr != nil {
			if errorsIsTruncation(rerr) {
				return rows, true, nil
			}
			return nil, false, rerr
		}
	}
}

func errorsIsTruncation(err error) bool {
	return err == io.ErrUnexpectedEOF || strings.Contains(err.Error(), "unexpected EOF")
}

func opt[T any](p *T) proto.Nullable[T] {
	if p == nil {
		return proto.Null[T]()
	}
	return proto.NewNullable(*p)
}

type batch struct {
	path                          *proto.ColLowCardinality[string]
	lineNo                        proto.ColUInt32
	rx                            *proto.ColNullable[time.Time]
	topic, detail, sc, sl, rc, rl proto.ColStr
	event, md, b                  *proto.ColLowCardinality[string]
	count, sq, f                  *proto.ColNullable[uint64]
	rp                            *proto.ColNullable[int16]
	t, ttx                        *proto.ColNullable[time.Time]
	sa, ra                        *proto.ColNullable[uint16]
	extra                         *proto.ColMap[string, string]
	bandADIF                      *proto.ColNullable[int32]
	payloadText, raw, parseErr    proto.ColStr
	entries                       []watermark.Load
	rows                          int
}

func newBatch() *batch {
	lc := func() *proto.ColLowCardinality[string] { return new(proto.ColStr).LowCardinality() }
	dt := func() *proto.ColNullable[time.Time] {
		return proto.NewColNullable[time.Time](new(proto.ColDateTime))
	}
	return &batch{
		path: lc(), event: lc(), md: lc(), b: lc(),
		rx:    proto.NewColNullable[time.Time](new(proto.ColDateTime64).WithPrecision(proto.PrecisionNano).WithLocation(time.UTC)),
		count: proto.NewColNullable[uint64](new(proto.ColUInt64)), sq: proto.NewColNullable[uint64](new(proto.ColUInt64)),
		f: proto.NewColNullable[uint64](new(proto.ColUInt64)), rp: proto.NewColNullable[int16](new(proto.ColInt16)),
		t: dt(), ttx: dt(),
		sa: proto.NewColNullable[uint16](new(proto.ColUInt16)), ra: proto.NewColNullable[uint16](new(proto.ColUInt16)),
		extra:    proto.NewMap[string, string](new(proto.ColStr), new(proto.ColStr)),
		bandADIF: proto.NewColNullable[int32](new(proto.ColInt32)),
	}
}

func (b *batch) add(rel string, rows []row) {
	for _, r := range rows {
		b.path.Append(rel)
		b.lineNo.Append(r.lineNo)
		b.rx.Append(opt(r.rx))
		b.topic.Append(r.topic)
		b.event.Append(r.event)
		b.detail.Append(r.detail)
		b.count.Append(opt(r.count))
		b.sq.Append(opt(r.sq))
		b.f.Append(opt(r.f))
		b.md.Append(r.md)
		b.rp.Append(opt(r.rp))
		b.t.Append(opt(r.t))
		b.ttx.Append(opt(r.ttx))
		b.sc.Append(r.sc)
		b.sl.Append(r.sl)
		b.rc.Append(r.rc)
		b.rl.Append(r.rl)
		b.sa.Append(opt(r.sa))
		b.ra.Append(opt(r.ra))
		b.b.Append(r.b)
		b.extra.Append(r.extra)
		b.bandADIF.Append(opt(r.bandADIF))
		b.payloadText.Append(r.payloadText)
		b.raw.Append(r.raw)
		b.parseErr.Append(r.parseErr)
	}
	b.rows += len(rows)
}

func (b *batch) input() proto.Input {
	return proto.Input{
		{Name: "file_path", Data: b.path}, {Name: "line_no", Data: &b.lineNo}, {Name: "rx", Data: b.rx},
		{Name: "topic", Data: &b.topic}, {Name: "event", Data: b.event}, {Name: "event_detail", Data: &b.detail},
		{Name: "event_count", Data: b.count}, {Name: "sq", Data: b.sq}, {Name: "f", Data: b.f},
		{Name: "md", Data: b.md}, {Name: "rp", Data: b.rp}, {Name: "t", Data: b.t}, {Name: "t_tx", Data: b.ttx},
		{Name: "sc", Data: &b.sc}, {Name: "sl", Data: &b.sl}, {Name: "rc", Data: &b.rc}, {Name: "rl", Data: &b.rl},
		{Name: "sa", Data: b.sa}, {Name: "ra", Data: b.ra}, {Name: "b", Data: b.b}, {Name: "extra", Data: b.extra},
		{Name: "band_adif", Data: b.bandADIF}, {Name: "payload_text", Data: &b.payloadText},
		{Name: "raw_line", Data: &b.raw}, {Name: "parse_error", Data: &b.parseErr},
	}
}

func (b *batch) commit(ctx context.Context, conn *ch.Client, table, logTable string) error {
	if len(b.entries) == 0 {
		return nil
	}
	in := b.input()
	names := make([]string, len(in))
	for i, c := range in {
		names[i] = c.Name
	}
	if err := conn.Do(ctx, ch.Query{Body: fmt.Sprintf("INSERT INTO %s (%s) VALUES", table, strings.Join(names, ", ")), Input: in}); err != nil {
		return fmt.Errorf("insert %d rows: %w (none of these %d files watermarked)", b.rows, err, len(b.entries))
	}
	if err := watermark.InsertLoads(ctx, conn, logTable, b.entries); err != nil {
		return fmt.Errorf("load log: %w (the rows of these %d files are in %s without a record: the next run refuses them; reload)", err, len(b.entries), table)
	}
	return nil
}

func main() {
	var (
		src      = flag.String("src", "", "Capture root (default: $IONIS_PSKR_DATA_DIR/capture)")
		host     = flag.String("host", "", "ClickHouse host:port (default: $IONIS_CH_HOST)")
		table    = flag.String("table", "pskr.capture_bronze", "Destination table")
		logTable = flag.String("log-table", "pskr.capture_ingest_log", "Watermark table")
		batchSz  = flag.Int("batch", 500000, "Rows per INSERT")
		workers  = flag.Int("workers", 8, "Files decompressed and parsed concurrently")
		stale    = flag.Duration("stale-partial", 2*time.Hour, "Load a .partial file once untouched this long (a crashed hour)")
		full     = flag.Bool("full", false, "Load every file into an EMPTY table and load log (a reload); refuses a table that holds rows")
		standby  = flag.String("standby", "", "Load a standby capture's files from this folder beside the capture root: only messages whose sq the table lacks, once the main capture has reached past them (#78:C13)")
	)
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected argument %q: every option is a flag\n", flag.Arg(0))
		os.Exit(1)
	}
	if *standby != "" && *full {
		fmt.Fprintln(os.Stderr, "-standby adds to a loaded table; it can't be a --full reload")
		os.Exit(1)
	}
	if *workers < 1 || *batchSz < 1 {
		fmt.Fprintln(os.Stderr, "-workers and -batch must be at least 1")
		os.Exit(1)
	}
	for _, t := range []string{*table, *logTable} {
		if _, _, err := chparam.SplitTable(t); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	root := *src
	if root == "" {
		d, err := common.ResolvePath("", "IONIS_PSKR_DATA_DIR", "src", "PSKR data directory")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		root = filepath.Join(d, "capture")
	}
	// The capture root as a real folder: a walk does not enter a root that is a link, so a linked
	// root would read as no files at all, and with -standby as no unloaded main file. rootGiven is
	// it as configured, which -standby's folder sits beside.
	rootGiven, err := filepath.Abs(root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if r, err := filepath.EvalSymlinks(root); err != nil {
		fmt.Fprintf(os.Stderr, "capture root %s: %v -- nothing loaded\n", root, err)
		os.Exit(1)
	} else {
		root = r
	}
	chHost, err := common.ResolvePath(*host, "IONIS_CH_HOST", "host", "ClickHouse endpoint")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// The folder walked: the capture root, or with -standby the standby folder. Every file_path is
	// relative to the capture root either way, so a standby file's starts "../".
	walkRoot := root
	if *standby != "" {
		var err error
		var given string
		if root, err = filepath.Abs(root); err == nil {
			walkRoot, err = filepath.Abs(*standby)
			given = walkRoot
		}
		// Its parent resolved as the capture root was (the data folder may be reached through a
		// link), the folder itself not: a link there is refused below.
		if err == nil {
			var parent string
			if parent, err = filepath.EvalSymlinks(filepath.Dir(walkRoot)); err == nil {
				walkRoot = filepath.Join(parent, filepath.Base(walkRoot))
			}
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		// No standby folder is the usual state: no shift has happened. Anything else unreadable is
		// an error, as for the capture root. A link is refused: the walk would not enter it.
		fi, err := os.Lstat(walkRoot)
		if errors.Is(err, fs.ErrNotExist) {
			fmt.Printf("pskr-capture-ingest v%s\n  no standby folder %s: nothing to load\n", Version, walkRoot)
			return
		}
		if err != nil || !fi.IsDir() {
			fmt.Fprintf(os.Stderr, "-standby %s must be a folder, not a link or a file (%v)\n", walkRoot, err)
			os.Exit(1)
		}
		// A sibling of the capture root as configured (or of the folder it links to), so the two
		// walks never meet; every standby path is "../<folder>/..." either way.
		beside := filepath.Dir(given) == filepath.Dir(rootGiven) || filepath.Dir(walkRoot) == filepath.Dir(root)
		if p, err := filepath.EvalSymlinks(filepath.Dir(rootGiven)); err == nil && p == filepath.Dir(walkRoot) {
			beside = true
		}
		// And neither inside the other, as resolved (a capture root linking to its own parent would
		// put the standby folder in the main walk, loaded with no check).
		within := func(a, b string) bool {
			r, err := filepath.Rel(b, a)
			return err == nil && r != ".." && !strings.HasPrefix(r, ".."+string(filepath.Separator))
		}
		if within(walkRoot, root) || within(root, walkRoot) {
			beside = false
		}
		if !beside || walkRoot == root || filepath.Base(walkRoot) == filepath.Base(rootGiven) {
			fmt.Fprintf(os.Stderr, "-standby %s must be a folder beside the capture root %s\n", walkRoot, root)
			os.Exit(1)
		}
	}
	// One load at a time per table, a standby load or not: two runs could each find a file (or a
	// standby message) missing and both load it.
	unlock, err := lockLoad(*table)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer unlock()
	// A loaded file's file_path: relative to the capture root, so a standby file's is
	// "../<standby folder>/<its path there>".
	relOf := func(path string) string {
		if *standby == "" {
			rel, _ := filepath.Rel(root, path)
			return rel
		}
		rel, _ := filepath.Rel(walkRoot, path)
		return "../" + filepath.Base(walkRoot) + "/" + filepath.ToSlash(rel)
	}
	fmt.Printf("pskr-capture-ingest v%s\n  %s -> %s\n", Version, walkRoot, *table)
	ctx := context.Background()
	wm, err := watermark.LoadWatermarkTable(ctx, chHost, *logTable)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load watermark: %v\n", err)
		os.Exit(1)
	}
	conn, err := ch.Dial(ctx, ch.Options{Address: chHost})
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial %s: %v\n", chHost, err)
		os.Exit(1)
	}
	defer conn.Close()

	// The load log must hold reconciliation (ionis-core src/51), or every record would be refused.
	ldb, ltab, _ := chparam.SplitTable(*logTable)
	if err := chparam.RequireColumns(ctx, conn, ldb, ltab, map[string]string{"rows_read": "Nullable(UInt64)", "rejects": "Map(String, UInt64)"}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *full {
		for _, t := range []string{*table, *logTable} {
			n, err := chparam.Count(ctx, conn, t, "")
			if err != nil || n != 0 {
				fmt.Fprintf(os.Stderr, "--full loads only into an empty table: %s holds %d rows (%v)\n", t, n, err)
				os.Exit(1)
			}
		}
	}

	var todo []string
	onDisk, done, active, refused, unchecked := 0, 0, 0, 0, 0
	// An unreadable folder stops the run: a missing or half-mounted capture volume must never look
	// like "nothing to load", least of all to a --full reload that is about to replace the table.
	walkErr := filepath.WalkDir(walkRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		complete, partial := captureFile(d.Name())
		if !complete && !partial {
			return nil
		}
		onDisk++
		if partial && *standby != "" {
			active++ // a standby file is copied only once closed; a .partial is not its whole hour
			return nil
		}
		if partial {
			if fi, err := d.Info(); err != nil || time.Since(fi.ModTime()) < *stale {
				active++ // being written now, or too recently touched to call it abandoned
				return nil
			}
		}
		rel := relOf(path)
		if _, ok := wm[rel]; ok {
			done++
			return nil
		}
		todo = append(todo, path)
		return nil
	})
	if walkErr != nil {
		fmt.Fprintf(os.Stderr, "reading %s: %v -- nothing loaded\n", walkRoot, walkErr)
		os.Exit(1)
	}
	if *full && len(todo) == 0 {
		fmt.Fprintf(os.Stderr, "--full found no capture files to load under %s -- nothing loaded\n", root)
		os.Exit(1)
	}
	sort.Strings(todo)

	// With -standby: the main capture's files not yet loaded (being written, or a crashed hour not
	// yet old enough), which hold back any standby file they could overlap.
	var mainUnloaded []mainFile
	if *standby != "" {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if c, p := captureFile(d.Name()); d.IsDir() || (!c && !p) {
				return nil
			}
			rel, _ := filepath.Rel(root, path)
			if _, ok := wm[rel]; !ok {
				f := mainFile{rel: rel, start: captureStart(rel)}
				if fi, err := d.Info(); err == nil {
					f.mtime = fi.ModTime()
				}
				mainUnloaded = append(mainUnloaded, f)
			}
			return nil
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "reading %s: %v -- nothing loaded\n", root, err)
			os.Exit(1)
		}
		sort.Slice(mainUnloaded, func(i, j int) bool { return mainUnloaded[i].start.Before(mainUnloaded[j].start) })
	}

	// A file not in the load log must not already be in the table: that is a load whose record
	// was lost, and loading it again would hold its lines twice. (A --full run has an empty table.)
	if !*full {
		kept := todo[:0]
		for _, path := range todo {
			rel := relOf(path)
			n, err := chparam.Count(ctx, conn, *table, "file_path = {p:String}", chparam.String("p", rel))
			switch {
			case err != nil:
				fmt.Fprintf(os.Stderr, "  NOT LOADED %s: could not check %s for it: %v\n", rel, *table, err)
				unchecked++
			case n > 0:
				fmt.Fprintf(os.Stderr, "  REFUSED %s: %s already holds %d rows from it but the load log has no record\n", rel, *table, n)
				refused++
			default:
				kept = append(kept, path)
			}
		}
		todo = kept
	}

	type result struct {
		rel       string
		rows      []row
		truncated bool
		size      int64
		mtime     time.Time
		elapsed   time.Duration
		err       error
	}
	jobs, results := make(chan string), make(chan result)
	var wg sync.WaitGroup
	// With -standby, one file at a time, in path order: where two standby files hold one message,
	// the first by path is the row, whatever order parsing would finish in (a reload gives the same).
	if *standby != "" {
		*workers = 1
	}
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for path := range jobs {
				start := time.Now()
				rel := relOf(path)
				rows, trunc, err := parseFile(path)
				var size int64
				var mtime time.Time
				if fi, e := os.Stat(path); e == nil {
					size, mtime = fi.Size(), fi.ModTime()
				}
				results <- result{rel, rows, trunc, size, mtime, time.Since(start), err}
			}
		}()
	}
	go func() {
		for _, p := range todo {
			jobs <- p
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()

	b := newBatch()
	loaded, rows, failed, truncated, deferred := 0, 0, 0, 0, 0
	standbyLoaded := map[uint64]bool{} // sq loaded from standby files in this run, not yet committed
	for r := range results {
		if r.err != nil {
			fmt.Fprintf(os.Stderr, "  FAIL %s: %v\n", r.rel, r.err)
			failed++
			continue
		}
		if r.truncated && *standby != "" {
			// Standby files are put in place whole, by a rename, so one cut short is damaged, not
			// a copy in progress: loading its prefix would mark the whole file loaded. Not loaded,
			// and the run fails, so it is replaced (docs: the standby runbook).
			fmt.Fprintf(os.Stderr, "  FAIL %s: gzip stream cut short -- replace it from the standby's copy; not loaded\n", r.rel)
			failed++
			continue
		}
		if r.truncated {
			truncated++
			fmt.Printf("  %s: gzip stream cut short (crashed hour) -- %d lines readable, loaded as such\n", r.rel, len(r.rows))
		}
		keep, rejects := r.rows, map[string]uint64{} // one row per line, nothing rejected: read = loaded
		if *standby != "" {
			span := spanOf(r.rows)
			span, ok := widenForNoRx(span, r.rel, r.mtime)
			if !ok {
				fmt.Fprintf(os.Stderr, "  NOT LOADED %s: a message has no rx and the file's name or mtime gives no time -- no window to check for duplicates\n", r.rel)
				unchecked++
				continue
			}
			if span.messages > 0 {
				reached, err := mainCaptureReaches(ctx, conn, *table, span.lastRx.Add(skew))
				if err != nil {
					fmt.Fprintf(os.Stderr, "  NOT LOADED %s: %v\n", r.rel, err)
					unchecked++
					continue
				}
				if !reached {
					fmt.Printf("  %s: waits until the main capture is loaded past %s (its end + %s)\n", r.rel, span.lastRx.Add(skew).Format(time.RFC3339), skew)
					deferred++
					continue
				}
				if u, ok := unloadedOverlapping(mainUnloaded, span.firstRx.Add(-skew), span.lastRx.Add(skew)); ok {
					fmt.Printf("  %s: waits for the main capture's %s, not yet loaded\n", r.rel, u)
					deferred++
					continue
				}
			}
			have := map[uint64]bool{}
			if span.messages > 0 {
				var err error
				if have, err = sqsHeld(ctx, conn, *table, span.minSq, span.maxSq, span.firstRx, span.lastRx); err != nil {
					fmt.Fprintf(os.Stderr, "  NOT LOADED %s: %v\n", r.rel, err)
					unchecked++
					continue
				}
			}
			for q := range standbyLoaded {
				have[q] = true
			}
			keep, rejects = selectStandby(r.rows, have)
			for _, k := range keep {
				if q, ok := sqOf(k); ok {
					standbyLoaded[q] = true
				}
			}
			fmt.Printf("  %s: %d read, %d loaded, rejected %v\n", r.rel, len(r.rows), len(keep), rejects)
		}
		b.add(r.rel, keep)
		b.entries = append(b.entries, watermark.Load{FilePath: r.rel, FileSize: uint64(r.size),
			RowsRead: uint64(len(r.rows)), RowsLoaded: uint64(len(keep)), Rejects: rejects,
			ElapsedMs: uint32(r.elapsed.Milliseconds())})
		loaded++
		rows += len(keep)
		if b.rows >= *batchSz {
			if err := b.commit(ctx, conn, *table, *logTable); err != nil {
				fmt.Fprintln(os.Stderr, "  "+err.Error())
				os.Exit(1)
			}
			b = newBatch()
			clear(standbyLoaded) // committed: the table answers for these now
		}
	}
	if err := b.commit(ctx, conn, *table, *logTable); err != nil {
		fmt.Fprintln(os.Stderr, "  "+err.Error())
		os.Exit(1)
	}
	fmt.Printf("  %d capture files on disk: %d already loaded, %d still being written (skipped), %d loaded now (%d rows, %d crashed hours)\n",
		onDisk, done, active, loaded, rows, truncated)
	if deferred > 0 {
		fmt.Printf("  %d standby file(s) wait for the main capture to be loaded past them; a later run loads them\n", deferred)
	}
	if failed > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) could not be read -- not loaded, not watermarked\n", failed)
	}
	if refused > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) refused: rows in the table without a load record (reload)\n", refused)
	}
	if unchecked > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) not loaded: the check for rows already in the table failed (the next run tries again)\n", unchecked)
	}
	if failed > 0 || refused > 0 || unchecked > 0 {
		os.Exit(1)
	}
}
