// wsprdaemon-ingest loads WsprDaemon's daily Parquet files into wspr.wsprdaemon_raw (spots) and
// wspr.wsprdaemon_noise (noise), as WsprDaemon serves them (ionis-core 52-wsprdaemon.sql).
//
// It reads $IONIS_WSPR_DATA_DIR/wsprdaemon/<folder>/YYYY-MM-DD.parquet and never touches the
// network beyond this machine's ClickHouse. A folder whose name starts with "spots" holds spots, one
// starting with "noise" holds noise; the file name is the UTC day it covers.
//
// HOW. Each file goes in through ClickHouse's own Parquet reader, over HTTP to ClickHouse on this
// machine (loopback only), with the columns named: no Parquet library in this program. Every column
// is kept as served; WsprDaemon's ingested_at becomes wd_ingested_at, and our ingested_at is the load
// time. WsprDaemon's id is an ALIAS in its database and in ours, so no file holds it.
//
// RECONCILIATION. The row count comes from the file's own footer (internal/parquetmeta), read before
// the insert and independent of it. After the insert the table must hold exactly that many rows from
// the file, and ClickHouse must report writing that many. Nothing is rejected: a value a column
// cannot hold fails the whole file, which is then not recorded. A file whose columns differ from
// WsprDaemon's layout (a column missing, or one WsprDaemon added) is not loaded, so a new column is
// never silently dropped.
//
// Recorded per file in wspr.wsprdaemon_ingest_log, only after its rows are in and counted.
package main

import (
	"context"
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
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/IONIS-AI/ionis-apps/internal/chparam"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/parquetmeta"
	"github.com/IONIS-AI/ionis-apps/internal/watermark"
)

var Version = "dev"

// col is a column as WsprDaemon's files hold it: its name and the type ClickHouse reads it as.
type col struct{ name, typ string }

// The layouts of WsprDaemon's spots and noise tables, as its Parquet exports hold them (its
// LowCardinality strings come out as String and its DateTime as DateTime64(3, 'UTC')).
var (
	spotsCols = []col{
		{"time", "DateTime64(3, 'UTC')"}, {"band", "Int16"}, {"rx_sign", "String"}, {"rx_lat", "Float32"},
		{"rx_lon", "Float32"}, {"rx_loc", "String"}, {"tx_sign", "String"}, {"tx_lat", "Float32"},
		{"tx_lon", "Float32"}, {"tx_loc", "String"}, {"distance", "Int32"}, {"azimuth", "Int16"},
		{"rx_azimuth", "Int16"}, {"frequency", "UInt64"}, {"power", "Int8"}, {"snr", "Int8"}, {"drift", "Int8"},
		{"version", "Nullable(String)"}, {"code", "Int8"}, {"frequency_mhz", "Float64"}, {"rx_id", "String"},
		{"v_lat", "Float32"}, {"v_lon", "Float32"}, {"c2_noise", "Float32"}, {"sync_quality", "UInt16"},
		{"dt", "Float32"}, {"decode_cycles", "UInt32"}, {"jitter", "Int16"}, {"rms_noise", "Float32"},
		{"blocksize", "UInt16"}, {"metric", "Int32"}, {"osd_decode", "UInt8"}, {"nhardmin", "UInt16"},
		{"ipass", "UInt8"}, {"proxy_upload", "UInt8"}, {"ov_count", "UInt32"}, {"rx_status", "String"},
		{"band_m", "Int16"}, {"ingested_at", "DateTime64(3, 'UTC')"},
	}
	noiseCols = []col{
		{"time", "DateTime64(3, 'UTC')"}, {"site", "String"}, {"receiver", "String"}, {"rx_loc", "String"},
		{"band", "String"}, {"rms_level", "Float32"}, {"c2_level", "Float32"}, {"ov", "Int32"},
		{"ingested_at", "DateTime64(3, 'UTC')"},
	}
)

var dayName = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})\.parquet$`)

// safePath is what a file's relative path may hold. It travels as an HTTP query parameter, which
// ClickHouse reads as escaped text, so a backslash, tab or newline would arrive changed and the
// rows would carry a different path from the one counted and recorded. Refused, not escaped.
var safePath = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)

// kind is which WsprDaemon table a file holds, by its folder.
func kind(rel string) (string, []col) {
	top := strings.SplitN(filepath.ToSlash(rel), "/", 2)[0]
	switch {
	case strings.HasPrefix(top, "spots"):
		return "spots", spotsCols
	case strings.HasPrefix(top, "noise"):
		return "noise", noiseCols
	}
	return "", nil
}

// checkColumns refuses a file whose columns are not exactly the layout's.
func checkColumns(have []string, want []col) error {
	h := map[string]bool{}
	for _, c := range have {
		h[c] = true
	}
	var missing, extra []string
	w := map[string]bool{}
	for _, c := range want {
		w[c.name] = true
		if !h[c.name] {
			missing = append(missing, c.name)
		}
	}
	for _, c := range have {
		if !w[c] {
			extra = append(extra, c)
		}
	}
	if len(missing) > 0 || len(extra) > 0 {
		return fmt.Errorf("columns differ from WsprDaemon's layout: missing %v, not in the table %v", missing, extra)
	}
	return nil
}

// insertQuery is the INSERT that reads one file through ClickHouse's Parquet reader. The file path
// and day are query parameters, never SQL text.
func insertQuery(table string, cols []col) string {
	var names, structure []string
	for _, c := range cols {
		structure = append(structure, c.name+" "+strings.ReplaceAll(c.typ, "'", `\'`))
		if c.name != "ingested_at" {
			names = append(names, c.name)
		}
	}
	list := strings.Join(names, ", ")
	// Every row, as the source has it (bronze): a row outside the file's day is kept and found by
	// the audit, not dropped here, which would also commit part of a file before failing it.
	return fmt.Sprintf("INSERT INTO %s (%s, wd_ingested_at, file_path, fetched_day) SELECT %s, ingested_at, {fp:String}, {day:Date} FROM input('%s') FORMAT Parquet",
		table, list, list, strings.Join(structure, ", "))
}

// openLock opens a lock file another account may have made. In a sticky, world-writable folder
// such as /tmp, the kernel refuses O_CREAT on an existing file another user owns
// (fs.protected_regular), so an existing file is opened read-only, which is enough for flock.
// It opens without blocking and without following a link, and accepts only a regular file, so a
// FIFO or link planted at the path is an error, not a hang or someone else's file.
func openLock(path string) (*os.File, error) {
	const flags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW
	f, err := os.OpenFile(path, os.O_RDONLY|flags, 0)
	if errors.Is(err, fs.ErrNotExist) {
		f, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDONLY|flags, 0o644)
		if err == nil {
			// Readable by every loader account whatever this one's umask, or the next is refused.
			if err = f.Chmod(0o644); err != nil {
				f.Close()
				return nil, err
			}
		} else if errors.Is(err, fs.ErrExist) {
			f, err = os.OpenFile(path, os.O_RDONLY|flags, 0) // made by another run a moment ago
		}
	}
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	return f, nil
}

// loopbackHTTP checks the ClickHouse HTTP endpoint is plain HTTP on this machine.
func loopbackHTTP(s string) (*url.URL, error) {
	u, err := url.Parse(s)
	if err != nil {
		return nil, err
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	if u.Scheme != "http" || u.User != nil || (host != "localhost" && (ip == nil || !ip.IsLoopback())) || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("-http must be http://<loopback>:<port> (ClickHouse on this machine), not %q", s)
	}
	return u, nil
}

// httpInsert sends the file as the INSERT's data and returns the rows ClickHouse reports written.
func httpInsert(ctx context.Context, endpoint *url.URL, query, rel, day, path string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	q := url.Values{}
	q.Set("query", query)
	q.Set("param_fp", rel)
	q.Set("param_day", day)
	q.Set("send_progress_in_http_headers", "0")
	// A null in a column the table can't hold NULL in must fail the file, not become a default,
	// whatever the server profile says.
	q.Set("input_format_null_as_default", "0")
	u := *endpoint
	u.Path = "/"
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), f)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	client := &http.Client{Timeout: 30 * time.Minute,
		// Loopback only, so never follow a redirect somewhere else.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("ClickHouse answered with a redirect; refused")
		}}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("ClickHouse answered %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var sum struct {
		Written string `json:"written_rows"`
	}
	if err := json.Unmarshal([]byte(resp.Header.Get("X-ClickHouse-Summary")), &sum); err != nil {
		return 0, fmt.Errorf("no readable X-ClickHouse-Summary: %w", err)
	}
	return strconv.ParseUint(sum.Written, 10, 64)
}

func main() {
	var (
		src        = flag.String("src", "", "WsprDaemon data folder (default: $IONIS_WSPR_DATA_DIR/wsprdaemon)")
		host       = flag.String("host", "", "ClickHouse native host:port, for the load log and counts (default: $IONIS_CH_HOST)")
		httpURL    = flag.String("http", "http://127.0.0.1:8123", "ClickHouse HTTP endpoint on this machine, for the Parquet inserts")
		spotsTable = flag.String("table", "wspr.wsprdaemon_raw", "Spots table")
		noiseTable = flag.String("noise-table", "wspr.wsprdaemon_noise", "Noise table")
		logTable   = flag.String("log-table", "wspr.wsprdaemon_ingest_log", "Load log")
		full       = flag.Bool("full", false, "Load every file into EMPTY tables and load log (a reload); refuses a table that holds rows")
	)
	flag.Parse()
	fail := func(format string, a ...any) {
		fmt.Fprintf(os.Stderr, format+"\n", a...)
		os.Exit(1)
	}
	for _, t := range []string{*spotsTable, *noiseTable, *logTable} {
		if _, _, err := chparam.SplitTable(t); err != nil {
			fail("%v", err)
		}
	}
	endpoint, err := loopbackHTTP(*httpURL)
	if err != nil {
		fail("%v", err)
	}
	root := *src
	if root == "" {
		d, err := common.ResolvePath("", "IONIS_WSPR_DATA_DIR", "src", "WSPR data directory")
		if err != nil {
			fail("%v", err)
		}
		root = filepath.Join(d, "wsprdaemon")
	}
	chHost, err := common.ResolvePath(*host, "IONIS_CH_HOST", "host", "ClickHouse endpoint")
	if err != nil {
		fail("%v", err)
	}
	fmt.Printf("wsprdaemon-ingest v%s\n  %s -> %s, %s\n", Version, root, *spotsTable, *noiseTable)
	ctx := context.Background()
	// One run at a time over these files, from reading the load log to the last record: two runs
	// could both find a file unloaded and both insert it.
	// One lock per table written (spots, noise, log; each once), taken in name order, in /tmp
	// whatever TMPDIR says: every run writing any of them shares that lock, and the data folder may
	// be read-only. A systemd unit running this must not set PrivateTmp, which would give it a /tmp
	// of its own.
	locked := []string{*spotsTable, *noiseTable, *logTable}
	sort.Strings(locked)
	for i, t := range locked {
		if i > 0 && t == locked[i-1] {
			continue
		}
		lock, err := openLock(filepath.Join("/tmp", "wsprdaemon-ingest-"+t+".lock"))
		if err != nil {
			fail("lock: %v", err)
		}
		defer lock.Close()
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			fail("another wsprdaemon-ingest is loading into %s (%v) -- nothing loaded", t, err)
		}
	}
	wm, err := watermark.LoadWatermarkTable(ctx, chHost, *logTable)
	if err != nil {
		fail("load log: %v", err)
	}
	conn, err := ch.Dial(ctx, ch.Options{Address: chHost})
	if err != nil {
		fail("dial %s: %v", chHost, err)
	}
	defer conn.Close()

	tables := map[string]string{"spots": *spotsTable, "noise": *noiseTable}
	// The load log must hold reconciliation, or the first file would be inserted and then refused
	// a record, leaving its rows without one.
	ldb, ltab, _ := chparam.SplitTable(*logTable)
	if err := chparam.RequireColumns(ctx, conn, ldb, ltab, map[string]string{"rows_read": "Nullable(UInt64)", "rejects": "Map(String, UInt64)"}); err != nil {
		fail("%v", err)
	}
	for _, t := range []string{*spotsTable, *noiseTable} {
		db, tab, _ := chparam.SplitTable(t)
		if err := chparam.RequireColumns(ctx, conn, db, tab, map[string]string{"wd_ingested_at": "DateTime", "file_path": "LowCardinality(String)", "fetched_day": "Date"}); err != nil {
			fail("%v", err)
		}
	}
	if *full {
		for _, t := range []string{*spotsTable, *noiseTable, *logTable} {
			n, err := chparam.Count(ctx, conn, t, "")
			if err != nil || n != 0 {
				fail("--full loads only into empty tables: %s holds %d rows (%v)", t, n, err)
			}
		}
	}

	// An unreadable folder stops the run: a missing data volume must never look like "nothing to
	// load", least of all to a --full reload that is about to replace the tables.
	var todo []string
	onDisk, done, unknown := 0, 0, 0
	walkErr := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".parquet") {
			return nil
		}
		onDisk++
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if k, _ := kind(rel); k == "" {
			fmt.Fprintf(os.Stderr, "  SKIPPED %s: not under a spots* or noise* folder\n", rel)
			unknown++
			return nil
		}
		if _, ok := wm[rel]; ok {
			done++
			return nil
		}
		todo = append(todo, path)
		return nil
	})
	if walkErr != nil {
		fail("reading %s: %v -- nothing loaded", root, walkErr)
	}
	if *full && len(todo) == 0 {
		fail("--full found no WsprDaemon files under %s -- nothing loaded", root)
	}
	sort.Strings(todo)

	loaded, rows, failed, refused, unchecked := 0, uint64(0), 0, 0, 0
	for _, path := range todo {
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		k, cols := kind(rel)
		table := tables[k]
		start := time.Now()
		if !safePath.MatchString(rel) {
			fmt.Fprintf(os.Stderr, "  FAIL %s: the path may hold only letters, digits, . _ / -\n", rel)
			failed++
			continue
		}
		m := dayName.FindStringSubmatch(filepath.Base(rel))
		if m == nil {
			fmt.Fprintf(os.Stderr, "  FAIL %s: the name is not YYYY-MM-DD.parquet\n", rel)
			failed++
			continue
		}
		day := m[1]
		if _, err := time.Parse("2006-01-02", day); err != nil {
			fmt.Fprintf(os.Stderr, "  FAIL %s: %v\n", rel, err)
			failed++
			continue
		}
		fi, err := os.Stat(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "  FAIL %s: %v\n", rel, err)
			failed++
			continue
		}
		meta, err := parquetmeta.Read(path)
		if err == nil {
			err = checkColumns(meta.Columns, cols)
		}
		if err == nil && meta.Rows < 0 {
			err = errors.New("negative row count in the footer")
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "  FAIL %s: %v\n", rel, err)
			failed++
			continue
		}
		// The file's rows, at any time: an earlier loader wrote rows outside the file's day, and a
		// day-scoped look would miss them. file_path is LowCardinality, so this is a cheap scan.
		const inFile = "file_path = {p:String}"
		// A file not in the load log must not already be in the table: that is a load whose
		// record was lost, and loading it again would hold its rows twice.
		have, err := chparam.Count(ctx, conn, table, inFile, chparam.String("p", rel))
		if err != nil {
			fmt.Fprintf(os.Stderr, "  NOT LOADED %s: could not check %s for it: %v\n", rel, table, err)
			unchecked++
			continue
		}
		if have > 0 {
			fmt.Fprintf(os.Stderr, "  REFUSED %s: %s already holds %d rows from it but the load log has no record\n", rel, table, have)
			refused++
			continue
		}
		written, err := httpInsert(ctx, endpoint, insertQuery(table, cols), rel, day, path)
		if err != nil {
			// Some of its rows may be in: the next run refuses the file until it is reloaded.
			fail("  FAIL %s: insert: %v -- stopped; nothing recorded for it", rel, err)
		}
		after, err := chparam.Count(ctx, conn, table, inFile, chparam.String("p", rel))
		if err != nil {
			fail("  FAIL %s: counting its rows after the insert: %v -- stopped; nothing recorded for it", rel, err)
		}
		if written != uint64(meta.Rows) || after != uint64(meta.Rows) {
			fail("  FAIL %s: the file holds %d rows, ClickHouse wrote %d, the table has %d -- stopped; nothing recorded for it (reload)",
				rel, meta.Rows, written, after)
		}
		load := watermark.Load{FilePath: rel, FileSize: uint64(fi.Size()), RowsRead: uint64(meta.Rows), RowsLoaded: after,
			Rejects: map[string]uint64{}, ElapsedMs: uint32(time.Since(start).Milliseconds())}
		if err := watermark.InsertLoads(ctx, conn, *logTable, []watermark.Load{load}); err != nil {
			fail("  FAIL %s: load log: %v (its rows are in %s without a record: the next run refuses it; reload)", rel, err, table)
		}
		fmt.Printf("  %s: %d rows\n", rel, after)
		loaded++
		rows += after
	}
	fmt.Printf("  %d WsprDaemon files on disk: %d already loaded, %d loaded now (%d rows)\n", onDisk, done, loaded, rows)
	if unknown > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) skipped: not under a spots* or noise* folder\n", unknown)
	}
	if failed > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) could not be loaded -- not recorded\n", failed)
	}
	if refused > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) refused: rows in the table without a load record (reload)\n", refused)
	}
	if unchecked > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) not loaded: the check for rows already in the table failed (the next run tries again)\n", unchecked)
	}
	if failed > 0 || refused > 0 || unchecked > 0 || unknown > 0 {
		os.Exit(1)
	}
}
