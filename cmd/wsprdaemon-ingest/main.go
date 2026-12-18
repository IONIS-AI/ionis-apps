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
//
// A DAY FETCHED AGAIN (wsprdaemon-download -refetch, #78:C3). A loaded path whose file has changed
// (its size or its footer's rows against the load log's) is refused, unless the file's own fetch
// record says it replaced the copy the log has, kept in <src>/history/ (refetched.go). Then the
// earlier copy's rows are deleted from the table, checked gone, and the new file is loaded and
// reconciled like any other. A run that fails after the delete leaves the day empty in the table
// and says so; the next run finds the same state and loads it.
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
	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/chparam"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/parquetmeta"
	"github.com/IONIS-AI/ionis-apps/internal/watermark"
	"github.com/IONIS-AI/ionis-apps/internal/wdlayout"
)

var Version = "dev"

// col is a column as WsprDaemon's files hold it: its name and the type ClickHouse reads it as.
type col struct{ name, typ string }

// The layouts of WsprDaemon's spots and noise tables (internal/wdlayout).
var (
	spotsCols = fromLayout(wdlayout.Spots)
	noiseCols = fromLayout(wdlayout.Noise)
)

func fromLayout(l []wdlayout.Col) []col {
	out := make([]col, len(l))
	for i, c := range l {
		out[i] = col{c.Name, c.Type}
	}
	return out
}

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

// holds says whether a table column of type table keeps every value of a file column of type file
// exactly. The one conversion allowed is a millisecond timestamp into DateTime, and only for whole
// seconds, which each file is checked for (whole). Anything else must be the same type.
func holds(file, table string) (whole, ok bool) {
	if inner, isLC := strings.CutPrefix(table, "LowCardinality("); isLC {
		table = strings.TrimSuffix(inner, ")")
	}
	switch {
	case file == table:
		return false, true
	case strings.HasPrefix(file, "DateTime64(3") && (table == "DateTime64(3)" || strings.HasPrefix(table, "DateTime64(3, ")):
		return false, true // the same milliseconds; a time zone changes only how they are shown
	case strings.HasPrefix(file, "DateTime64(3") && (table == "DateTime" || strings.HasPrefix(table, "DateTime('")):
		// A time zone on the column changes how it is shown, not the seconds it stores.
		return true, true
	}
	return false, false
}

// tableName is the table column a file column loads into.
func tableName(c string) string {
	if c == "ingested_at" {
		return "wd_ingested_at"
	}
	return c
}

// columnTypes reads a table's column types.
func columnTypes(ctx context.Context, conn *ch.Client, db, tab string) (map[string]string, error) {
	out := map[string]string{}
	n, t := new(proto.ColStr), new(proto.ColStr)
	err := conn.Do(ctx, ch.Query{
		Body:       "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {t:String}",
		Parameters: []proto.Parameter{chparam.String("db", db), chparam.String("t", tab)},
		Result:     proto.Results{{Name: "name", Data: n}, {Name: "type", Data: t}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < n.Rows(); i++ {
				out[n.Row(i)] = t.Row(i)
			}
			return nil
		},
	})
	return out, err
}

// checkColumns refuses a file whose columns are not exactly the layout's.
func checkColumns(have []string, want []col) error {
	l := make([]wdlayout.Col, len(want))
	for i, c := range want {
		l[i] = wdlayout.Col{Name: c.name, Type: c.typ}
	}
	return wdlayout.Check(have, l)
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

// timedDays reads which files hold rows timed in the given UTC days of a table: day -> file paths.
// It reads by time, the table's sort key, so only around those days.
func timedDays(ctx context.Context, conn *ch.Client, table string, days map[string]bool) (map[string]map[string]bool, error) {
	out := map[string]map[string]bool{}
	sorted := make([]string, 0, len(days))
	for d := range days {
		sorted = append(sorted, d)
	}
	sort.Strings(sorted)
	lo, err := time.Parse("2006-01-02", sorted[0])
	if err != nil {
		return nil, err
	}
	hi, err := time.Parse("2006-01-02", sorted[len(sorted)-1])
	if err != nil {
		return nil, err
	}
	d, p := new(proto.ColStr), new(proto.ColStr)
	err = conn.Do(ctx, ch.Query{
		Body: "SELECT toString(toDate(time, 'UTC')) AS d, CAST(file_path AS String) AS p FROM " + table +
			" WHERE time >= toDateTime({lo:String}, 'UTC') AND time < toDateTime({hi:String}, 'UTC')" +
			" AND d IN (SELECT arrayJoin(splitByChar(',', {ds:String}))) GROUP BY d, p",
		Parameters: []proto.Parameter{chparam.String("ds", strings.Join(sorted, ",")),
			chparam.String("lo", lo.Format("2006-01-02")+" 00:00:00"), chparam.String("hi", hi.AddDate(0, 0, 1).Format("2006-01-02")+" 00:00:00")},
		Result: proto.Results{{Name: "d", Data: d}, {Name: "p", Data: p}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < d.Rows(); i++ {
				if out[d.Row(i)] == nil {
					out[d.Row(i)] = map[string]bool{}
				}
				out[d.Row(i)][p.Row(i)] = true
			}
			return nil
		},
	})
	return out, err
}

// dayOf is the UTC day a file's name gives, or "".
func dayOf(rel string) string {
	if m := dayName.FindStringSubmatch(filepath.Base(rel)); m != nil {
		return m[1]
	}
	return ""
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
		lock, err := common.OpenLock(filepath.Join("/tmp", "wsprdaemon-ingest-"+t+".lock"))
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
	// Every column of the files must go into a table column that holds it exactly: a narrower table
	// (an Int16 where the files have Float32) would cut values on insert without a word. Checked
	// once here; each file is then checked against the layout, and for whole seconds where a
	// millisecond timestamp goes into a DateTime.
	wholeSec := map[string][]string{}
	for k, t := range tables {
		db, tab, _ := chparam.SplitTable(t)
		have, err := columnTypes(ctx, conn, db, tab)
		if err != nil {
			fail("reading %s's columns: %v", t, err)
		}
		_, cols := kind(k + "/")
		for _, c := range cols {
			whole, ok := holds(c.typ, have[tableName(c.name)])
			if !ok {
				fail("%s.%s is %q, which does not hold the files' %s exactly -- nothing loaded (is ionis-core current?)",
					t, tableName(c.name), have[tableName(c.name)], c.typ)
			}
			if whole {
				wholeSec[k] = append(wholeSec[k], c.name)
			}
		}
	}
	// The load log must hold reconciliation, or the first file would be inserted and then refused
	// a record, leaving its rows without one.
	ldb, ltab, _ := chparam.SplitTable(*logTable)
	if err := chparam.RequireColumns(ctx, conn, ldb, ltab, map[string]string{"rows_read": "Nullable(UInt64)", "rejects": "Map(String, UInt64)"}); err != nil {
		fail("%v", err)
	}
	for _, t := range []string{*spotsTable, *noiseTable} {
		db, tab, _ := chparam.SplitTable(t)
		if err := chparam.RequireColumns(ctx, conn, db, tab, map[string]string{"file_path": "LowCardinality(String)", "fetched_day": "Date"}); err != nil {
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
	replacing := map[string]bool{} // loaded paths -refetch replaced: their old rows go first
	onDisk, done, unknown, changed := 0, 0, 0, 0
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
		if e, ok := wm[rel]; ok {
			// Loaded once already. A different file at the same path (a day fetched again after
			// the old one was moved aside) would otherwise be taken as loaded and never go in.
			fi, err := os.Stat(path) // the file, as the load measured it, not a link to it
			if err != nil {
				return err
			}
			// The size and the footer's rows, against the log's: a day fetched again can keep its
			// size, never its rows unless it is the same day (the downloader replaces only with at
			// least every row, and the footer is a few bytes to read).
			rows := int64(-1)
			if m, err := parquetmeta.Read(path); err == nil {
				rows = m.Rows
			}
			if uint64(fi.Size()) != e.FileSize || rows < 0 || uint64(rows) != e.RowCount {
				// A day wsprdaemon-download -refetch replaced, its earlier copy kept: loaded in
				// place of that copy's rows. Any other change is refused.
				if kept, ok := refetched(root, rel, fi.Size(), rows, e); ok {
					fmt.Printf("  %s: fetched again (%d bytes, %d rows; was %d, %d; kept as %s): its rows replace the earlier copy's\n",
						rel, fi.Size(), rows, e.FileSize, e.RowCount, kept)
					replacing[rel] = true
					todo = append(todo, path)
					return nil
				}
				fmt.Fprintf(os.Stderr, "  REFUSED %s: %d bytes, %d rows, but the load log has it loaded at %d bytes, %d rows: a different file at the same path (reload)\n",
					rel, fi.Size(), rows, e.FileSize, e.RowCount)
				changed++
				return nil
			}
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

	// One day of a table comes from one file: the minute 0-9 extract beside a full day of the same
	// date, or a copy of the archive under another folder, would put the same rows in twice, and
	// the checks by path see different files. Two files for one day are both refused before either
	// is loaded, and a day the table already holds from another file is refused too.
	conflict := map[string][]string{} // a file -> the others for its table and day
	{
		byDay := map[string][]string{}
		for _, path := range todo {
			rel, _ := filepath.Rel(root, path)
			rel = filepath.ToSlash(rel)
			k, _ := kind(rel)
			if day := dayOf(rel); day != "" {
				byDay[k+" "+day] = append(byDay[k+" "+day], rel)
			}
		}
		for _, rels := range byDay {
			if len(rels) > 1 {
				for _, r := range rels {
					conflict[r] = rels
				}
			}
		}
	}
	// The day each loaded file is named for, from the load log: no table scan. The days its rows
	// are timed in are read per file to load, by time.
	named := map[string]map[string]map[string]bool{} // table kind -> day -> files
	addNamed := func(rel string) {
		k, _ := kind(rel)
		if d := dayOf(rel); d != "" {
			if named[k] == nil {
				named[k] = map[string]map[string]bool{}
			}
			if named[k][d] == nil {
				named[k][d] = map[string]bool{}
			}
			named[k][d][rel] = true
		}
	}
	for rel := range wm {
		addNamed(rel)
	}

	loaded, rows, failed, refused, unchecked := 0, uint64(0), 0, changed, 0
files:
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
		layout := wdlayout.Spots
		if k == "noise" {
			layout = wdlayout.Noise
		}
		if err == nil {
			err = wdlayout.CheckTypes(path, layout) // read as the layout's types, so none narrowed
		}
		if err == nil {
			err = wdlayout.WholeSeconds(path, meta.Rows, wholeSec[k]...)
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
		if have > 0 && !replacing[rel] {
			fmt.Fprintf(os.Stderr, "  REFUSED %s: %s already holds %d rows from it but the load log has no record\n", rel, table, have)
			refused++
			continue
		}
		if others, ok := conflict[rel]; ok {
			fmt.Fprintf(os.Stderr, "  REFUSED %s: %s on disk comes from more than one file (%s); none of them is loaded\n",
				rel, day, strings.Join(others, ", "))
			refused++
			continue
		}
		// Every day the file touches, by its name and by its rows' times, must be held by no other
		// file, by either measure: checked before anything of it is inserted.
		touches, _, err := wdlayout.Days(path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "  FAIL %s: reading its rows' times: %v\n", rel, err)
			failed++
			continue
		}
		touches[day] = true
		timed, err := timedDays(ctx, conn, table, touches)
		if err != nil {
			fmt.Fprintf(os.Stderr, "  NOT LOADED %s: could not check %s for its days: %v\n", rel, table, err)
			unchecked++
			continue
		}
		for d := range touches {
			for _, owners := range []map[string]bool{named[k][d], timed[d]} {
				for p := range owners {
					if p != rel {
						fmt.Fprintf(os.Stderr, "  REFUSED %s: it has rows for %s, which %s already holds from %s\n", rel, d, table, p)
						refused++
						continue files
					}
				}
			}
		}
		if replacing[rel] && have > 0 {
			// The earlier copy's rows out, waited for, and checked gone; then this file goes in as
			// any other. Stopped between the two, the next run finds the path still logged at the old
			// size with the kept copy beside it, deletes nothing more and loads it.
			if err := conn.Do(ctx, ch.Query{
				Body:       "DELETE FROM " + table + " WHERE " + inFile + " SETTINGS lightweight_deletes_sync = 2",
				Parameters: []proto.Parameter{chparam.String("p", rel)},
			}); err != nil {
				fail("  FAIL %s: deleting the earlier copy's %d rows: %v -- stopped; nothing loaded for it", rel, have, err)
			}
			left, err := chparam.Count(ctx, conn, table, inFile, chparam.String("p", rel))
			if err != nil || left != 0 {
				fail("  FAIL %s: after deleting the earlier copy's rows %s holds %d of them (%v) -- stopped; nothing loaded for it", rel, table, left, err)
			}
			fmt.Printf("  %s: the earlier copy's %d rows deleted\n", rel, have)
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
		addNamed(rel) // and its rows are in the table, where the next file's look by time finds them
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
		fmt.Fprintf(os.Stderr, "%d file(s) refused: their rows, or rows for their day from another file, are already in the table (see REFUSED; reload)\n", refused)
	}
	if unchecked > 0 {
		fmt.Fprintf(os.Stderr, "%d file(s) not loaded: the check for rows already in the table failed (the next run tries again)\n", unchecked)
	}
	if failed > 0 || refused > 0 || unchecked > 0 || unknown > 0 {
		os.Exit(1)
	}
}
