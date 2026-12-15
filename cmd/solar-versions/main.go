// solar-versions keeps every version of each solar index value, with when we first received it
// (KI7MT/ki7mt-ai-lab-devel#78, B6; tables and rules in ionis-core src/54-solar_asof_versions.sql
// and IONIS Data Spec 5.1.0).
//
// WHY. A daily index joined by date leaks later revisions into a training row: GFZ's Kp is
// provisional and then definitive, SIDC and Penticton revise, NOAA's estimated Kp settles over
// hours. The *_bronze tables hold only the latest copy of each file. The raw layer keeps every
// fetch that changed (history/YYYY/MM/DD/HHMMSS-<file>.gz with a .meta.json); this replays those
// copies, in fetch order, into append-only *_versions tables.
//
// ONE PASS FOR BACKFILL AND DAILY. Each run reads every kept copy of each feed that has no row in
// solar.ingest_log yet, oldest first. The first run is the backfill; every later run finds only
// the copies kept since. A copy is logged only after its versions are counted back from the table.
//
// PER COPY, PER KEY: a new key or changed values -> a row; unchanged -> nothing; the same values
// with an earlier first_seen (only across the downloader fix) -> a confirmation row; a key a
// complete copy no longer holds, inside its coverage -> a withdrawn row with NULL values.
//
// first_seen is the receipt. A copy whose .meta.json says fetched_at_kind "receipt" was dated after
// its body was read; an older copy's fetched_at is the request's start in whole seconds, so it is
// moved on by legacyBound, the downloaders' timeout plus the truncated second: no response can
// have arrived later. copy_order is fetched_at as recorded, and decides which version is newest.
package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/chparam"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/watermark"
)

var Version = "dev"

// legacyBound is added to a legacy copy's fetched_at: the downloaders' 5-minute HTTP timeout (no
// unit or script on the host passes another, checked 2026-12-15) plus the second fetched_at was
// truncated to.
const legacyBound = 5*time.Minute + time.Second

// maxWithdrawals is how many keys one copy of a whole-series file may withdraw (-max-withdrawals).
var maxWithdrawals = 10

// logDB holds ingest_log and the versions tables: solar, or a scratch database for a trial run.
var logDB = "solar"

// kept is one kept copy on disk.
type kept struct {
	rel  string // relative to the solar data dir
	path string
	meta common.FetchRecord
}

var copyName = regexp.MustCompile(`^[0-9]{6}-(.+)\.gz$`)

// listCopies returns the kept copies of file under dir/history, oldest first (the path sorts by
// fetch time: YYYY/MM/DD/HHMMSS).
func listCopies(dir, file string) ([]kept, error) {
	root := filepath.Join(dir, "history")
	var out []kept
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) && p == root {
				return filepath.SkipAll
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		m := copyName.FindStringSubmatch(d.Name())
		if m == nil || m[1] != file {
			return nil
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		mb, err := os.ReadFile(strings.TrimSuffix(p, ".gz") + ".meta.json")
		if os.IsNotExist(err) {
			// KeepFetch writes the body, then its record: the record is the commit. A body
			// without one is a fetch interrupted between the two (or being written now). It
			// cannot be dated, so it is not a copy; it is named, and it blocks nothing.
			fmt.Printf("  NOTE %s has no .meta.json: not a kept copy, skipped\n", filepath.ToSlash(rel))
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s.meta.json: %w", strings.TrimSuffix(rel, ".gz"), err)
		}
		var meta common.FetchRecord
		if err := json.Unmarshal(mb, &meta); err != nil {
			return fmt.Errorf("%s.meta.json: %w", strings.TrimSuffix(rel, ".gz"), err)
		}
		out = append(out, kept{rel: filepath.ToSlash(rel), path: p, meta: meta})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].rel < out[j].rel })
	return out, err
}

// times returns copy_order and first_seen for a copy.
func times(m common.FetchRecord) (copyOrder, firstSeen time.Time, err error) {
	if m.FetchedAtKind == "receipt" {
		t, err := time.Parse(common.ReceiptLayout, m.FetchedAt)
		if err != nil {
			return t, t, fmt.Errorf("fetched_at %q: %w", m.FetchedAt, err)
		}
		return t.UTC(), t.UTC(), nil
	}
	if m.FetchedAtKind != "" {
		return time.Time{}, time.Time{}, fmt.Errorf("fetched_at_kind %q is not one this program knows", m.FetchedAtKind)
	}
	t, err := time.Parse(time.RFC3339, m.FetchedAt)
	if err != nil {
		return t, t, fmt.Errorf("fetched_at %q: %w", m.FetchedAt, err)
	}
	return t.UTC(), t.UTC().Add(legacyBound), nil
}

// readCopy decompresses a copy and checks it against its record's SHA-256.
func readCopy(k kept) ([]byte, error) {
	fh, err := os.Open(k.path)
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	zr, err := gzip.NewReader(fh)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", k.rel, err)
	}
	body, err := io.ReadAll(zr)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", k.rel, err)
	}
	sum := sha256.Sum256(body)
	if got := hex.EncodeToString(sum[:]); got != k.meta.SHA256 {
		return nil, fmt.Errorf("%s: SHA-256 %s, its record says %s: refusing a copy that is not what was fetched", k.rel, got, k.meta.SHA256)
	}
	return body, nil
}

// loadState reads each key's latest version: the newest by copy_order, then load time.
func loadState(ctx context.Context, conn *ch.Client, fd feed) (map[string]*version, error) {
	cols := append(append([]column{}, fd.keys...), fd.vals...)
	exprs := make([]string, 0, len(cols)+2)
	res := proto.Results{}
	keyCols := make([]*proto.ColFloat64, len(fd.keys))
	valCols := make([]*proto.ColNullable[float64], len(fd.vals))
	for i, c := range fd.keys {
		keyCols[i] = new(proto.ColFloat64)
		exprs = append(exprs, c.readExpr()+" AS k"+fmt.Sprint(i))
		res = append(res, proto.ResultColumn{Name: "k" + fmt.Sprint(i), Data: keyCols[i]})
	}
	for i, c := range fd.vals {
		valCols[i] = proto.NewColNullable[float64](new(proto.ColFloat64))
		exprs = append(exprs, "toNullable("+c.readExpr()+") AS v"+fmt.Sprint(i))
		res = append(res, proto.ResultColumn{Name: "v" + fmt.Sprint(i), Data: valCols[i]})
	}
	var wd proto.ColUInt8
	var fs proto.ColInt64
	var srcCol proto.ColStr
	res = append(res, proto.ResultColumn{Name: "withdrawn", Data: &wd}, proto.ResultColumn{Name: "fs", Data: &fs},
		proto.ResultColumn{Name: "source_file", Data: &srcCol})
	exprs = append(exprs, "withdrawn", "toUnixTimestamp64Milli(first_seen) AS fs", "source_file")
	q := fmt.Sprintf("SELECT %s FROM %s ORDER BY copy_order, ingested_at", strings.Join(exprs, ", "), fd.table)
	state := map[string]*version{}
	err := conn.Do(ctx, ch.Query{Body: q, Result: res, OnResult: func(ctx context.Context, b proto.Block) error {
		for r := 0; r < b.Rows; r++ {
			v := &version{key: make([]float64, len(fd.keys)), vals: make([]*float64, len(fd.vals))}
			for i := range keyCols {
				v.key[i] = keyCols[i].Row(r)
			}
			for i := range valCols {
				if n := valCols[i].Row(r); n.Set {
					v.vals[i] = f(n.Value)
				}
			}
			v.withdrawn = wd.Row(r) == 1
			v.firstSeen = time.UnixMilli(fs.Row(r)).UTC()
			v.src = srcCol.Row(r)
			state[keyString(v.key)] = v
		}
		return nil
	}})
	return state, err
}

func countFor(ctx context.Context, conn *ch.Client, table, rel string) (uint64, error) {
	var c proto.ColUInt64
	err := conn.Do(ctx, ch.Query{
		Body:       fmt.Sprintf("SELECT count() FROM %s WHERE source_file = {f:String}", table),
		Parameters: []proto.Parameter{chparam.String("f", rel)},
		Result:     proto.Results{{Name: "count()", Data: &c}},
	})
	if err != nil {
		return 0, err
	}
	if c.Rows() != 1 {
		return 0, fmt.Errorf("count() returned %d rows", c.Rows())
	}
	return c.Row(0), nil
}

func insertRows(ctx context.Context, conn *ch.Client, fd feed, ci copyInfo, sha string, rows []out) error {
	if len(rows) == 0 {
		return nil
	}
	cols := append(append([]column{}, fd.keys...), fd.vals...)
	bs := make([]builder, len(cols))
	for i, c := range cols {
		bs[i] = newBuilder(c.kind)
	}
	var wd, asof proto.ColUInt8
	order := new(proto.ColDateTime64).WithPrecision(proto.PrecisionMilli).WithLocation(time.UTC)
	seen := new(proto.ColDateTime64).WithPrecision(proto.PrecisionMilli).WithLocation(time.UTC)
	var src, sum proto.ColStr
	asofKnown := uint8(1)
	if ci.baseline {
		asofKnown = 0
	}
	for _, o := range rows {
		for i := range fd.keys {
			bs[i].add(&o.key[i])
		}
		for i := range fd.vals {
			bs[len(fd.keys)+i].add(o.vals[i])
		}
		if o.withdrawn {
			wd.Append(1)
		} else {
			wd.Append(0)
		}
		order.Append(ci.copyOrder)
		seen.Append(ci.firstSeen)
		asof.Append(asofKnown)
		src.Append(ci.rel)
		sum.Append(sha)
	}
	input := proto.Input{}
	names := make([]string, 0, len(cols)+6)
	for i, c := range cols {
		input = append(input, proto.InputColumn{Name: c.name, Data: bs[i].data})
		names = append(names, c.name)
	}
	input = append(input,
		proto.InputColumn{Name: "withdrawn", Data: &wd},
		proto.InputColumn{Name: "copy_order", Data: order},
		proto.InputColumn{Name: "first_seen", Data: seen},
		proto.InputColumn{Name: "asof_known", Data: &asof},
		proto.InputColumn{Name: "source_file", Data: &src},
		proto.InputColumn{Name: "source_sha256", Data: &sum},
	)
	names = append(names, "withdrawn", "copy_order", "first_seen", "asof_known", "source_file", "source_sha256")
	return conn.Do(ctx, ch.Query{
		Body:  fmt.Sprintf("INSERT INTO %s (%s) VALUES", fd.table, strings.Join(names, ", ")),
		Input: input,
	})
}

func runFeed(ctx context.Context, conn *ch.Client, dir string, fd feed, done map[string]watermark.Entry, dry bool) error {
	copies, err := listCopies(dir, fd.file)
	if err != nil {
		return err
	}
	// The newest copy of this feed processed, from ingest_log, whether or not its file is
	// still on disk.
	var todo []kept
	newestDone := ""
	for rel := range done {
		if strings.HasSuffix(rel, "-"+fd.file+".gz") && rel > newestDone {
			newestDone = rel
		}
	}
	for _, k := range copies {
		if _, ok := done[k.rel]; !ok {
			todo = append(todo, k)
		}
	}
	// A copy older than one already processed cannot be put in its place: the versions after it
	// were diffed without it. Restoring one needs a replay from the start.
	for _, k := range todo {
		if k.rel < newestDone {
			return fmt.Errorf("%s is older than %s, already processed: replaying out of order would misdate versions. "+
				"To take it in, rebuild: delete %s's rows and this feed's rows in %s.ingest_log, then run again", k.rel, newestDone, fd.table, logDB)
		}
	}
	fmt.Printf("%s -> %s: %d kept copies, %d to process\n", fd.file, fd.table, len(copies), len(todo))
	if len(todo) == 0 {
		return nil
	}
	state, err := loadState(ctx, conn, fd)
	if err != nil {
		return fmt.Errorf("reading %s: %w", fd.table, err)
	}
	// The feed's baseline is its first kept copy, and only when the table holds nothing yet.
	baselineLeft := len(state) == 0 && todo[0].rel == copies[0].rel
	for _, k := range todo {
		start := time.Now()
		copyOrder, firstSeen, err := times(k.meta)
		if err != nil {
			return fmt.Errorf("%s: %w", k.rel, err)
		}
		ci := copyInfo{rel: k.rel, copyOrder: copyOrder, firstSeen: firstSeen, baseline: baselineLeft}
		body, err := readCopy(k)
		if err != nil {
			return err
		}
		recs, complete, err := fd.parse(body)
		if err != nil {
			return fmt.Errorf("%s: %w", k.rel, err)
		}
		covered := func([]float64) bool { return true }
		if fd.rolling {
			covered = noaaCovered(copyOrder)
		}
		res, err := diff(state, recs, ci, complete, covered)
		if err != nil {
			return err
		}
		// A copy that drops many keys at once is far likelier truncated than corrected: a
		// correction touches a handful. Refused rather than recorded as withdrawals. For NOAA's
		// window the same holds: keys aging out are outside its coverage and never withdrawn.
		partial := false
		if res.withdrawn > maxWithdrawals && fd.rolling {
			// NOAA's next full window restores whatever a partial response left out, so a
			// partial one is taken like a copy with an unreadable line: its values, no
			// withdrawals. Refusing it would stop the feed at it for good.
			partial = true
			if res, err = diff(state, recs, ci, false, covered); err != nil {
				return err
			}
		}
		if res.withdrawn > maxWithdrawals {
			return fmt.Errorf("%s would withdraw %d keys (more than %d): a truncated or partial file? Not loading it; "+
				"if the publisher really dropped them, run with -max-withdrawals %d", k.rel, res.withdrawn, maxWithdrawals, res.withdrawn)
		}
		note := ""
		if partial {
			note = " (a partial window: no withdrawals from this copy)"
		} else if !complete {
			note = " (a line did not parse: no withdrawals from this copy)"
		}
		if ci.baseline {
			note += " (baseline: asof_known = 0)"
		}
		if res.already > 0 {
			note += fmt.Sprintf(" (%d already stored by an earlier attempt)", res.already)
		}
		fmt.Printf("  %s  first_seen %s: %d keys, %d new, %d changed, %d confirmed, %d withdrawn, %d unchanged%s\n",
			k.rel, firstSeen.Format(common.ReceiptLayout), len(recs), res.added, res.changed, res.confirmed, res.withdrawn, res.unchanged, note)
		if dry {
			apply(state, res.rows, ci)
			baselineLeft = false
			continue
		}
		prior, err := countFor(ctx, conn, fd.table, k.rel)
		if err != nil {
			return err
		}
		if err := insertRows(ctx, conn, fd, ci, k.meta.SHA256, res.rows); err != nil {
			return fmt.Errorf("%s: insert: %w (not logged; the next run retries it)", k.rel, err)
		}
		landed, err := countFor(ctx, conn, fd.table, k.rel)
		if err != nil {
			return err
		}
		if landed != prior+uint64(len(res.rows)) {
			return fmt.Errorf("%s: %s holds %d rows from it, want %d + %d: not logging it", k.rel, fd.table, landed, prior, len(res.rows))
		}
		st, err := os.Stat(k.path)
		if err != nil {
			return err
		}
		// row_count = every version stored from this copy, including an earlier attempt's;
		// skipped_rows = keys whose values were unchanged.
		if err := watermark.InsertLogEntries(ctx, conn, logDB, []watermark.LogEntry{{
			FilePath: k.rel, FileSize: uint64(st.Size()), RowCount: landed, SkippedRows: uint64(res.unchanged),
			ElapsedMs: uint32(time.Since(start).Milliseconds()),
		}}); err != nil {
			return fmt.Errorf("%s: logging: %w", k.rel, err)
		}
		apply(state, res.rows, ci)
		baselineLeft = false
	}
	return nil
}

func main() {
	var (
		src   = flag.String("src", "", "Solar raw data directory, holding history/ (default: $IONIS_SOLAR_DATA_DIR)")
		host  = flag.String("host", "", "ClickHouse host:port (default: $IONIS_CH_HOST)")
		which = flag.String("feed", "all", "Feeds to process: all, or a comma list of kp, hp30, sfi, ssn, kp_noaa")
		dry   = flag.Bool("dry-run", false, "Read and compare, write nothing")
		db    = flag.String("db", "solar", "Database of the versions tables and ingest_log (a scratch one for a trial run)")
		maxW  = flag.Int("max-withdrawals", 10, "Most keys one copy of a whole-series file may withdraw before it is refused as truncated")
	)
	flag.Parse()
	if !chparam.Identifier.MatchString(*db) {
		fmt.Fprintf(os.Stderr, "-db %q is not a database name\n", *db)
		os.Exit(2)
	}
	logDB = *db
	maxWithdrawals = *maxW
	dir, err := common.ResolvePath(*src, "IONIS_SOLAR_DATA_DIR", "src", "solar raw data directory")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	chHost, err := common.ResolvePath(*host, "IONIS_CH_HOST", "host", "ClickHouse endpoint")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	want := map[string]bool{}
	for _, n := range strings.Split(*which, ",") {
		want[strings.TrimSpace(n)] = true
	}
	var run []feed
	for _, fd := range feeds {
		if want["all"] || want[fd.name] {
			fd.table = logDB + "." + strings.TrimPrefix(fd.table, "solar.")
			run = append(run, fd)
			delete(want, fd.name)
		}
	}
	delete(want, "all")
	if len(want) > 0 || len(run) == 0 {
		fmt.Fprintf(os.Stderr, "unknown -feed %q\n", *which)
		os.Exit(2)
	}
	fmt.Printf("solar-versions v%s  %s\n", Version, dir)
	if *dry {
		fmt.Println("  DRY RUN - nothing written")
	}
	// One writer at a time: two runs would read the same progress and append the same versions.
	// A dry run writes nothing, so it takes no lock (and works on a read-only archive).
	if !*dry {
		if err := os.MkdirAll(filepath.Join(dir, "history"), 0o755); err != nil { // a fresh install
			fmt.Fprintf(os.Stderr, "history: %v\n", err)
			os.Exit(1)
		}
		lock, err := common.OpenLock(filepath.Join(dir, "history", ".solar-versions-"+logDB+".lock"))
		if err != nil {
			fmt.Fprintf(os.Stderr, "lock: %v\n", err)
			os.Exit(1)
		}
		defer lock.Close()
		if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			fmt.Fprintf(os.Stderr, "another solar-versions is writing to %s (lock %s): %v\n", logDB, lock.Name(), err)
			os.Exit(1)
		}
	}
	ctx := context.Background()
	conn, err := ch.Dial(ctx, ch.Options{Address: chHost, Compression: ch.CompressionLZ4})
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial %s: %v\n", chHost, err)
		os.Exit(1)
	}
	defer conn.Close()
	done, err := watermark.LoadWatermark(ctx, chHost, logDB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "reading %s.ingest_log: %v\n", logDB, err)
		os.Exit(1)
	}
	failed := 0
	for _, fd := range run {
		if err := runFeed(ctx, conn, dir, fd, done, *dry); err != nil {
			fmt.Fprintf(os.Stderr, "  %s: %v\n", fd.name, err)
			failed++
		}
	}
	if failed > 0 {
		os.Exit(1)
	}
}
