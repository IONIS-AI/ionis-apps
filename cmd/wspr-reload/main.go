// wspr-reload — rebuild wspr.bronze from its kept inputs, by the IONIS Data Spec's merge rule.
//
// The inputs (wspr.bronze derived_from.sources) are WSPRnet's monthly archive, the wspr.live refetch,
// the wspr.live daily files and the export of bronze's own 2026-05 rows. Every line of every input
// goes through the one shared converter (internal/wspr), so frequency is in Hz on every path and a
// value the column cannot hold is rejected and counted, never wrapped (OURS-1, OURS-4).
//
// Three steps, run in order:
//
//	-step stage   read each input into <table>_stage, and record in <table>_inputs and
//	              <table>_rejects what it held. A recorded input is skipped on a rerun; an
//	              unrecorded one's partial rows are deleted first.
//	-step merge   build <table> from staging: one row per id, taken from the first input in the
//	              rule's order (archive, refetch, daily, export); inside an input, the copy with the
//	              earliest timestamp, then a non-zero distance, then the lowest row hash.
//	-step check   prove the load: every input's staged rows equal what it recorded, the target holds
//	              each staged id exactly once.
//
// It never writes wspr.bronze: the target is a new table, and replacing bronze with it is a
// separate, deliberate step.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
)

var Version = "dev"

var ident = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

type config struct {
	host, db, table string
	workers, batch  int
}

func (c config) dial(ctx context.Context) (*ch.Client, error) {
	// ch-go waits 3 s between server packets by default. A merge of an id range or the delete
	// of a large partial input can be silent far longer while ClickHouse works; the context
	// (Ctrl-C) still ends a run.
	return ch.Dial(ctx, ch.Options{Address: c.host, Database: c.db, Compression: ch.CompressionLZ4, ReadTimeout: time.Hour})
}

func main() {
	var (
		step      = flag.String("step", "", "stage, merge or check")
		months    = flag.String("months", "", "Comma-separated YYYY-MM, or \"all\" for every month an input holds")
		archive   = flag.String("archive-dir", "", "Folder of WSPRnet's wsprspots-YYYY-MM.csv.gz")
		refetch   = flag.String("refetch-dir", "", "wspr.live refetch roots, YYYY/MM/DD.jsonl.gz, comma-separated, newest first: a day comes from the first that has it")
		daily     = flag.String("daily-dir", "", "wspr.live daily root, YYYY/MM/DD.jsonl.gz")
		skipDaily = flag.String("skip-daily", "", "Comma-separated YYYY-MM-DD: daily files that are not inputs (their refetched copies replace them)")
		export    = flag.String("export", "", "Parquet export of bronze's own rows for -export-month")
		exportMo  = flag.String("export-month", "2026-05", "The month -export holds")
		host      = flag.String("host", "localhost:9000", "ClickHouse host:port")
		db        = flag.String("db", "", "ClickHouse database (required)")
		table     = flag.String("table", "", "Target table (required); staging and meta tables take its name as a prefix")
		workers   = flag.Int("workers", 8, "Inputs read at once")
		batchRows = flag.Int("batch", 1_000_000, "Rows per insert")
		dryRun    = flag.Bool("dry-run", false, "stage: list the inputs (source, size, modification time, path) and stop")
		replace   = flag.Bool("replace", false, "merge: empty a target that already holds rows. A merge that stops partway leaves the target half built; run -step merge -replace again with the same flags")
	)
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "wspr-reload v%s — rebuild wspr.bronze from its kept inputs\n\n", Version)
		flag.PrintDefaults()
	}
	flag.Parse()
	if !ident.MatchString(*db) || !ident.MatchString(*table) {
		log.Fatal("-db and -table are required, as plain identifiers")
	}
	if *db == "wspr" && *table == "bronze" {
		log.Fatal("the target must be a new table, never wspr.bronze itself")
	}
	cfg := config{host: *host, db: *db, table: *table, workers: max(*workers, 1), batch: max(*batchRows, 1)}
	t := names(*db, *table)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *dryRun && *step != "stage" {
		log.Fatal("-dry-run is for -step stage only; merge and check have no dry run")
	}
	if !*dryRun {
		unlock, err := lockTarget(t)
		if err != nil {
			log.Fatalf("FAILED: %v", err)
		}
		defer unlock()
	}
	var err error
	switch *step {
	case "stage":
		l := layout{ArchiveDir: *archive, RefetchDirs: splitList(*refetch), DailyDir: *daily,
			SkipDaily: parseList(*skipDaily), Export: *export, ExportMonth: *exportMo}
		err = runStage(ctx, cfg, t, l, *months, *dryRun)
	case "merge":
		err = runMerge(ctx, cfg, t, *replace)
	case "check":
		err = runCheck(ctx, cfg, t)
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		log.Printf("FAILED: %v", err)
		os.Exit(1)
	}
}

func runStage(ctx context.Context, cfg config, t tables, l layout, monthList string, dryRun bool) error {
	if err := l.validate(); err != nil {
		return err
	}
	// ONE SCAN OF THE LAYOUT. Every month any source holds is planned once, and this run's
	// inputs, the stale-input rule and any replacements all come from the same scan, so a file
	// that lands or changes during planning is seen the same way by all of them.
	all, err := l.months()
	if err != nil {
		return err
	}
	// The months -skip-daily names are planned too, so each skipped day's refetch is checked
	// even when nothing else on disk holds that month.
	seen := map[string]bool{}
	for _, m := range all {
		seen[m] = true
	}
	if monthList != "all" {
		for m := range parseList(monthList) {
			if !seen[m] {
				seen[m] = true
				all = append(all, m)
			}
		}
	}
	for d := range l.SkipDaily {
		if m := d[:min(7, len(d))]; !seen[m] {
			seen[m] = true
			all = append(all, m)
		}
	}
	sort.Strings(all)
	byMonth := map[string][]input{}
	for _, m := range all {
		if byMonth[m], err = l.plan(m); err != nil {
			return err
		}
	}
	// The manifests again, after the scan: a refetch file added or moved aside while the
	// layout was being read is caught here, before anything is written.
	if err := l.validate(); err != nil {
		return fmt.Errorf("the layout changed while it was read: %w", err)
	}
	var ms []string
	if monthList == "all" {
		ms = all
	} else {
		for m := range parseList(monthList) {
			ms = append(ms, m) // planned in the one scan above
		}
		sort.Strings(ms)
	}
	if len(ms) == 0 {
		return errors.New("-months is required")
	}
	var ins []input
	for _, m := range ms {
		p := byMonth[m]
		if len(p) == 0 {
			// -months all finds months by their folders, and the downloader makes a month's
			// folder before its first day lands: an empty one is not a month yet. A month asked
			// for by name must have inputs.
			if monthList == "all" {
				log.Printf("month %s has no inputs yet; not staged", m)
				continue
			}
			return fmt.Errorf("month %s has no inputs in any source folder", m)
		}
		ins = append(ins, p...)
	}
	if len(ins) == 0 {
		return errors.New("no inputs in any source folder")
	}
	for d := range l.SkipDaily {
		log.Printf("daily %s is not an input (-skip-daily)", d)
	}
	log.Printf("%d months, %d inputs", len(ms), len(ins))
	if dryRun {
		for _, in := range ins {
			fmt.Printf("%-22s %12d  %s  %s\n", in.Source, in.Size, time.Unix(0, in.MTime).UTC().Format(time.RFC3339Nano), in.Path)
		}
		return nil
	}

	conn, err := cfg.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, q := range t.ddl() {
		if err := conn.Do(ctx, ch.Query{Body: q}); err != nil {
			return err
		}
	}
	// A target or staging table that existed already must be in the reload's shape before a
	// row is staged, not found wrong only at merge.
	for _, tb := range []struct {
		name string
		want []column
	}{{t.Target, targetColumns}, {t.Stage, stageColumns}} {
		cols, err := columnTypes(ctx, conn, tb.name)
		if err != nil {
			return err
		}
		if err := sameShape(tb.name, cols, tb.want); err != nil {
			return err
		}
		if err := plainMergeTree(ctx, conn, tb.name); err != nil {
			return err
		}
	}
	done, err := keys(ctx, conn, "SELECT input FROM "+t.Inputs)
	if err != nil {
		return err
	}
	staged, err := keys(ctx, conn, "SELECT DISTINCT input FROM "+t.Stage)
	if err != nil {
		return err
	}
	rejected, err := keys(ctx, conn, "SELECT DISTINCT input FROM "+t.Rejects)
	if err != nil {
		return err
	}
	// EVERY INPUT ALREADY IN THE TABLES MUST STILL BE AN INPUT. A newer refetch of a day, a
	// day added to -skip-daily, or a file gone from disk leaves the old copy's rows staged,
	// and the merge would read them beside their replacement. The whole plan is compared, not
	// only this run's months, so staging a few months at a time still sees every one.
	want := map[uint64]bool{}
	for _, p := range byMonth {
		for _, in := range p {
			want[in.Key()] = true
		}
	}
	planned, err := keys(ctx, conn, "SELECT DISTINCT input FROM "+t.Plan)
	if err != nil {
		return err
	}
	// A COMPLETED input that is no longer listed is refused: its rows are whole and may already
	// be merged, so a fresh target is the honest way back. An UNFINISHED one (planned, perhaps
	// with partial rows, never recorded) is retired: its rows and plan entry go, and its
	// replacement is staged in its place. A daily day that grows during a long reload costs
	// one file, not the target.
	for k := range done {
		if !want[k] {
			return fmt.Errorf("%s holds input %d, which the current layout no longer lists (replaced, skipped or gone); stage into a new target", t.Target, k)
		}
	}
	retire := map[uint64]bool{}
	for _, have := range []map[uint64]bool{staged, rejected, planned} {
		for k := range have {
			if !want[k] {
				retire[k] = true
			}
		}
	}
	// A retired input's whole month, as the layout holds it now, joins this run and is written
	// to _plan before the old entry goes, whatever months were asked for. Its replacement may
	// be at the same path (a day grown) or another (a newer refetch folder): the month holds it
	// either way, and _plan never lacks a file the layout lists, even if this run stops between
	// the two steps. Inputs of the month already done are skipped as usual.
	entries, err := planEntries(ctx, conn, t)
	if err != nil {
		return err
	}
	inRun := map[uint64]bool{}
	for _, in := range ins {
		inRun[in.Key()] = true
	}
	// A month already in _plan is held to the layout as it is now: an input that has appeared
	// in it since (a new refetch folder, say) is staged in this run, whatever months were asked
	// for, or merge would go ahead without it.
	for _, e := range entries {
		for _, in := range byMonth[e.month] {
			if !inRun[in.Key()] && !done[in.Key()] {
				log.Printf("%s: %s is new to a planned month, staged in this run", e.month, in.Path)
				ins = append(ins, in)
				inRun[in.Key()] = true
			}
		}
	}
	for k := range retire {
		e, ok := entries[k]
		if !ok {
			return fmt.Errorf("%s holds rows of input %d, which is unfinished, unplanned and no longer listed; stage into a new target", t.Target, k)
		}
		// Retired only if the layout still holds what it stood for: a file at its path, the
		// same day from a wspr.live folder, or the same archive or export. An input simply left
		// off (-export forgotten on a retry, say) is refused, never dropped.
		if !replaced(e, byMonth[e.month], l.SkipDaily, l.RefetchDirs) {
			return fmt.Errorf("unfinished input %s (%s) is not in the current layout and nothing replaces it; give it again, or stage into a new target", e.path, e.source)
		}
		m := e.month
		for _, in := range byMonth[m] {
			if !inRun[in.Key()] && !done[in.Key()] {
				log.Printf("%s: %s replaces an unfinished input, staged in this run", m, in.Path)
				ins = append(ins, in)
				inRun[in.Key()] = true
			}
		}
	}
	if err := writePlan(ctx, conn, t, ins); err != nil {
		return err
	}
	for k := range retire {
		log.Printf("retiring unfinished input %d, which the current layout no longer lists", k)
		for _, table := range []string{t.Stage, t.Rejects, t.Plan} {
			if err := conn.Do(ctx, ch.Query{Body: fmt.Sprintf("DELETE FROM %s WHERE input = %d SETTINGS lightweight_deletes_sync = 2", table, k)}); err != nil {
				return err
			}
		}
	}
	var todo []input
	for _, in := range ins {
		k := in.Key()
		if done[k] {
			continue
		}
		// An earlier run stopped inside this input: its rows and any reject counts it wrote
		// go, since the input is read again from the start and records them again.
		for _, part := range []struct {
			table string
			has   bool
		}{{t.Stage, staged[k]}, {t.Rejects, rejected[k]}} {
			if !part.has {
				continue
			}
			log.Printf("removing the partial %s of %s", part.table, in.Path)
			q := fmt.Sprintf("DELETE FROM %s WHERE input = %d SETTINGS lightweight_deletes_sync = 2", part.table, k)
			if err := conn.Do(ctx, ch.Query{Body: q}); err != nil {
				return err
			}
		}
		todo = append(todo, in)
	}
	log.Printf("%d inputs already staged, %d to read", len(ins)-len(todo), len(todo))
	sort.SliceStable(todo, func(i, j int) bool { return todo[i].Size > todo[j].Size })

	jobs := make(chan input)
	var (
		mu    sync.Mutex
		first error
		wg    sync.WaitGroup
	)
	fail := func(err error) {
		log.Printf("ERROR: %v", err)
		mu.Lock()
		if first == nil {
			first = err
		}
		mu.Unlock()
	}
	for w := 0; w < cfg.workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := cfg.dial(ctx)
			if err != nil {
				fail(err)
				for range jobs {
				}
				return
			}
			defer c.Close()
			b := newBatch() // one per worker, reset for each input
			for in := range jobs {
				tl, err := stageInput(ctx, c, t, in, b, cfg.batch)
				if err != nil {
					fail(err)
					continue
				}
				log.Printf("%s %s: %d lines, %d kept, %d rejected%s", in.Source, in.Path, tl.Lines, tl.Kept, tl.Rejected(), summary(tl))
			}
		}()
	}
	for _, in := range todo {
		mu.Lock()
		stopNow := first != nil
		mu.Unlock()
		if stopNow || ctx.Err() != nil {
			break
		}
		jobs <- in
	}
	close(jobs)
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}

type planEntry struct{ path, source, month, day string }

// replaced reports whether the month's current inputs hold a stand-in for e: a file at its
// path, the same day from wspr.live, or the same source for a whole-month input.
func replaced(e planEntry, month []input, skip map[string]bool, refetchDirs []string) bool {
	// A refetch folder's place in -refetch-dir, newest first; -1 if it is not listed.
	rank := func(path string) int {
		dir := filepath.Dir(filepath.Dir(filepath.Dir(path)))
		for i, d := range refetchDirs {
			if filepath.Clean(d) == dir {
				return i
			}
		}
		return -1
	}
	for _, in := range month {
		switch {
		case in.Path == e.path && in.Source == e.source,
			// a newer refetch for a refetch (a daily file may be short of it); for a daily file,
			// a refetch only when -skip-daily names the day, as the daily file is otherwise
			// kept beside the refetch
			// For a refetch, only a copy from a folder listed ahead of the old copy's: with the
			// old folder left off, nothing says the remaining copy is the newer one.
			e.day != "" && in.Day == e.day && in.Source == srcRefetch &&
				(e.source == srcRefetch && rank(e.path) >= 0 && rank(in.Path) < rank(e.path) ||
					e.source == srcDaily && skip[e.day]),
			e.day == "" && in.Day == "" && in.Source == e.source:
			return true
		}
	}
	return false
}

// planEntries reads _plan: each planned input's path, source, month and day.
func planEntries(ctx context.Context, conn *ch.Client, t tables) (map[uint64]planEntry, error) {
	var in proto.ColUInt64
	var path, src, month, day proto.ColStr
	out := map[uint64]planEntry{}
	err := conn.Do(ctx, ch.Query{Body: "SELECT input, any(path) AS path, any(toString(source)) AS source, any(month) AS month, any(day) AS day FROM " + t.Plan + " GROUP BY input",
		Result: proto.Results{{Name: "input", Data: &in}, {Name: "path", Data: &path}, {Name: "source", Data: &src}, {Name: "month", Data: &month}, {Name: "day", Data: &day}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < in.Rows(); i++ {
				out[in.Row(i)] = planEntry{path.Row(i), src.Row(i), month.Row(i), day.Row(i)}
			}
			for _, c := range []proto.Resettable{&in, &path, &src, &month, &day} {
				c.Reset()
			}
			return nil
		}})
	return out, err
}

func keys(ctx context.Context, conn *ch.Client, q string) (map[uint64]bool, error) {
	var c proto.ColUInt64
	set := map[uint64]bool{}
	err := conn.Do(ctx, ch.Query{Body: q, Result: proto.Results{{Name: "input", Data: &c}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < c.Rows(); i++ {
				set[c.Row(i)] = true
			}
			c.Reset()
			return nil
		}})
	return set, err
}

func uint64s(ctx context.Context, conn *ch.Client, q string) ([]uint64, error) {
	var c proto.ColUInt64
	var out []uint64
	err := conn.Do(ctx, ch.Query{Body: q, Result: proto.Results{{Name: "v", Data: &c}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < c.Rows(); i++ {
				out = append(out, c.Row(i))
			}
			c.Reset()
			return nil
		}})
	return out, err
}

type column struct{ name, typ string }

// plainMergeTree refuses a table whose engine is not MergeTree: a Replacing or Collapsing engine
// would drop rows that share a sort key, distinct spots among them, after check has passed.
func plainMergeTree(ctx context.Context, conn *ch.Client, table string) error {
	db, tb, _ := strings.Cut(table, ".")
	var eng proto.ColStr
	err := conn.Do(ctx, ch.Query{
		Body:   fmt.Sprintf("SELECT engine FROM system.tables WHERE database = '%s' AND name = '%s'", db, tb),
		Result: proto.Results{{Name: "engine", Data: &eng}}})
	if err != nil {
		return err
	}
	if eng.Rows() != 1 || eng.Row(0) != "MergeTree" {
		return fmt.Errorf("%s is not a plain MergeTree table", table)
	}
	return nil
}

// sameShape compares a table's columns with the shape the reload creates it in.
func sameShape(table string, cols, want []column) error {
	if len(cols) != len(want) {
		return fmt.Errorf("%s has %d columns, the reload's shape has %d", table, len(cols), len(want))
	}
	for i, c := range cols {
		if c != want[i] {
			return fmt.Errorf("%s column %d is %s %s; the reload's shape has %s %s", table, i+1, c.name, c.typ, want[i].name, want[i].typ)
		}
	}
	return nil
}

// stagingChecks are the per-input counts staging must agree with: each must come to 0.
// join_use_nulls is off: an input with no staged or rejected rows must compare as 0, not as
// NULL, which != would drop and so pass.
func stagingChecks(t tables) []struct{ what, q string } {
	return []struct{ what, q string }{
		{"inputs whose lines are not kept + rejected",
			"SELECT count() AS v FROM " + t.Inputs + " WHERE lines != kept + rejected"},
		{"inputs whose rejects table disagrees",
			"SELECT count() AS v FROM " + t.Inputs + " i LEFT JOIN (SELECT input, sum(n) AS r FROM " + t.Rejects + " GROUP BY input) j USING input WHERE i.rejected != j.r SETTINGS join_use_nulls = 0"},
		{"inputs whose staged rows are not what they kept",
			"SELECT count() AS v FROM " + t.Inputs + " i LEFT JOIN (SELECT input, count() AS s FROM " + t.Stage + " GROUP BY input) j USING input WHERE i.kept != j.s SETTINGS join_use_nulls = 0"},
		{"staged inputs with no record (a partial load)",
			"SELECT count() AS v FROM (SELECT DISTINCT input FROM " + t.Stage + ") WHERE input NOT IN (SELECT input FROM " + t.Inputs + ")"},
	}
}

// writePlan records every planned input before any row is read (stage.go, _plan).
func writePlan(ctx context.Context, conn *ch.Client, t tables, ins []input) error {
	if len(ins) == 0 {
		return nil
	}
	var cIn proto.ColUInt64
	var cPath, cSrc, cMonth, cDay proto.ColStr
	for _, in := range ins {
		cIn.Append(in.Key())
		cPath.Append(in.Path)
		cSrc.Append(in.Source)
		cMonth.Append(in.Month)
		cDay.Append(in.Day)
	}
	cols := proto.Input{{Name: "input", Data: &cIn}, {Name: "path", Data: &cPath}, {Name: "source", Data: &cSrc}, {Name: "month", Data: &cMonth}, {Name: "day", Data: &cDay}}
	return conn.Do(ctx, ch.Query{Body: insertInto(t.Plan, cols), Input: cols})
}

// ready is what merge and check require before they touch the target: the target has the
// reload's shape, something was planned, and every planned input finished staging. It runs
// before merge -replace empties the target, so a wrong or unfinished setup costs nothing.
func ready(ctx context.Context, conn *ch.Client, t tables) error {
	cols, err := columnTypes(ctx, conn, t.Target)
	if err != nil {
		return err
	}
	if err := sameShape(t.Target, cols, targetColumns); err != nil {
		return err
	}
	for _, tb := range []string{t.Target, t.Stage} {
		if err := plainMergeTree(ctx, conn, tb); err != nil {
			return err
		}
	}
	if cols, err = columnTypes(ctx, conn, t.Stage); err != nil {
		return err
	}
	if err := sameShape(t.Stage, cols, stageColumns); err != nil {
		return err
	}
	n, err := uint64s(ctx, conn, "SELECT count() AS v FROM "+t.Plan)
	if err != nil {
		return fmt.Errorf("%s: %w (stage first)", t.Plan, err)
	}
	if n[0] == 0 {
		return fmt.Errorf("%s is empty: nothing was staged", t.Plan)
	}
	st, err := uint64s(ctx, conn, "SELECT count() AS v FROM "+t.Stage)
	if err != nil {
		return fmt.Errorf("%s: %w", t.Stage, err)
	}
	if st[0] == 0 {
		return fmt.Errorf("%s is empty", t.Stage)
	}
	open, err := uint64s(ctx, conn, "SELECT count() AS v FROM (SELECT DISTINCT input FROM "+t.Plan+") WHERE input NOT IN (SELECT input FROM "+t.Inputs+")")
	if err != nil {
		return err
	}
	if open[0] > 0 {
		return fmt.Errorf("%d planned inputs have not finished staging; run stage again", open[0])
	}
	return nil
}

// columnTypes lists a table's columns in order. db.table is split for system.columns.
func columnTypes(ctx context.Context, conn *ch.Client, table string) ([]column, error) {
	db, tb, ok := strings.Cut(table, ".")
	if !ok {
		return nil, fmt.Errorf("%q is not db.table", table)
	}
	var name, typ proto.ColStr
	var out []column
	err := conn.Do(ctx, ch.Query{
		Body:   fmt.Sprintf("SELECT name, type FROM system.columns WHERE database = '%s' AND table = '%s' ORDER BY position", db, tb),
		Result: proto.Results{{Name: "name", Data: &name}, {Name: "type", Data: &typ}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < name.Rows(); i++ {
				out = append(out, column{name.Row(i), typ.Row(i)})
			}
			name.Reset()
			typ.Reset()
			return nil
		}})
	if err == nil && len(out) == 0 {
		err = fmt.Errorf("%s has no columns", table)
	}
	return out, err
}

// fingerprint is one id range's count and hash sums (sums wrap, the same on both sides).
type fingerprint struct{ n, a, b uint64 }

func fingerprints(ctx context.Context, conn *ch.Client, q string) (map[uint64]fingerprint, error) {
	var p, n, a, b proto.ColUInt64
	out := map[uint64]fingerprint{}
	err := conn.Do(ctx, ch.Query{Body: q,
		Result: proto.Results{{Name: "p", Data: &p}, {Name: "n", Data: &n}, {Name: "a", Data: &a}, {Name: "b", Data: &b}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < p.Rows(); i++ {
				out[p.Row(i)] = fingerprint{n.Row(i), a.Row(i), b.Row(i)}
			}
			p.Reset()
			n.Reset()
			a.Reset()
			b.Reset()
			return nil
		}})
	return out, err
}

// rowHash is the last tie-break inside one input: the lowest hash of the row's values.
const rowHash = "cityHash64(timestamp, reporter, reporter_grid, snr, frequency, callsign, grid, power, drift, distance, azimuth, band, version, code)"

// truncateSQL empties the target for -replace. ClickHouse refuses to drop more than
// max_table_size_to_drop (50 GB by default) unless the query lifts it, and every target this
// tool is for is larger: a full bronze reload is about 170 GiB. lift adds that override.
func truncateSQL(t tables, lift bool) string {
	q := "TRUNCATE TABLE " + t.Target
	if lift {
		q += " SETTINGS max_table_size_to_drop = 0"
	}
	return q
}

// truncate tries the plain statement first, so a profile that forbids changing the setting
// still empties a target small enough to need no override, and lifts the limit only when
// ClickHouse refuses for size.
func truncate(ctx context.Context, conn *ch.Client, t tables) error {
	err := conn.Do(ctx, ch.Query{Body: truncateSQL(t, false)})
	if ch.IsErr(err, proto.ErrTableSizeExceedsMaxDropSizeLimit) {
		log.Printf("%s is over the drop size limit; truncating with the limit lifted", t.Target)
		err = conn.Do(ctx, ch.Query{Body: truncateSQL(t, true)})
	}
	return err
}

// mergeSQL builds one id range of the target. Staging is ordered by (id, rank, timestamp), so each
// id's copies arrive together and LIMIT 1 BY keeps the first by the rule.
func mergeSQL(t tables, part uint64) string {
	return "INSERT INTO " + t.Target + "\n" + mergeSelect(t, part)
}

// mergeSelect is the merge rule for one id range: the rows the target must hold.
func mergeSelect(t tables, part uint64) string {
	return fmt.Sprintf(`SELECT id, timestamp, reporter, reporter_grid, snr, frequency,
       if(rank = %d, 'MHz', 'Hz') AS frequency_precision,
       callsign, grid, power, drift, distance, azimuth, band, 'WSPR' AS mode, version, code, 15 AS column_count,
       multiIf(rank = %d, '%s', rank = %d, '%s', rank = %d, '%s', '%s') AS source
FROM %s
WHERE intDiv(id, 100000000) = %d
ORDER BY id, rank, timestamp, distance = 0, %s
LIMIT 1 BY id`,
		ranks[srcExport],
		ranks[srcArchive], srcArchive, ranks[srcRefetch], srcRefetch, ranks[srcDaily], srcDaily, srcExport,
		t.Stage, part, rowHash)
}

func runMerge(ctx context.Context, cfg config, t tables, replace bool) error {
	conn, err := cfg.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := ready(ctx, conn, t); err != nil {
		return err
	}
	n, err := uint64s(ctx, conn, "SELECT count() AS v FROM "+t.Target)
	if err != nil {
		return err
	}
	if n[0] > 0 && !replace {
		return fmt.Errorf("%s already holds %d rows; -replace empties it first", t.Target, n[0])
	}
	// The id ranges are read before anything is emptied: this reads every staged id, so an
	// unreadable staging table fails here with the target still whole.
	parts, err := uint64s(ctx, conn, "SELECT DISTINCT toUInt64(intDiv(id, 100000000)) AS v FROM "+t.Stage+" ORDER BY v")
	if err != nil {
		return err
	}
	// Staging must agree with its own records before the target is touched: rows lost from
	// staging after an input was recorded are found here, not after -replace has emptied it.
	for _, c := range stagingChecks(t) {
		v, err := uint64s(ctx, conn, c.q)
		if err != nil {
			return fmt.Errorf("%s: %w", c.what, err)
		}
		if v[0] != 0 {
			return fmt.Errorf("staging is not whole (%s: %d); stage into a new target", c.what, v[0])
		}
	}
	if n[0] > 0 {
		if err := truncate(ctx, conn, t); err != nil {
			return err
		}
	}
	for _, p := range parts {
		start := time.Now()
		if err := conn.Do(ctx, ch.Query{Body: mergeSQL(t, p)}); err != nil {
			return fmt.Errorf("merge ids %d00000000..: %w", p, err)
		}
		log.Printf("merged ids %d00000000.. in %s", p, time.Since(start).Round(time.Second))
	}
	return nil
}

// runCheck proves what the load did, with counts read from the tables.
func runCheck(ctx context.Context, cfg config, t tables) error {
	conn, err := cfg.dial(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	one := func(q string) (uint64, error) {
		v, err := uint64s(ctx, conn, q)
		if err != nil {
			return 0, err
		}
		return v[0], nil
	}
	if err := ready(ctx, conn, t); err != nil {
		return err
	}
	var bad []string
	// join_use_nulls off for these: an input with no staged or rejected rows must compare as
	// 0, not as NULL, which != would drop and so pass.
	checks := stagingChecks(t)
	for _, c := range checks {
		n, err := one(c.q)
		if err != nil {
			return fmt.Errorf("%s: %w", c.what, err)
		}
		log.Printf("%-48s %d", c.what, n)
		if n != 0 {
			bad = append(bad, c.what)
		}
	}
	// THE TARGET HOLDS EXACTLY THE ROWS THE MERGE RULE PICKS FROM WHAT IS STAGED NOW. Per id
	// range of 10^8, the merge is computed again from staging and compared with the target on
	// a fingerprint of whole rows: the row count and two independent 64-bit hash sums over every
	// column. A missing, extra or repeated id changes it, and so does a row from the wrong input
	// (a target merged before a better input was staged). Each column is cast to the target's
	// own type before hashing, so the merge's literals hash as the stored values do. Neither
	// side holds more than one id range at a time.
	cols, err := columnTypes(ctx, conn, t.Target)
	if err != nil {
		return err
	}
	var stored, recomputed []string
	for _, c := range cols {
		if c.name == "timestamp" { // an instant, not a wall-clock string: the same in any time zone
			stored = append(stored, "toString(toUnixTimestamp(timestamp))")
			recomputed = append(recomputed, "toString(toUnixTimestamp(CAST(timestamp AS "+c.typ+")))")
			continue
		}
		stored = append(stored, "toString("+c.name+")")
		recomputed = append(recomputed, "toString(CAST("+c.name+" AS "+c.typ+"))")
	}
	sums := func(exprs []string) string {
		e := strings.Join(exprs, ", ")
		return "count() AS n, sum(cityHash64(" + e + ")) AS a, sum(sipHash64(" + e + ")) AS b"
	}
	tgt, err := fingerprints(ctx, conn, "SELECT toUInt64(intDiv(id, 100000000)) AS p, "+sums(stored)+
		" FROM "+t.Target+" GROUP BY p")
	if err != nil {
		return err
	}
	parts, err := uint64s(ctx, conn, "SELECT DISTINCT toUInt64(intDiv(id, 100000000)) AS v FROM "+t.Stage+" ORDER BY v")
	if err != nil {
		return err
	}
	var wrong []string
	var ids uint64
	for _, p := range parts {
		st, err := fingerprints(ctx, conn, fmt.Sprintf("SELECT toUInt64(%d) AS p, %s FROM (%s)", p, sums(recomputed), mergeSelect(t, p)))
		if err != nil {
			return err
		}
		ids += st[p].n
		if st[p] != tgt[p] {
			wrong = append(wrong, fmt.Sprintf("%d00000000.. (merge gives %d rows, target holds %d)", p, st[p].n, tgt[p].n))
		}
		delete(tgt, p)
	}
	for p, f := range tgt {
		wrong = append(wrong, fmt.Sprintf("%d00000000.. (target holds %d rows, nothing staged)", p, f.n))
	}
	log.Printf("%-48s %d of %d", "id ranges whose rows differ from the merge", len(wrong), len(parts))
	log.Printf("rows the merge gives %d", ids)
	if len(wrong) > 0 {
		sort.Strings(wrong)
		bad = append(bad, "the target is not what the merge gives in "+strings.Join(wrong, ", "))
	}
	if len(bad) > 0 {
		return errors.New(strings.Join(bad, "; "))
	}
	log.Printf("check passed")
	return nil
}

// lockTarget holds an exclusive lock on the target for the run, so two runs on this host can't
// stage, merge or check the same target at once (two stage runs would both read an input as
// not done and load it twice). The lock is a file in the temp folder, held with flock, and
// released by the kernel if the run dies.
func lockTarget(t tables) (func(), error) {
	// A fixed folder, not os.TempDir(): two runs with different TMPDIRs must meet the same file.
	p := filepath.Join("/tmp", "wspr-reload-"+t.Target+".lock")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("another wspr-reload run holds %s (%s)", t.Target, p)
	}
	return func() { f.Close() }, nil
}
