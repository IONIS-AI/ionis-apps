package main

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/IONIS-AI/ionis-apps/internal/wspr"
)

func touch(t *testing.T, p string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestPlanTakesExactlyTheListedInputs(t *testing.T) {
	root := t.TempDir()
	l := layout{
		ArchiveDir: filepath.Join(root, "a"), RefetchDirs: []string{filepath.Join(root, "r2"), filepath.Join(root, "r")},
		DailyDir:  filepath.Join(root, "d"),
		SkipDaily: parseList("2026-08-25"), Export: filepath.Join(root, "e.parquet"), ExportMonth: "2026-05",
	}
	touch(t, filepath.Join(l.ArchiveDir, "wsprspots-2026-05.csv.gz"))
	touch(t, filepath.Join(root, "r/2026/05/01.jsonl.gz"))
	touch(t, filepath.Join(root, "r/2026/05/03.jsonl.gz"))         // a newer refetch replaces it
	touch(t, filepath.Join(root, "r2/2026/05/03.jsonl.gz"))        // the newer refetch
	touch(t, filepath.Join(root, "r/2026/05/02.jsonl.gz.partial")) // staging, never an input
	touch(t, filepath.Join(root, "r/2026/05/.wspr-live-download.lock"))
	touch(t, filepath.Join(l.DailyDir, "2026/05/22.jsonl.gz"))
	touch(t, filepath.Join(l.DailyDir, "2026/08/25.jsonl.gz")) // cut: the refetched copy replaces it
	touch(t, filepath.Join(l.DailyDir, "2026/08/26.jsonl.gz"))
	touch(t, filepath.Join(root, "r/2026/08/25.jsonl.gz")) // the refetched 25th
	touch(t, l.Export)

	may, err := l.plan("2026-05")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, in := range may {
		got = append(got, in.Source+" "+strings.TrimPrefix(in.Path, root))
	}
	want := []string{
		"archive /a/wsprspots-2026-05.csv.gz",
		"wspr.live refetch /r2/2026/05/03.jsonl.gz",
		"wspr.live refetch /r/2026/05/01.jsonl.gz",
		"wspr.live daily /d/2026/05/22.jsonl.gz",
		"bronze 2026-05 export /e.parquet",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("2026-05 inputs:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	aug, err := l.plan("2026-08")
	if err != nil {
		t.Fatal(err)
	}
	if len(aug) != 2 || aug[0].Source != srcRefetch || aug[0].Day != "2026-08-25" || aug[1].Source != srcDaily || aug[1].Day != "2026-08-26" {
		t.Errorf("2026-08 inputs %+v, want the refetched 25th and the daily 26th", aug)
	}
	// Skipping a daily file with no refetch of its day would drop its spots: refused.
	if err := os.Remove(filepath.Join(root, "r/2026/08/25.jsonl.gz")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.plan("2026-08"); err == nil || !strings.Contains(err.Error(), "no refetch folder has that day") {
		t.Errorf("a skipped day with no refetch: %v", err)
	}
	ms, err := l.months()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(ms, ",") != "2026-05,2026-08" {
		t.Errorf("months %v", ms)
	}
	if _, err := l.plan("2026-13"); err == nil {
		t.Error("a bad month was accepted")
	}
}

func TestRanksFollowTheMergeRule(t *testing.T) {
	order := []string{srcArchive, srcRefetch, srcDaily, srcExport}
	for i := 1; i < len(order); i++ {
		if ranks[order[i-1]] >= ranks[order[i]] {
			t.Errorf("%s must come before %s", order[i-1], order[i])
		}
	}
}

func convertItem(it item) (wspr.Row, string) {
	if it.reason != "" {
		return wspr.Row{}, it.reason
	}
	r, reason := wspr.Convert(it.src)
	if reason == "" && it.wholeMHz {
		r.Band = it.band
	}
	return r, reason
}

func b16(s string) (b [16]byte) { copy(b[:], s); return }
func b8(s string) (b [8]byte)   { copy(b[:], s); return }

func sampleExport() exportRow {
	return exportRow{ID: 13000000001, Timestamp: 1778630400000, Reporter: b16("K1ABC"), ReporterGrid: b8("FN42"),
		SNR: -18, Frequency: 14, Callsign: b16("K2XYZ"), Grid: b8("FN31"), Power: 23, Distance: 5, Azimuth: 10, Band: 107,
		Version: b8("2.6.1"), Code: 255}
}

// The export's text columns are FixedString, which Parquet holds as fixed-length bytes. Read into a Go
// string, parquet-go hands them back hex-encoded ("4b31414243..."), and every row would be rejected
// as too long; this reads a written file back through readExport.
func TestExportFileReadsFixedStringsAsText(t *testing.T) {
	p := filepath.Join(t.TempDir(), "e.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[exportRow](f)
	if _, err := w.Write([]exportRow{sampleExport()}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	var got []item
	if err := readExport(p, "", func(it item) error { got = append(got, it); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].src.Reporter != "K1ABC" || got[0].src.ReporterGrid != "FN42" ||
		got[0].src.Callsign != "K2XYZ" || got[0].src.Version != "2.6.1" || got[0].src.Time.Unix() != 1778630400 {
		t.Errorf("read back %+v", got)
	}
}

func TestInsertNamesTheQualifiedTable(t *testing.T) {
	b := newBatch()
	if q := insertInto("scratch.reload_stage", b.cols()); !strings.HasPrefix(q, `INSERT INTO scratch.reload_stage ("id","timestamp",`) {
		t.Errorf("insert: %s", q)
	}
}

func TestExportRowsUndoBronzesWraps(t *testing.T) {
	base := sampleExport()

	r, reason := convertItem(exportSource(base))
	if reason != "" {
		t.Fatalf("rejected: %s", reason)
	}
	if r.FrequencyHz != 14_000_000 || r.Band != 107 || r.Code != -1 || r.Reporter != "K1ABC" || r.Version != "2.6.1" {
		t.Errorf("row %+v: want 14 MHz in Hz, bronze's band, code -1, NULs trimmed", r)
	}

	sub := base // a 475 kHz spot bronze held as 0 MHz keeps bronze's band, never one computed from 0
	sub.Frequency, sub.Band = 0, 2190
	if r, _ := convertItem(exportSource(sub)); r.Band != 2190 {
		t.Errorf("band %d, want bronze's 2190", r.Band)
	}

	neg := base // OURS-4: -1 MHz held in UInt64
	neg.Frequency = math.MaxUint64
	if _, reason := convertItem(exportSource(neg)); reason != "frequency negative" {
		t.Errorf("wrapped frequency: reason %q, want frequency negative", reason)
	}
	if exportSource(neg).src.Frequency != "-1" {
		t.Errorf("wrapped frequency handed on as %q", exportSource(neg).src.Frequency)
	}
}

func TestLiveLinesThatAreNotSpotsAreCounted(t *testing.T) {
	in := strings.Join([]string{
		`{"id":13845390295,"t":"2026-12-11 00:00:00","rx_sign":"K3DEF\/1","rx_loc":"JO31","snr":1,"frequency":7040090,"tx_sign":"K3DEF","tx_loc":"JO31","power":23,"drift":0,"distance":0,"azimuth":0,"version":"","code":1}`,
		`{"id":`,
		`{"id":2,"t":"yesterday","frequency":1}`,
		`{"id":3,"t":"2026-12-11 00:00:00","rx_sign":"A","rx_loc":"JO31","snr":1,"frequency":-7040090,"tx_sign":"B","tx_loc":"JO31","power":23,"drift":0,"distance":0,"azimuth":0,"version":"","code":1}`,
		``,
	}, "\n")
	var tl tally
	var kept []wspr.Row
	err := readLive(strings.NewReader(in), "", func(it item) error {
		tl.Lines++
		r, reason := convertItem(it)
		if reason != "" {
			tl.reject(reason, it.where)
			return nil
		}
		tl.Kept++
		kept = append(kept, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if tl.Lines != 4 || tl.Kept != 1 || tl.Rejected() != 3 {
		t.Fatalf("lines %d kept %d rejected %d, want 4 1 3", tl.Lines, tl.Kept, tl.Rejected())
	}
	for reason, where := range map[string]string{"json invalid": "line 2", "timestamp invalid": "2", "frequency negative": "3"} {
		if tl.Reasons[reason] != 1 || tl.Example[reason] != where {
			t.Errorf("%s: %d at %q", reason, tl.Reasons[reason], tl.Example[reason])
		}
	}
	if kept[0].FrequencyHz != 7_040_090 || kept[0].Reporter != "K3DEF/1" {
		t.Errorf("kept %+v", kept[0])
	}
}

func TestArchiveLinesAreHz(t *testing.T) {
	in := "337246515,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,2.6.1,-1\n" +
		"337246516,1446336000,K1ABC,FN42,-18,-1.700000,K2XYZ,FN31,23,0,5,10,20,v,1\n" +
		"short,line\n"
	var reasons []string
	var hz uint64
	err := readArchive(strings.NewReader(in), "", func(it item) error {
		r, reason := convertItem(it)
		if reason == "" {
			hz = r.FrequencyHz
		}
		reasons = append(reasons, reason)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if hz != 14_097_120 || strings.Join(reasons, "|") != "|frequency negative|not 15 columns" {
		t.Errorf("hz %d reasons %q", hz, reasons)
	}
}

func TestMergeSQLOrdersByTheRule(t *testing.T) {
	q := mergeSQL(names("scratch", "reload"), 138)
	for _, want := range []string{
		"FROM scratch.reload_stage", "intDiv(id, 100000000) = 138",
		"ORDER BY id, rank, timestamp, distance = 0, cityHash64(", "LIMIT 1 BY id",
		"if(rank = 4, 'MHz', 'Hz')", "rank = 1, 'archive'", "'bronze 2026-05 export') AS source",
	} {
		if !strings.Contains(q, want) {
			t.Errorf("merge SQL lacks %q:\n%s", want, q)
		}
	}
}

func TestReplaceLiftsTheDropSizeLimit(t *testing.T) {
	// Without the setting ClickHouse refuses any target over 50 GB (TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT),
	// which is every real one.
	if q := truncateSQL(names("scratch", "reload"), true); q != "TRUNCATE TABLE scratch.reload SETTINGS max_table_size_to_drop = 0" {
		t.Errorf("truncate SQL %q", q)
	}
	if q := truncateSQL(names("scratch", "reload"), false); q != "TRUNCATE TABLE scratch.reload" {
		t.Errorf("plain truncate SQL %q", q)
	}
}

func TestALiveFileHoldingAServerErrorIsRefused(t *testing.T) {
	for _, bad := range []string{
		`__exception__`,
		`Code: 159. DB::Exception: Timeout exceeded: elapsed 15.0 seconds. (TIMEOUT_EXCEEDED)`,
	} {
		in := `{"id":1,"t":"2026-12-11 00:00:00","rx_sign":"A","rx_loc":"JO31","snr":1,"frequency":7040090,"tx_sign":"B","tx_loc":"JO31","power":23,"drift":0,"distance":0,"azimuth":0,"version":"","code":1}` + "\n" + bad + "\n"
		err := readLive(strings.NewReader(in), "", func(item) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "server error") {
			t.Errorf("%q: got %v, want the file refused", bad, err)
		}
	}
}

func TestANamedFolderThatIsNotThereIsRefused(t *testing.T) {
	root := t.TempDir()
	for _, l := range []layout{
		{ArchiveDir: filepath.Join(root, "nope")},
		{DailyDir: filepath.Join(root, "nope")},
		{RefetchDirs: []string{filepath.Join(root, "nope")}},
		{Export: filepath.Join(root, "nope.parquet")},
	} {
		if err := l.validate(); err == nil {
			t.Errorf("%+v: validated", l)
		}
	}
}

func TestARefetchFolderMustMatchItsManifest(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "refetch")
	man := dir + ".days"
	write := func(s string) {
		if err := os.WriteFile(man, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	touch(t, filepath.Join(dir, "2025", "01", "13.jsonl.gz"))
	l := layout{RefetchDirs: []string{dir}}

	if err := l.validate(); err == nil || !strings.Contains(err.Error(), "no manifest") {
		t.Errorf("no manifest: %v", err)
	}
	write("2025-01-13\n2025-09-22\n")
	if err := l.validate(); err == nil || !strings.Contains(err.Error(), "have no file yet") {
		t.Errorf("a listed day missing: %v", err)
	}
	write("2025-09-22\n")
	touch(t, filepath.Join(dir, "2025", "09", "22.jsonl.gz"))
	if err := l.validate(); err == nil || !strings.Contains(err.Error(), "does not list") {
		t.Errorf("an unlisted file: %v", err)
	}
	write("2025-01-13\n2025-09-22\n")
	if err := l.validate(); err != nil {
		t.Errorf("complete: %v", err)
	}
	write("2025-1-13\n")
	if err := l.validate(); err == nil || !strings.Contains(err.Error(), "not YYYY-MM-DD") {
		t.Errorf("a bad line: %v", err)
	}
}

func TestAFileReplacedAtItsPathIsANewInput(t *testing.T) {
	a := input{Path: "/d/2026/12/10.jsonl.gz", Size: 100, MTime: 1}
	for _, b := range []input{
		{Path: a.Path, Size: 101, MTime: 1},
		{Path: a.Path, Size: 100, MTime: 2},
		{Path: "/d/2026/12/11.jsonl.gz", Size: 100, MTime: 1},
	} {
		if a.Key() == b.Key() {
			t.Errorf("%+v has the key of %+v", b, a)
		}
	}
	if a.Key() != (input{Path: a.Path, Size: 100, MTime: 1}).Key() {
		t.Error("the same file gave two keys")
	}
}

func TestAManifestDayThatIsASymlinkIsNotAFile(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "refetch")
	real := filepath.Join(root, "elsewhere.jsonl.gz")
	touch(t, real)
	if err := os.MkdirAll(filepath.Join(dir, "2025", "01"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "2025", "01", "13.jsonl.gz")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+".days", []byte("2025-01-13\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := (layout{RefetchDirs: []string{dir}}).validate(); err == nil {
		t.Error("a symlinked day passed the manifest")
	}
}

func TestAFileChangedAfterPlanningIsNotRead(t *testing.T) {
	root := t.TempDir()
	l := layout{DailyDir: filepath.Join(root, "d")}
	p := filepath.Join(l.DailyDir, "2026", "08", "26.jsonl.gz")
	touch(t, p)
	ins, err := l.plan("2026-08")
	if err != nil || len(ins) != 1 {
		t.Fatalf("plan: %v %v", ins, err)
	}
	if err := os.WriteFile(p, []byte("grown"), 0o644); err != nil {
		t.Fatal(err)
	}
	err = read(ins[0], func(item) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "changed after it was planned") {
		t.Errorf("a replaced file was read: %v", err)
	}
}

func TestASourceFolderIsAPathNotAPattern(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "refetch[2]")
	touch(t, filepath.Join(dir, "2025", "01", "13.jsonl.gz"))
	touch(t, filepath.Join(dir, "2025", "02", "01.jsonl.gz")) // not in the manifest
	if err := os.WriteFile(dir+".days", []byte("2025-01-13\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	l := layout{RefetchDirs: []string{dir}}
	if err := l.validate(); err == nil || !strings.Contains(err.Error(), "does not list") {
		t.Errorf("the unlisted day in a bracketed folder: %v", err)
	}
	ms, err := l.months()
	if err != nil || strings.Join(ms, ",") != "2025-01,2025-02" {
		t.Errorf("months %v %v", ms, err)
	}
}

func TestTheSourceIsPartOfAnInputsIdentity(t *testing.T) {
	a := input{Path: "/x/2026/08/26.jsonl.gz", Source: srcDaily, Size: 1, MTime: 1}
	b := a
	b.Source = srcRefetch
	if a.Key() == b.Key() {
		t.Error("the same file as daily and as refetch has one key")
	}
}

func TestTheRequiredShapeIsTheOneTheDDLCreates(t *testing.T) {
	for i, want := range [][]column{targetColumns, stageColumns} {
		ddl := names("db", "x").ddl()[i]
		at := 0
		for _, c := range want {
			j := strings.Index(ddl[at:], c.Name+" "+c.Type)
			if j < 0 {
				t.Fatalf("table %d: %s %s is not next in the DDL", i, c.Name, c.Type)
			}
			at += j + len(c.Name)
		}
	}
}

func TestAManifestDayUnderASymlinkedFolderIsNotAFile(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "refetch")
	real := filepath.Join(root, "elsewhere")
	touch(t, filepath.Join(real, "13.jsonl.gz"))
	if err := os.MkdirAll(filepath.Join(dir, "2025"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "2025", "01")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+".days", []byte("2025-01-13\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := (layout{RefetchDirs: []string{dir}}).validate(); err == nil {
		t.Error("a day under a symlinked month passed the manifest")
	}
}

func TestAnExportCodeOfZeroAfter2020IsALostMinusOne(t *testing.T) {
	at := func(y int) int64 { return int64(y-1970) * 365 * 86400 * 1000 }
	if c := exportSource(exportRow{Timestamp: at(2026), Code: 0}).src.Code; c != "-1" {
		t.Errorf("2026 code 0 gave %q, want -1", c)
	}
	if c := exportSource(exportRow{Timestamp: at(2015), Code: 0}).src.Code; c != "0" {
		t.Errorf("2015 code 0 gave %q, want 0", c)
	}
}

func TestAnExportMissingAColumnIsRefused(t *testing.T) {
	type short struct {
		ID        uint64 `parquet:"id"`
		Timestamp int64  `parquet:"timestamp,timestamp(millisecond)"`
	}
	p := filepath.Join(t.TempDir(), "e.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[short](f)
	if _, err := w.Write([]short{{ID: 1, Timestamp: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	err = readExport(p, "", func(item) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "has no column") {
		t.Errorf("an export without its columns: %v", err)
	}
}

func TestAMonthUnderASymlinkIsNotPlanned(t *testing.T) {
	root := t.TempDir()
	real := filepath.Join(root, "elsewhere")
	touch(t, filepath.Join(real, "13.jsonl.gz"))
	d := filepath.Join(root, "d")
	if err := os.MkdirAll(filepath.Join(d, "2025"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(d, "2025", "01")); err != nil {
		t.Fatal(err)
	}
	if _, err := dayFiles(d, "2025-01"); err == nil {
		t.Error("a symlinked month was read")
	}
}

func TestASecondRunOnTheSameTargetIsRefused(t *testing.T) {
	tb := names("db", "locktest_"+strings.ReplaceAll(t.Name(), "/", "_"))
	unlock, err := lockTarget(tb)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockTarget(tb); err == nil {
		t.Error("a second lock on the same target was granted")
	}
	unlock()
	again, err := lockTarget(tb)
	if err != nil {
		t.Errorf("after unlock: %v", err)
	} else {
		again()
	}
}

func TestAMalformedExportMonthIsRefused(t *testing.T) {
	p := filepath.Join(t.TempDir(), "e.parquet")
	touch(t, p)
	if err := (layout{Export: p, ExportMonth: "2026-5"}).validate(); err == nil {
		t.Error("-export-month 2026-5 passed")
	}
}

func TestAnExportInMicrosecondsIsRefused(t *testing.T) {
	type micro struct {
		ID        uint64 `parquet:"id"`
		Timestamp int64  `parquet:"timestamp,timestamp(microsecond)"`
	}
	p := filepath.Join(t.TempDir(), "e.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[micro](f)
	if _, err := w.Write([]micro{{ID: 1, Timestamp: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := readExport(p, "", func(item) error { return nil }); err == nil || !strings.Contains(err.Error(), "column timestamp") {
		t.Errorf("a microsecond export: %v", err)
	}
}

func TestARetiredInputNeedsAStandIn(t *testing.T) {
	month := []input{
		{Path: "/r2/2026/08/26.jsonl.gz", Source: srcRefetch, Day: "2026-08-26"},
		{Path: "/a/wsprspots-2026-08.csv.gz", Source: srcArchive},
	}
	for _, c := range []struct {
		e    planEntry
		want bool
	}{
		{planEntry{path: "/r1/2026/08/26.jsonl.gz", source: srcRefetch, day: "2026-08-26"}, true}, // newer folder
		{planEntry{path: "/d/2026/08/26.jsonl.gz", source: srcDaily, day: "2026-08-26"}, true},    // skipped for the refetch
		{planEntry{path: "/a/wsprspots-2026-08.csv.gz", source: srcArchive}, true},                // grown at its path
		{planEntry{path: "/e.parquet", source: srcExport}, false},                                 // left off
		{planEntry{path: "/d/2026/08/27.jsonl.gz", source: srcDaily, day: "2026-08-27"}, false},   // gone
	} {
		if got := replaced(c.e, month, map[string]bool{"2026-08-26": true}, []string{"/r2", "/r1"}); got != c.want {
			t.Errorf("%+v: replaced %v, want %v", c.e, got, c.want)
		}
	}
}

func TestADailyFileDoesNotStandInForARefetch(t *testing.T) {
	month := []input{{Path: "/d/2026/08/26.jsonl.gz", Source: srcDaily, Day: "2026-08-26"}}
	if replaced(planEntry{path: "/r/2026/08/26.jsonl.gz", source: srcRefetch, day: "2026-08-26"}, month, nil, nil) {
		t.Error("a daily file stood in for a refetch")
	}
	refetch := []input{{Path: "/r/2026/08/26.jsonl.gz", Source: srcRefetch, Day: "2026-08-26"}}
	if replaced(planEntry{path: "/d/2026/08/26.jsonl.gz", source: srcDaily, day: "2026-08-26"}, refetch, nil, []string{"/r"}) {
		t.Error("a refetch stood in for a daily file whose day is not skipped")
	}
}

func TestAnExportRowOutsideItsMonthIsRefused(t *testing.T) {
	p := filepath.Join(t.TempDir(), "e.parquet")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	w := parquet.NewGenericWriter[exportRow](f)
	if _, err := w.Write([]exportRow{sampleExport()}); err != nil { // 2026-05-13
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := readExport(p, "2026-04", func(item) error { return nil }); err == nil || !strings.Contains(err.Error(), "holds a row of 2026-05") {
		t.Errorf("a May row in an April export: %v", err)
	}
	if err := readExport(p, "2026-05", func(item) error { return nil }); err != nil {
		t.Errorf("a May row in the May export: %v", err)
	}
}

func TestALiveFileUnderTheWrongDayIsRefused(t *testing.T) {
	line := `{"id":1,"t":"2026-09-03 12:00:00","rx_sign":"K1ABC","rx_loc":"FN42","snr":-10,"frequency":14097100,"tx_sign":"K2XYZ","tx_loc":"FN31","power":23,"drift":0,"distance":5,"azimuth":10,"version":"2.6.1","code":1}`
	if err := readLive(strings.NewReader(line+"\n"), "2026-09-04", func(item) error { return nil }); err == nil || !strings.Contains(err.Error(), "wrong name") {
		t.Errorf("a 09-03 spot in the 09-04 file: %v", err)
	}
	if err := readLive(strings.NewReader(line+"\n"), "2026-09-03", func(item) error { return nil }); err != nil {
		t.Errorf("a 09-03 spot in its own file: %v", err)
	}
}

func TestAnOlderRefetchDoesNotStandInForANewerOne(t *testing.T) {
	month := []input{{Path: "/r1/2026/08/26.jsonl.gz", Source: srcRefetch, Day: "2026-08-26"}}
	newer := planEntry{path: "/r2/2026/08/26.jsonl.gz", source: srcRefetch, day: "2026-08-26"}
	if replaced(newer, month, nil, []string{"/r1"}) {
		t.Error("with the newer folder left off, the older copy stood in for it")
	}
	if !replaced(newer, month, nil, []string{"/r1", "/r2"}) {
		t.Error("-refetch-dir lists /r1 first, so its copy is the newer and stands in")
	}
}

func TestAnArchiveUnderTheWrongMonthIsRefused(t *testing.T) {
	line := "9151197148,1735689600,K1ABC,FN42,-10,14.097100,K2XYZ,FN31,23,0,5,10,14,2.6.1,0\n" // 2025-01-01
	if err := readArchive(strings.NewReader(line), "2025-02", func(item) error { return nil }); err == nil || !strings.Contains(err.Error(), "wrong name") {
		t.Errorf("a January spot in the February archive: %v", err)
	}
	if err := readArchive(strings.NewReader(line), "2025-01", func(item) error { return nil }); err != nil {
		t.Errorf("a January spot in its own archive: %v", err)
	}
}

func TestASkippedDayNeedsItsRefetchEvenWithTheDailyFileGone(t *testing.T) {
	root := t.TempDir()
	l := layout{DailyDir: filepath.Join(root, "d"), SkipDaily: parseList("2026-08-25")}
	touch(t, filepath.Join(l.DailyDir, "2026/08/26.jsonl.gz")) // the 25th has been moved aside
	if _, err := l.plan("2026-08"); err == nil || !strings.Contains(err.Error(), "no refetch folder has that day") {
		t.Errorf("a skipped day with neither file: %v", err)
	}
}

func TestAnUnstorableTimestampIsARejectNotAWrongFile(t *testing.T) {
	line := "1,-1,K1ABC,FN42,-10,14.097100,K2XYZ,FN31,23,0,5,10,14,2.6.1,0\n" // 1969
	if err := readArchive(strings.NewReader(line), "2025-01", func(item) error { return nil }); err != nil {
		t.Errorf("a 1969 timestamp stopped the file: %v", err)
	}
}

func TestASamePathUnderAnotherSourceIsNotAStandIn(t *testing.T) {
	month := []input{{Path: "/r/2026/08/26.jsonl.gz", Source: srcDaily, Day: "2026-08-26"}}
	if replaced(planEntry{path: "/r/2026/08/26.jsonl.gz", source: srcRefetch, day: "2026-08-26"}, month, nil, nil) {
		t.Error("the refetch folder given as -daily-dir stood in for the refetch")
	}
}

func TestAMalformedSkipDayIsRefused(t *testing.T) {
	if err := (layout{SkipDaily: parseList("2026-12")}).validate(); err == nil {
		t.Error("-skip-daily 2026-12 passed")
	}
}
