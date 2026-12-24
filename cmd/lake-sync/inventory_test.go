package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/receipt"
)

func shaOf(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }

func putB(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func gz(t *testing.T, b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	w.Write(b)
	w.Close()
	return buf.Bytes()
}

// plant lays out spools the way the collectors do, with one of each case the inventory must get right.
func plant(t *testing.T) (spools map[string]string, r roots, lake string) {
	base := t.TempDir()
	data := filepath.Join(base, "wspr-data")
	live := filepath.Join(data, "live")
	solar := filepath.Join(base, "solar-data", "raw")
	other := filepath.Join(base, "rbn-data")
	state := filepath.Join(base, "export")
	lake = filepath.Join(base, "lake")
	for _, z := range []string{"raw", "state", "manifests"} {
		os.MkdirAll(filepath.Join(lake, z), 0o755)
	}

	day := []byte("day 15, first fetch\n")
	putB(t, filepath.Join(live, "2026/09/15.jsonl.gz"), day)
	putB(t, filepath.Join(live, "2026/09/fetched.tsv"), []byte("file\tbytes\tsha256\tfetched_at\turl\tnote\n"+
		fmt.Sprintf("15.jsonl.gz\t%d\t%s\t2026-09-16T20:01:02Z\thttps://db1.wspr.live\t\n", len(day), shaOf(day))))
	older := []byte("day 15, an older copy\n")
	putB(t, filepath.Join(live, "history/2026/09/15.20260916T200102Z.aaaaaaaaaaaa.jsonl.gz.kept"), older)
	putB(t, filepath.Join(live, "history/2026/09/15.20260916T200102Z.aaaaaaaaaaaa.jsonl.gz.meta.json"), []byte(`{"day":"2026-09-15","sha256":"`+shaOf(older)+`","rows":1}`))
	putB(t, filepath.Join(live, ".wspr-live-download.lock"), nil)
	dmg := []byte("damaged\n")
	putB(t, filepath.Join(live, "history/2026/09/21.20260922T200102Z.cccccccccccc.jsonl.gz.kept"), dmg)
	putB(t, filepath.Join(live, "history/2026/09/21.20260922T200102Z.cccccccccccc.jsonl.gz.meta.json"), []byte(`{"sha256":"`+shaOf(dmg)+`","rows":null,"rows_error":"unexpected EOF"}`))
	// an identical refetch, a differing one, and a quarantined one
	putB(t, filepath.Join(data, "wspr-live-refetch-2026-12-12/2026/09/15.jsonl.gz"), day)
	putB(t, filepath.Join(data, "wspr-live-refetch-2026-12-12/2026/09/16.jsonl.gz"), []byte("day 16, refetched\n"))
	putB(t, filepath.Join(live, "2026/09/16.jsonl.gz"), []byte("day 16, as held\n"))
	putB(t, filepath.Join(data, "wspr-live-quarantine-2026-12-13/refetch/2025/09/26.jsonl.gz"), []byte("day 26, short\n"))
	// WSPRnet with its ETag; WsprDaemon with its record
	putB(t, filepath.Join(data, "wsprspots-2008-03.csv.gz"), []byte("month\n"))
	putB(t, filepath.Join(data, "wsprspots-2008-03.csv.gz.etag"), []byte(`"abc"`+"\n"))
	putB(t, filepath.Join(data, "wspr-live-refetch-2026-12-12.log"), []byte("log\n"))
	wdDay := []byte("PAR1 spots\n")
	putB(t, filepath.Join(data, "wsprdaemon/spots/2020-03-29.parquet"), wdDay)
	b, _ := json.Marshal(map[string]any{"file": "2020-03-29.parquet", "table": "spots", "day": "2020-03-29", "server": "wd20.wsprdaemon.org",
		"query": "SELECT 1", "fetched_at": "2026-12-12T00:04:30Z", "server_display_name": "wd2", "bytes": len(wdDay), "sha256": shaOf(wdDay),
		"rows": 15, "downloader": "ionis-wsprdaemon-download/4.17.0"})
	putB(t, filepath.Join(data, "wsprdaemon/spots/2020-03-29.parquet.fetch.json"), b)
	putB(t, filepath.Join(data, "wsprdaemon-extract/spots-minute-0-9/2023-10-01.parquet"), []byte("PAR1 minutes 0-9\n"))
	putB(t, filepath.Join(data, "wspr-bronze-export-2026-12-13/wspr-bronze-2026-05.parquet"), []byte("PAR1 bronze\n"))
	// solar: a kept fetch with its record, the same bytes at the top level, and one with a receipt
	kp := []byte("kp\n")
	putB(t, filepath.Join(solar, "noaa_kp_index.json"), kp)
	putB(t, filepath.Join(solar, "history/2026/12/11/064504-noaa_kp_index.json.gz"), gz(t, kp))
	b, _ = json.Marshal(map[string]any{"file": "noaa_kp_index.json", "url": "https://swpc/kp", "sha256": shaOf(kp),
		"fetched_at": "2026-12-11T06:45:04.123Z", "fetched_at_kind": "receipt", "etag": "e1"})
	putB(t, filepath.Join(solar, "history/2026/12/11/064504-noaa_kp_index.json.meta.json"), b)
	putB(t, filepath.Join(solar, "history/false-zeros-20261216T075343Z/dscovr.parquet"), []byte("PAR1 before the repair\n"))
	putB(t, filepath.Join(solar, "dscovr-rtsw/history/false-zeros-20261217T000000Z/meta.json"), []byte("{}\n"))
	putB(t, filepath.Join(solar, "live_conditions.json"), []byte("{}\n"))
	putB(t, filepath.Join(solar, "dscovr/m1m/2017/09/oe_m1m.nc.gz.20260924T000000Z.aaaaaaaaaaaa.kept"), []byte("\x1f\x8b m1m old\n"))
	putB(t, filepath.Join(solar, "README.md"), []byte("readme\n"))
	putB(t, filepath.Join(solar, "noaa_kp_index.json.tmp"), []byte("partial\n"))
	putB(t, filepath.Join(data, "wsprdaemon/spots-minute-0-9/2023-10-02.parquet"), []byte("PAR1 minutes 0-9, default folder\n"))
	month := []byte("month 2026-11\n")
	putB(t, filepath.Join(data, "wsprspots-2026-11.csv.gz"), month)
	putB(t, filepath.Join(data, "fetched.tsv"), []byte("file\tbytes\tsha256\tfetched_at\turl\tnote\n"+
		fmt.Sprintf("wsprspots-2026-11.csv.gz\t%d\t%s\t2026-12-02T03:04:05Z\thttps://wsprnet.org/archive/wsprspots-2026-11.csv.gz\t\n", len(month), shaOf(month))))
	putB(t, filepath.Join(state, "nested/2026/part.parquet"), []byte("PAR1 nested\n"))
	putB(t, filepath.Join(solar, "live-history/2026/12/23/193013-goes_xray_flux.json.gz"), gz(t, []byte("xray\n")))
	xr := []byte("xray now\n")
	putB(t, filepath.Join(solar, "goes_xray_flux.json"), xr)
	rc := receipt.New("solar", map[string]any{"file": "goes_xray_flux.json"}, time.Date(2026, 12, 24, 12, 45, 13, 0, time.UTC),
		receipt.Origin{URL: "u"}, "solar-download", receipt.File{Name: "goes_xray_flux.json", Bytes: int64(len(xr)), SHA256: shaOf(xr), RowsBasis: "unknown"})
	if _, err := receipt.Write(solar, rc); err != nil {
		t.Fatal(err)
	}
	// a spool the lake doesn't take yet, with a link in it
	putB(t, filepath.Join(other, "2009/rbn.zip"), []byte("rbn\n"))
	os.Symlink("/etc/passwd", filepath.Join(other, "2009/link"))
	putB(t, filepath.Join(state, "solar_kp_versions.parquet"), []byte("PAR1 versions\n"))

	spools = map[string]string{"wspr-data": data, "solar-data": filepath.Dir(solar), "rbn-data": other, "state-solar_versions": state}
	r = roots{live: live, data: data, wd: filepath.Join(data, "wsprdaemon"), solar: solar, states: map[string]string{state: "solar_versions"}, lake: lake}
	return spools, r, lake
}

func byPath(es []*entry) map[string]*entry {
	m := map[string]*entry{}
	for _, e := range es {
		m[e.spool+"/"+e.rel] = e
	}
	return m
}

func TestInventoryDecides(t *testing.T) {
	spools, r, _ := plant(t)
	es, problems := inventory(spools, r, "20261224", 2)
	if len(problems) > 0 {
		t.Fatalf("problems: %v", problems)
	}
	m := byPath(es)
	want := func(path, kind, target string) *entry {
		t.Helper()
		e := m[path]
		if e == nil {
			t.Fatalf("%s not listed", path)
		}
		if e.kind != kind || !strings.HasPrefix(e.target, target) {
			t.Errorf("%s: kind %s, target %s; want %s, %s…", path, e.kind, e.target, kind, target)
		}
		return e
	}
	// a recorded fetch is dated by its record, to the second
	e := want("wspr-data/live/2026/09/15.jsonl.gz", "raw", "raw/wspr.live/year=2026/month=09/day=15/rev=20260916T200102.000000Z/15.jsonl.gz")
	if e.precision != "second" || e.result != "" {
		t.Errorf("recorded: precision %s, result %s", e.precision, e.result)
	}
	// an identical refetch is the same revision, not copied twice
	d := want("wspr-data/wspr-live-refetch-2026-12-12/2026/09/15.jsonl.gz", "raw", e.target)
	if d.result != "duplicate" || d.dupOf != "wspr-data/live/2026/09/15.jsonl.gz" {
		t.Errorf("identical refetch: %s, duplicate_of %s", d.result, d.dupOf)
	}
	// a differing one, and the copy we held, are two opening revisions named by their bytes
	a := want("wspr-data/wspr-live-refetch-2026-12-12/2026/09/16.jsonl.gz", "raw", "raw/wspr.live/year=2026/month=09/day=16/rev=opening-20261224-")
	b := want("wspr-data/live/2026/09/16.jsonl.gz", "raw", "raw/wspr.live/year=2026/month=09/day=16/rev=opening-20261224-")
	if a.target == b.target || a.result != "" || b.result != "" || a.precision != "unknown" {
		t.Errorf("differing refetch: %s %s, %s %s", a.target, a.result, b.target, b.result)
	}
	want("wspr-data/live/history/2026/09/15.20260916T200102Z.aaaaaaaaaaaa.jsonl.gz.kept", "raw", "raw/wspr.live/year=2026/month=09/day=15/rev=opening-20261224-")
	if k := want("wspr-data/live/history/2026/09/21.20260922T200102Z.cccccccccccc.jsonl.gz.kept", "raw", "raw/wspr.live/year=2026/month=09/day=21/rev=opening-"); k.status != "quarantined" || !strings.Contains(k.reason, "unexpected EOF") {
		t.Errorf("kept damaged: %s %s", k.status, k.reason)
	}
	if q := want("wspr-data/wspr-live-quarantine-2026-12-13/refetch/2025/09/26.jsonl.gz", "raw", "raw/wspr.live/year=2025/month=09/day=26/rev=opening-"); q.status != "quarantined" {
		t.Errorf("quarantine: status %s", q.status)
	}
	if w := want("wspr-data/wsprspots-2008-03.csv.gz", "raw", "raw/wsprnet/year=2008/month=03/rev=opening-"); w.upstream.ETag == nil || *w.upstream.ETag != `"abc"` {
		t.Errorf("wsprnet: etag %v", w.upstream.ETag)
	}
	if w := want("wspr-data/wsprdaemon/spots/2020-03-29.parquet", "raw", "raw/wsprdaemon/table=spots/year=2020/month=03/day=29/rev=20261212T000430.000000Z/"); w.rows == nil || *w.rows != 15 || w.origin.Server != "wd2" {
		t.Errorf("wsprdaemon: rows %v, origin %+v", w.rows, w.origin)
	}
	want("wspr-data/wsprdaemon/spots/2020-03-29.parquet.fetch.json", "record", "none")
	want("wspr-data/wsprdaemon-extract/spots-minute-0-9/2023-10-01.parquet", "raw", "raw/wsprdaemon/table=spots_minute_0_9/year=2023/month=10/day=01/rev=opening-")
	want("wspr-data/wspr-bronze-export-2026-12-13/wspr-bronze-2026-05.parquet", "state", "state/wspr_bronze_export/version=1/wspr-bronze-2026-05.parquet")
	want("wspr-data/wspr-live-refetch-2026-12-12.log", "operational", "none")
	want("wspr-data/live/.wspr-live-download.lock", "operational", "none")
	// solar: the kept fetch's record dates it to the millisecond; the live copy of the same bytes is a duplicate
	k := want("solar-data/raw/history/2026/12/11/064504-noaa_kp_index.json.gz", "raw", "raw/solar/file=noaa_kp_index.json/rev=20261211T064504.123000Z/noaa_kp_index.json")
	if k.precision != "millisecond" || k.upstream.ETag == nil {
		t.Errorf("solar history: precision %s, etag %v", k.precision, k.upstream.ETag)
	}
	if l := want("solar-data/raw/noaa_kp_index.json", "raw", k.target); l.result != "duplicate" {
		t.Errorf("solar live copy: %s", l.result)
	}
	putB(t, filepath.Join(r.solar, "live-history/2026/12/24/130000-noaa_kp_index.json.gz"), gz(t, []byte("kp after\n")))
	es2, p2 := inventory(spools, r, "20261224", 2)
	if lh := byPath(es2)["solar-data/raw/live-history/2026/12/24/130000-noaa_kp_index.json.gz"]; len(p2) != 0 || lh.result != "" {
		t.Errorf("a collector without receipts, fetched after they began: %v, %s", p2, lh.result)
	}
	// a dscovr-ingest poll after solar-download's receipts began, but before dscovr-ingest's own: not a problem
	putB(t, filepath.Join(r.solar, "dscovr-rtsw/2026/12/24/130000-plasma.gz"), gz(t, []byte("plasma before its receipts\n")))
	es3, p3 := inventory(spools, r, "20261224", 2)
	if d := byPath(es3)["solar-data/raw/dscovr-rtsw/2026/12/24/130000-plasma.gz"]; len(p3) != 0 || d.result != "" || !strings.Contains(d.target, "rev=20261224T130000.000000Z") {
		t.Errorf("dscovr-ingest before its receipts: %v, %s %s", p3, d.result, d.target)
	}
	want("solar-data/raw/live-history/2026/12/23/193013-goes_xray_flux.json.gz", "raw", "raw/solar/file=goes_xray_flux.json/rev=20261223T193013.000000Z/")
	// a fetch with a receipt is the hourly sync's
	if x := want("solar-data/raw/goes_xray_flux.json", "raw", "raw/solar/file=goes_xray_flux.json/rev=20261224T124513.000000Z/"); !strings.HasPrefix(x.result, "receipted") {
		t.Errorf("receipted: %s", x.result)
	}
	// an unmapped spool is listed, and a link in it is never followed
	if u := want("rbn-data/2009/rbn.zip", "unmapped", "none (not yet mapped)"); u.sha != shaOf([]byte("rbn\n")) {
		t.Errorf("unmapped: sha %s", u.sha)
	}
	if l := want("rbn-data/2009/link", "link", "none"); l.sha != "" {
		t.Errorf("link was read: %s", l.sha)
	}
	want("solar-data/raw/history/false-zeros-20261216T075343Z/dscovr.parquet", "state", "state/dscovr_false_zeros/version=1/false-zeros-20261216T075343Z/dscovr.parquet")
	want("solar-data/raw/dscovr-rtsw/history/false-zeros-20261217T000000Z/meta.json", "state", "state/dscovr_false_zeros/version=1/false-zeros-20261217T000000Z/meta.json")
	want("solar-data/raw/live_conditions.json", "derived", "none (made here")
	want("solar-data/raw/dscovr/m1m/2017/09/oe_m1m.nc.gz.20260924T000000Z.aaaaaaaaaaaa.kept", "raw", "raw/solar/file=oe_m1m.nc.gz/rev=opening-")
	want("solar-data/raw/README.md", "record", "none")
	want("solar-data/raw/noaa_kp_index.json.tmp", "operational", "none")
	want("wspr-data/wsprdaemon/spots-minute-0-9/2023-10-02.parquet", "raw", "raw/wsprdaemon/table=spots_minute_0_9/year=2023/month=10/day=02/rev=opening-")
	if w := want("wspr-data/wsprspots-2026-11.csv.gz", "raw", "raw/wsprnet/year=2026/month=11/rev=20261202T030405.000000Z/"); w.precision != "second" {
		t.Errorf("wsprnet recorded: %s", w.precision)
	}
	want("state-solar_versions/nested/2026/part.parquet", "state", "state/solar_versions/version=1/nested/2026/part.parquet")
	if x := m["solar-data/raw/goes_xray_flux.json"]; x.rev != "20261224T124513.000000Z" || x.precision != "microsecond" {
		t.Errorf("receipted row: rev %s, precision %s", x.rev, x.precision)
	}
	want("state-solar_versions/solar_kp_versions.parquet", "state", "state/solar_versions/version=1/solar_kp_versions.parquet")
}

func TestInventoryCopies(t *testing.T) {
	spools, r, lake := plant(t)
	doc := filepath.Join(t.TempDir(), "cannot-reconstruct.md")
	putB(t, doc, []byte("# What the lake cannot reconstruct\n"))
	r.attach = []string{doc}
	if err := opening(lake, "20261224", filepath.Join(t.TempDir(), "out"), spools, r, 2, false); err != nil {
		t.Fatal(err)
	}
	// the recorded fetch, with its receipt
	dir := filepath.Join(lake, "raw/wspr.live/year=2026/month=09/day=15/rev=20260916T200102.000000Z")
	if got, _ := os.ReadFile(filepath.Join(dir, "15.jsonl.gz")); string(got) != "day 15, first fetch\n" {
		t.Fatalf("copy: %q", got)
	}
	var rc receipt.Receipt
	b, _ := os.ReadFile(filepath.Join(dir, "_receipt.json"))
	if err := json.Unmarshal(b, &rc); err != nil || rc.FetchedAtPrecision != "second" || rc.FetchedAt == nil || *rc.FetchedAt != "2026-09-16T20:01:02.000000Z" {
		t.Fatalf("receipt: %s", b)
	}
	// solar history is stored ungzipped, as the fetch was
	if got, _ := os.ReadFile(filepath.Join(lake, "raw/solar/file=noaa_kp_index.json/rev=20261211T064504.123000Z/noaa_kp_index.json")); string(got) != "kp\n" {
		t.Fatalf("solar: %q", got)
	}
	// an opening revision says it has no fetch time
	m, _ := filepath.Glob(filepath.Join(lake, "raw/wsprnet/year=2008/month=03/rev=opening-20261224-*/_receipt.json"))
	if len(m) != 1 {
		t.Fatalf("wsprnet revisions: %v", m)
	}
	b, _ = os.ReadFile(m[0])
	if json.Unmarshal(b, &rc) != nil || rc.FetchedAt != nil || rc.FetchedAtPrecision != "unknown" || rc.FileMtime == "" {
		t.Fatalf("opening receipt: %s", b)
	}
	// a receipted fetch, a duplicate, a link and an unmapped spool are not copied
	for _, p := range []string{"raw/solar/file=goes_xray_flux.json/rev=20261224T124513.000000Z", "raw/rbn-data"} {
		if _, err := os.Lstat(filepath.Join(lake, p)); err == nil {
			t.Errorf("%s was copied", p)
		}
	}
	if n, _ := filepath.Glob(filepath.Join(lake, "raw/wspr.live/year=2026/month=09/day=15/rev=*")); len(n) != 2 {
		t.Errorf("day 15 revisions: %v (the recorded one and the kept older copy)", n)
	}
	if sums, _ := os.ReadFile(filepath.Join(lake, "manifests/opening-20261224/SHA256SUMS")); !strings.Contains(string(sums), "  cannot-reconstruct.md\n") {
		t.Errorf("SHA256SUMS:\n%s", sums)
	}
	for _, f := range []string{"inventory.parquet", "inventory-summary.md", "cannot-reconstruct.md", "SHA256SUMS"} {
		if _, err := os.Lstat(filepath.Join(lake, "manifests/opening-20261224", f)); err != nil {
			t.Errorf("manifest: %v", err)
		}
	}
	if _, err := os.Lstat(filepath.Join(lake, "state/solar_versions/version=1/solar_kp_versions.parquet")); err != nil {
		t.Error(err)
	}
	// made once
	if err := opening(lake, "20261224", t.TempDir(), spools, r, 2, false); err == nil || !strings.Contains(err.Error(), "made once") {
		t.Fatalf("second run: %v", err)
	}
}

// A file that changes after it was hashed is not copied, and the inventory is not certified.
func TestInventoryChangedAfterHash(t *testing.T) {
	spools, r, lake := plant(t)
	es, problems := inventory(spools, r, "20261224", 2)
	if len(problems) > 0 {
		t.Fatal(problems)
	}
	p := filepath.Join(r.live, "2026/09/16.jsonl.gz")
	putB(t, p, []byte("day 16, rewritten meanwhile\n"))
	problems = copyAll(lake, es)
	e := byPath(es)["wspr-data/live/2026/09/16.jsonl.gz"]
	if len(problems) != 1 || !strings.HasPrefix(e.result, "failed: no copy of it holds") {
		t.Fatalf("problems %v, result %s", problems, e.result)
	}
	if _, err := os.Lstat(filepath.Join(lake, e.target)); err == nil {
		t.Fatal("copied anyway")
	}
	// the run as a whole: nothing written to manifests/
	out := t.TempDir()
	putB(t, filepath.Join(r.live, "2026/09/16.jsonl.gz"), []byte("day 16, as held\n"))
	afterFill = func(tmp string) { os.Chmod(tmp, 0o644); os.WriteFile(tmp, []byte("bad"), 0o644) }
	defer func() { afterFill = nil }()
	if err := opening(lake, "20261224", out, spools, r, 2, false); err == nil {
		t.Fatal("a copy that read back wrong was certified")
	}
	if _, err := os.Lstat(filepath.Join(lake, "manifests/opening-20261224/SHA256SUMS")); err == nil {
		t.Fatal("manifest written")
	}
	if _, err := os.Lstat(filepath.Join(out, "inventory.parquet")); err != nil {
		t.Fatal("no inventory for the failed run:", err)
	}
}

func TestInventoryDryRun(t *testing.T) {
	spools, r, lake := plant(t)
	out := t.TempDir()
	if err := opening(lake, "20261224", out, spools, r, 2, true); err != nil {
		t.Fatal(err)
	}
	if n, _ := os.ReadDir(filepath.Join(lake, "raw")); len(n) != 0 {
		t.Fatalf("dry run copied: %v", n)
	}
	s, _ := os.ReadFile(filepath.Join(out, "inventory-summary.md"))
	if !strings.Contains(string(s), "not copied (dry run)") {
		t.Fatalf("summary:\n%s", s)
	}
}

// Two different fetches recorded at the same second can't share a revision.
func TestInventoryRevCollision(t *testing.T) {
	spools, r, _ := plant(t)
	a, b := []byte("rtsw a\n"), []byte("rtsw b\n")
	putB(t, filepath.Join(r.solar, "dscovr-rtsw/2026/12/22/000010-plasma.gz"), gz(t, a))
	putB(t, filepath.Join(r.solar, "dscovr-rtsw/2026/12/22/000010-plasma-2.gz"), gz(t, b))
	es, problems := inventory(spools, r, "20261224", 2)
	if len(problems) != 1 {
		t.Fatalf("problems: %v", problems)
	}
	for _, e := range es {
		if strings.Contains(e.rel, "000010-plasma") && !strings.HasPrefix(e.result, "refused") {
			t.Errorf("%s: %s", e.rel, e.result)
		}
	}
}

// Each of these is a problem: the run is not certified, and the file is not copied.
func TestInventoryProblems(t *testing.T) {
	cases := map[string]func(t *testing.T, r roots){
		"a record naming other bytes": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "history/2026/12/12/010101-sfi.txt.gz"), gz(t, []byte("sfi\n")))
			putB(t, filepath.Join(r.solar, "history/2026/12/12/010101-sfi.txt.meta.json"), []byte(`{"file":"sfi.txt","sha256":"`+strings.Repeat("0", 64)+`","received_at":"2026-12-12T01:01:01Z"}`))
		},
		"a record that is a link": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "history/2026/12/12/010101-sfi.txt.gz"), gz(t, []byte("sfi\n")))
			os.Symlink("/etc/hostname", filepath.Join(r.solar, "history/2026/12/12/010101-sfi.txt.meta.json"))
		},
		"a receipt naming another size": func(t *testing.T, r roots) {
			sfi := []byte("sfi\n")
			putB(t, filepath.Join(r.solar, "sfi.txt"), sfi)
			rc := receipt.New("solar", map[string]any{"file": "sfi.txt"}, time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC), receipt.Origin{URL: "u"},
				"solar-download", receipt.File{Name: "sfi.txt", Bytes: 99, SHA256: shaOf(sfi), RowsBasis: "unknown"})
			receipt.Write(r.solar, rc)
		},
		"a receipt-era record without its receipt": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "history/2026/12/10/010101-sfi.txt.gz"), gz(t, []byte("sfi early\n")))
			putB(t, filepath.Join(r.solar, "history/2026/12/10/010101-sfi.txt.meta.json"), []byte(`{"file":"sfi.txt","sha256":"`+shaOf([]byte("sfi early\n"))+`","received_at":"2026-12-10T01:01:01.000001Z","collector":"solar-download"}`))
		},
		"a kept wspr.live copy whose record names other bytes": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "sfi.txt"), []byte("sfi\n")) // the run copies nothing at all, sfi.txt included
			putB(t, filepath.Join(r.live, "history/2026/09/20.20260921T200102Z.bbbbbbbbbbbb.jsonl.gz.kept"), []byte("kept\n"))
			putB(t, filepath.Join(r.live, "history/2026/09/20.20260921T200102Z.bbbbbbbbbbbb.jsonl.gz.meta.json"), []byte(`{"sha256":"`+strings.Repeat("1", 64)+`"}`))
		},
		"a fetched.tsv line too long to read": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "sfi.txt"), []byte("sfi\n"))
			putB(t, filepath.Join(r.live, "2026/10/fetched.tsv"), append([]byte("file\tbytes\n"), bytes.Repeat([]byte("x"), 17<<20)...))
		},
		"two state files for one target": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "sfi.txt"), []byte("sfi\n"))
			putB(t, filepath.Join(r.data, "wspr-bronze-export-2026-12-20/wspr-bronze-2026-05.parquet"), []byte("PAR1 another export\n"))
		},
		"a dscovr-ingest poll after its first receipt, without one": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "sfi.txt"), []byte("sfi\n"))
			first := []byte("plasma first\n")
			putB(t, filepath.Join(r.solar, "dscovr-rtsw/2026/12/24/140000-plasma.gz"), gz(t, first))
			rc := receipt.New("solar", map[string]any{"file": "plasma"}, time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC), receipt.Origin{URL: "u"},
				"ionis-dscovr-ingest/4.32.0 (+https://github.com/IONIS-AI/ionis-apps)", receipt.File{Name: "plasma", Bytes: int64(len(first)), SHA256: shaOf(first), RowsBasis: "unknown"})
			receipt.Write(r.solar, rc)
			putB(t, filepath.Join(r.solar, "dscovr-rtsw/2026/12/24/141500-plasma.gz"), gz(t, []byte("plasma later, no receipt\n")))
		},
		"a receipt whose bytes are nowhere": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "sfi.txt"), []byte("sfi now\n"))
			rc := receipt.New("solar", map[string]any{"file": "sfi.txt"}, time.Date(2026, 12, 24, 12, 50, 0, 0, time.UTC), receipt.Origin{URL: "u"},
				"solar-download", receipt.File{Name: "sfi.txt", Bytes: 7, SHA256: shaOf([]byte("sfi old")), RowsBasis: "unknown"})
			receipt.Write(r.solar, rc)
		},
		"a WsprDaemon day whose .fetch.json names other bytes": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "sfi.txt"), []byte("sfi\n"))
			putB(t, filepath.Join(r.wd, "noise/2020-04-01.parquet"), []byte("PAR1 noise\n"))
			putB(t, filepath.Join(r.wd, "noise/2020-04-01.parquet.fetch.json"), []byte(`{"file":"2020-04-01.parquet","table":"noise","day":"2020-04-01","fetched_at":"2026-12-12T00:00:00Z","sha256":"`+strings.Repeat("2", 64)+`"}`))
		},
		"a later receipt-era fetch of bytes seen before, without its receipt": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "sfi.txt"), []byte("sfi\n"))
			kp := []byte("kp\n") // the same bytes as the fixture's 2026-12-11 history entry
			putB(t, filepath.Join(r.solar, "history/2026/12/24/131500-noaa_kp_index.json.gz"), gz(t, kp))
			putB(t, filepath.Join(r.solar, "history/2026/12/24/131500-noaa_kp_index.json.meta.json"), []byte(`{"file":"noaa_kp_index.json","sha256":"`+shaOf(kp)+`","received_at":"2026-12-24T13:15:00.000001Z","collector":"x"}`))
		},
		"a receipt the hourly sync would refuse": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "receipts/2026/12/x.solar.sfi.txt.receipt.json"), []byte(`{"receipt_version":1,"source":"solar","partition":{"file":"sfi.txt"},"files":[{"name":"sfi.txt"}]}`))
		},
		"a fetch after receipts began, without one": func(t *testing.T, r roots) {
			putB(t, filepath.Join(r.solar, "history/2026/12/24/130000-sfi.txt.gz"), gz(t, []byte("sfi late\n")))
			putB(t, filepath.Join(r.solar, "history/2026/12/24/130000-sfi.txt.meta.json"), []byte(`{"file":"sfi.txt","sha256":"`+shaOf([]byte("sfi late\n"))+`","received_at":"2026-12-24T13:00:00.000001Z"}`))
		},
	}
	for name, plantIt := range cases {
		t.Run(name, func(t *testing.T) {
			spools, r, lake := plant(t)
			plantIt(t, r)
			if err := opening(lake, "20261224", t.TempDir(), spools, r, 2, false); err == nil {
				t.Fatal("certified")
			}
			if m, _ := filepath.Glob(filepath.Join(lake, "raw/solar/file=sfi.txt/*")); len(m) != 0 {
				t.Fatalf("copied: %v", m)
			}
			if _, err := os.Lstat(filepath.Join(lake, "manifests/opening-20261224/SHA256SUMS")); err == nil {
				t.Fatal("manifest written")
			}
		})
	}
}

// Made once per lake, whatever date the second run is given.
func TestInventoryOncePerLake(t *testing.T) {
	spools, r, lake := plant(t)
	if err := opening(lake, "20261224", t.TempDir(), spools, r, 2, false); err != nil {
		t.Fatal(err)
	}
	if err := opening(lake, "20261225", t.TempDir(), spools, r, 2, false); err == nil || !strings.Contains(err.Error(), "made once") {
		t.Fatalf("another date: %v", err)
	}
}

func TestInventoryManifestsUnreadable(t *testing.T) {
	spools, r, lake := plant(t)
	os.RemoveAll(filepath.Join(lake, "manifests"))
	if err := opening(lake, "20261224", t.TempDir(), spools, r, 2, false); err == nil || !strings.Contains(err.Error(), "can't tell") {
		t.Fatalf("no manifests folder: %v", err)
	}
	if m, _ := filepath.Glob(filepath.Join(lake, "raw", "*")); len(m) != 0 {
		t.Fatalf("copied: %v", m)
	}
}

// An excluded folder is never opened: an unreadable file in it is no problem, and nothing under it is listed.
func TestInventoryExclude(t *testing.T) {
	spools, r, lake := plant(t)
	private := filepath.Join(r.data, "..", "rbn-data", "logbooks")
	private = filepath.Clean(private)
	putB(t, filepath.Join(private, "mine.adi"), []byte("private\n"))
	os.Chmod(filepath.Join(private, "mine.adi"), 0o000)
	os.Chmod(private, 0o000)
	defer os.Chmod(private, 0o755)
	if os.Getuid() == 0 {
		t.Skip("root reads anything")
	}
	if _, problems := inventory(spools, r, "20261224", 2); len(problems) == 0 {
		t.Fatal("an unreadable folder is a problem when it is not excluded")
	}
	r.exclude = map[string]bool{private: true}
	es, problems := inventory(spools, r, "20261224", 2)
	if len(problems) != 0 {
		t.Fatalf("problems: %v", problems)
	}
	for _, e := range es {
		if strings.Contains(e.abs, "logbooks") {
			t.Fatalf("listed: %s", e.abs)
		}
	}
	out := t.TempDir()
	if err := opening(lake, "20261224", out, spools, r, 2, true); err != nil {
		t.Fatal(err)
	}
	if s, _ := os.ReadFile(filepath.Join(out, "inventory-summary.md")); !strings.Contains(string(s), "1 folder(s) excluded by the owner's choice") || strings.Contains(string(s), "logbooks") {
		t.Fatalf("summary:\n%s", s)
	}
}
