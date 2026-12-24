package main

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/receipt"
)

var at = time.Date(2026, 12, 23, 20, 19, 59, 123456000, time.UTC)

func put(t *testing.T, path, body string) receipt.File {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(body))
	return receipt.File{Name: filepath.Base(path), Bytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:]), RowsBasis: "unknown"}
}

func rcpt(t *testing.T, spool, source string, part map[string]any, when time.Time, f receipt.File) {
	t.Helper()
	if _, err := receipt.Write(spool, receipt.New(source, part, when, receipt.Origin{URL: "https://x"}, "test", f)); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// spools is a wspr.live, WSPRnet, WsprDaemon and solar spool, each with one fetch, and a wspr.live
// day fetched twice: the first copy now under history/, as the collector keeps it.
func spools(t *testing.T) (live, data, solar string) {
	root := t.TempDir()
	live, data, solar = filepath.Join(root, "live"), filepath.Join(root, "data"), filepath.Join(root, "solar")
	day := map[string]any{"year": 2026, "month": 12, "day": 3}

	first := put(t, filepath.Join(live, "history", "2026", "12", "03.20261203T000000Z.x.jsonl.gz.kept"), "first")
	os.Rename(filepath.Join(live, "history", "2026", "12", "03.20261203T000000Z.x.jsonl.gz.kept"),
		filepath.Join(live, "history", "2026", "12", "03.20261203T000000Z."+first.SHA256[:12]+".jsonl.gz.kept"))
	first.Name = "03.jsonl.gz"
	rcpt(t, live, "wspr.live", day, at.Add(-time.Hour), first)
	rcpt(t, live, "wspr.live", day, at, put(t, filepath.Join(live, "2026", "12", "03.jsonl.gz"), "second"))

	rcpt(t, data, "wsprnet", map[string]any{"year": 2026, "month": 11}, at,
		put(t, filepath.Join(data, "wsprspots-2026-11.csv.gz"), "month"))
	rcpt(t, filepath.Join(data, "wsprdaemon"), "wsprdaemon", map[string]any{"table": "noise", "year": 2026, "month": 12, "day": 3}, at,
		put(t, filepath.Join(data, "wsprdaemon", "noise", "2026-12-03.parquet"), "noise"))

	// solar: the bytes are only in history (gzipped), the top-level copy has moved on
	f := put(t, filepath.Join(solar, "kp.txt"), "kp v1")
	put(t, filepath.Join(solar, "kp.txt"), "kp v2")
	h := filepath.Join(solar, "history", "2026", "12", "23", "201959-kp.txt")
	os.MkdirAll(filepath.Dir(h), 0o755)
	gz, _ := os.Create(h + ".gz")
	zw := gzip.NewWriter(gz)
	zw.Write([]byte("kp v1"))
	zw.Close()
	gz.Close()
	os.WriteFile(h+".meta.json", []byte(`{"file":"kp.txt","sha256":"`+f.SHA256+`"}`), 0o644)
	rcpt(t, solar, "solar", map[string]any{"file": "kp.txt"}, at, f)
	return live, data, solar
}

func TestEveryRevisionIsCopiedAndVerified(t *testing.T) {
	live, data, solar := spools(t)
	lake := lakeDir(t)
	done, skipped, failures := run(lake, sources(live, data, solar))
	if len(failures) != 0 || done != 5 || skipped != 0 {
		t.Fatalf("done %d skipped %d failures %v", done, skipped, failures)
	}
	want := map[string]string{
		"raw/wspr.live/year=2026/month=12/day=03/rev=20261223T191959.123456Z/03.jsonl.gz":                     "first",
		"raw/wspr.live/year=2026/month=12/day=03/rev=20261223T201959.123456Z/03.jsonl.gz":                     "second",
		"raw/wsprnet/year=2026/month=11/rev=20261223T201959.123456Z/wsprspots-2026-11.csv.gz":                 "month",
		"raw/wsprdaemon/table=noise/year=2026/month=12/day=03/rev=20261223T201959.123456Z/2026-12-03.parquet": "noise",
		"raw/solar/file=kp.txt/rev=20261223T201959.123456Z/kp.txt":                                            "kp v1",
	}
	for p, body := range want {
		if got := read(t, filepath.Join(lake, p)); got != body {
			t.Errorf("%s = %q, want %q", p, got, body)
		}
		r := read(t, filepath.Join(lake, filepath.Dir(p), "_receipt.json"))
		if !strings.Contains(r, `"rev": "`+strings.TrimPrefix(filepath.Base(filepath.Dir(p)), "rev=")+`"`) {
			t.Errorf("%s: receipt %s", p, r)
		}
	}
	// the spool's receipt, byte for byte
	m, _ := filepath.Glob(filepath.Join(data, "receipts", "*", "*", "*.wsprnet.*"))
	if read(t, m[0]) != read(t, filepath.Join(lake, "raw/wsprnet/year=2026/month=11/rev=20261223T201959.123456Z/_receipt.json")) {
		t.Error("receipt changed on the way")
	}
	// no temporary files left in the lake
	filepath.Walk(lake, func(p string, fi os.FileInfo, err error) error {
		if err == nil && strings.HasSuffix(p, ".part") {
			t.Errorf("left %s", p)
		}
		return nil
	})
	// a second run copies nothing
	if done, skipped, failures := run(lake, sources(live, data, solar)); done != 0 || skipped != 5 || len(failures) != 0 {
		t.Fatalf("rerun: done %d skipped %d failures %v", done, skipped, failures)
	}
}

func TestBytesNowhereAreRefusedAndNothingIsWritten(t *testing.T) {
	live, _, _ := spools(t)
	os.WriteFile(filepath.Join(live, "2026", "12", "03.jsonl.gz"), []byte("changed under us"), 0o644)
	lake := lakeDir(t)
	done, _, failures := run(lake, sources(live, "", ""))
	if done != 1 || len(failures) != 1 || !strings.Contains(failures[0], "refused") {
		t.Fatalf("done %d failures %v", done, failures)
	}
	if _, err := os.Stat(filepath.Join(lake, "raw/wspr.live/year=2026/month=12/day=03/rev=20261223T201959.123456Z/_receipt.json")); err == nil {
		t.Fatal("a receipt was copied for bytes that were not")
	}
}

func TestTheLakeIsNeverReplaced(t *testing.T) {
	_, data, _ := spools(t)
	lake := lakeDir(t)
	dir := filepath.Join(lake, "raw/wsprnet/year=2026/month=11/rev=20261223T201959.123456Z")
	os.MkdirAll(dir, 0o755)
	os.WriteFile(filepath.Join(dir, "wsprspots-2026-11.csv.gz"), []byte("other"), 0o644)
	_, _, failures := run(lake, sources("", data, "")[:1])
	if len(failures) != 1 || !strings.Contains(failures[0], "other bytes") {
		t.Fatalf("failures %v", failures)
	}
	if read(t, filepath.Join(dir, "wsprspots-2026-11.csv.gz")) != "other" {
		t.Fatal("replaced")
	}
	// and another receipt for a revision already complete is an error, not a skip
	os.Remove(filepath.Join(dir, "wsprspots-2026-11.csv.gz"))
	os.WriteFile(filepath.Join(dir, "_receipt.json"), []byte("{}"), 0o644)
	if _, _, failures := run(lake, sources("", data, "")[:1]); len(failures) != 1 || !strings.Contains(failures[0], "another receipt") {
		t.Fatalf("failures %v", failures)
	}
}

func TestABadPartitionIsRefused(t *testing.T) {
	spool := t.TempDir()
	f := put(t, filepath.Join(spool, "..x"), "x")
	rcpt(t, spool, "solar", map[string]any{"file": "../../etc"}, at, f)
	if _, _, failures := run(lakeDir(t), sources("", "", spool)); len(failures) != 1 || !strings.Contains(failures[0], "partition") {
		t.Fatalf("failures %v", failures)
	}
}

// A receipts folder that can't be read is a failure, not an empty spool; a spool with no
// receipts/ at all is none.
func TestAnUnreadableReceiptsFolderIsReported(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder")
	}
	_, data, _ := spools(t)
	month := filepath.Join(data, "receipts", "2026", "12")
	os.Chmod(month, 0)
	defer os.Chmod(month, 0o755)
	if _, _, failures := run(lakeDir(t), sources("", data, "")[:1]); len(failures) != 1 || !strings.Contains(failures[0], "receipts") {
		t.Fatalf("failures %v", failures)
	}
	if done, _, failures := run(lakeDir(t), sources(t.TempDir(), "", "")); done != 0 || len(failures) != 0 {
		t.Fatalf("an empty spool: done %d failures %v", done, failures)
	}
}

// A link on the way into the lake, or in a spool's receipts/, is refused, never followed or skipped.
func TestLinksAreRefused(t *testing.T) {
	_, data, _ := spools(t)
	lake, elsewhere := lakeDir(t), t.TempDir()
	os.MkdirAll(filepath.Join(lake, "raw"), 0o755)
	os.Symlink(elsewhere, filepath.Join(lake, "raw", "wsprnet"))
	if _, _, failures := run(lake, sources("", data, "")[:1]); len(failures) != 1 || !strings.Contains(failures[0], "link") {
		t.Fatalf("failures %v", failures)
	}
	if ents, _ := os.ReadDir(elsewhere); len(ents) != 0 {
		t.Fatalf("written through the link: %v", ents)
	}
	spool := t.TempDir()
	os.Symlink(filepath.Join(data, "receipts"), filepath.Join(spool, "receipts"))
	if _, _, failures := run(lakeDir(t), []source{{name: "wsprnet", spool: spool}}); len(failures) != 1 || !strings.Contains(failures[0], "link") {
		t.Fatalf("failures %v", failures)
	}
}

// lakeDir is a lake with its raw/ (in production, a mount of its own).
func lakeDir(t *testing.T) string {
	lake := t.TempDir()
	if err := os.Mkdir(filepath.Join(lake, "raw"), 0o755); err != nil {
		t.Fatal(err)
	}
	return lake
}

// A copy that does not read back as written is refused: no file, no receipt, no temporary left.
func TestACopyThatDoesNotReadBackIsRefused(t *testing.T) {
	_, data, _ := spools(t)
	lake := lakeDir(t)
	afterFill = func(tmp string) {
		if !strings.HasSuffix(tmp, ".part") || strings.Contains(tmp, "_receipt") {
			return
		}
		os.Chmod(tmp, 0o644)
		os.WriteFile(tmp, []byte("damaged"), 0o644)
	}
	defer func() { afterFill = nil }()
	done, _, failures := run(lake, sources("", data, "")[:1])
	if done != 0 || len(failures) != 1 || !strings.Contains(failures[0], "does not read back") {
		t.Fatalf("done %d failures %v", done, failures)
	}
	dir := filepath.Join(lake, "raw/wsprnet/year=2026/month=11/rev=20261223T201959.123456Z")
	ents, _ := os.ReadDir(dir)
	if len(ents) != 0 {
		t.Fatalf("left in the lake: %v", ents)
	}
}

// A receipt older than -max-age that is not in the lake is backlog; a fresh one, or one synced, is not.
func TestBacklog(t *testing.T) {
	_, data, _ := spools(t)
	lake := lakeDir(t)
	srcs := sources("", data, "")[:1] // wsprnet: one receipt, fetched at `at`
	if n, _ := backlog(lake, srcs, 24*time.Hour, at.Add(23*time.Hour)); n != 0 {
		t.Fatalf("a receipt 23 h old is backlog: %d", n)
	}
	n, oldest := backlog(lake, srcs, 24*time.Hour, at.Add(25*time.Hour))
	if n != 1 || !strings.HasPrefix(oldest, "20261223T201959.123456Z") {
		t.Fatalf("backlog %d oldest %q", n, oldest)
	}
	if _, _, failures := run(lake, srcs); len(failures) != 0 {
		t.Fatal(failures)
	}
	if n, _ := backlog(lake, srcs, 24*time.Hour, at.Add(25*time.Hour)); n != 0 {
		t.Fatalf("a synced receipt is backlog: %d", n)
	}
}

// The other solar collectors' receipts are found where those collectors keep their bytes: a
// dscovr-ingest poll, gzipped, under the second it arrived (and a second poll in that second), and
// the NCEI mirrors' files by name.
func TestOtherSolarCollectorsAreFound(t *testing.T) {
	solar := t.TempDir()
	lake := lakeDir(t)
	poll := func(name, body string, when time.Time, suffix string) {
		var b strings.Builder
		zw := gzip.NewWriter(&b)
		zw.Write([]byte(body))
		zw.Close()
		p := filepath.Join(solar, "dscovr-rtsw", when.Format("2006/01/02"), when.Format("150405")+"-"+name+suffix+".gz")
		put(t, p, b.String())
		sum := sha256.Sum256([]byte(body))
		rcpt(t, solar, "solar", map[string]any{"file": name}, when,
			receipt.File{Name: name, Bytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:]), RowsBasis: "unknown"})
	}
	poll("plasma", "plasma one\n", at, "")
	poll("mag", "mag two\n", at.Add(time.Microsecond), "-2") // the second poll in the same second
	nc := put(t, filepath.Join(solar, "goes-xrs/goes19/2026/12/sci_x_d20261215.nc"), "HDF5 x\n")
	rcpt(t, solar, "solar", map[string]any{"file": nc.Name}, at, nc)
	gzf := put(t, filepath.Join(solar, "dscovr/f1m/2017/09/oe_f1m.nc.gz"), "\x1f\x8b f1m\n")
	rcpt(t, solar, "solar", map[string]any{"file": gzf.Name}, at, gzf)

	// a DSCOVR file NCEI replaced: the earlier copy is kept beside it, and its receipt finds it there
	old := put(t, filepath.Join(solar, "dscovr/m1m/2017/09/oe_m1m.nc.gz.20260924T000000Z.aaaaaaaaaaaa.kept"), "\x1f\x8b m1m old\n")
	old.Name = "oe_m1m.nc.gz"
	rcpt(t, solar, "solar", map[string]any{"file": old.Name}, at, old)
	put(t, filepath.Join(solar, "dscovr/m1m/2017/09/oe_m1m.nc.gz"), "\x1f\x8b m1m new\n")

	done, _, failures := run(lake, sources("", "", solar))
	if len(failures) > 0 || done != 5 {
		t.Fatalf("done %d, failures %v", done, failures)
	}
	rev := "rev=" + at.Format(receipt.RevLayout)
	for p, want := range map[string]string{
		"raw/solar/file=plasma/" + rev + "/plasma":                                              "plasma one\n",
		"raw/solar/file=mag/rev=" + at.Add(time.Microsecond).Format(receipt.RevLayout) + "/mag": "mag two\n",
		"raw/solar/file=sci_x_d20261215.nc/" + rev + "/sci_x_d20261215.nc":                      "HDF5 x\n",
		"raw/solar/file=oe_f1m.nc.gz/" + rev + "/oe_f1m.nc.gz":                                  "\x1f\x8b f1m\n",
		"raw/solar/file=oe_m1m.nc.gz/" + rev + "/oe_m1m.nc.gz":                                  "\x1f\x8b m1m old\n",
	} {
		if got := read(t, filepath.Join(lake, p)); got != want {
			t.Errorf("%s: %q", p, got)
		}
	}
}
