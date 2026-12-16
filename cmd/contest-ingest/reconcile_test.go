package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Every way a log can fall between listing, disk and load log shows in its folder's row.
func TestReconcileShowsEveryGap(t *testing.T) {
	root := t.TempDir()
	d := filepath.Join(root, "cq-ww", "2026cw")
	os.MkdirAll(d, 0o755)
	os.WriteFile(filepath.Join(d, "manifest.txt"), []byte("k1abc\nw1aw\nn0call\n"), 0o644)
	for _, f := range []string{"k1abc.log", "extra.log", "download.log"} {
		os.WriteFile(filepath.Join(d, f), []byte("x"), 0o644)
	}
	// A link to a log counts, as the loader takes it.
	os.WriteFile(filepath.Join(root, "w1aw-real"), []byte("x"), 0o644)
	os.Symlink(filepath.Join(root, "w1aw-real"), filepath.Join(d, "w1aw.log"))
	os.WriteFile(filepath.Join(d, "fetched.tsv"), []byte(arrivalHeaderForTest+"k1abc.log\t1\t"+strings.Repeat("a", 64)+"\t\t\t\nw1aw.log\t1\t"+strings.Repeat("b", 64)+"\t\t\tcut"), 0o644)
	a := filepath.Join(root, "arrl-dx-cw", "2025")
	os.MkdirAll(a, 0o755)
	os.WriteFile(filepath.Join(a, "manifest.txt"), []byte("K1ABC\tcn=dxcw&yr=2025&call=K1ABC\n"), 0o644)
	os.WriteFile(filepath.Join(a, "k1abc.log"), []byte("x"), 0o644)

	os.WriteFile(filepath.Join(d, "UPPER.LOG"), []byte("x"), 0o644)
	os.WriteFile(filepath.Join(d, "manifest.txt"), []byte("k1abc\nw1aw\nn0call\nupper\n"), 0o644)
	loaded := map[string]bool{"cq-ww/2026cw/k1abc.log": true, "arrl-dx-cw/2025/k1abc.log": true, "cq-ww/2026cw/UPPER.LOG": true,
		"cq-ww/2026cw/removed.log": true, "cq-wpx/2010ph/gone.log": true}
	rows, err := reconcileTree(root, "", loaded)
	if err != nil || len(rows) != 3 {
		t.Fatal(rows, err)
	}
	arrl, wpx, cq := rows[0], rows[1], rows[2] // sorted: arrl-dx-cw, cq-wpx, cq-ww
	if wpx.Folder != "2010ph" || wpx.Loaded != 1 || wpx.LoadedGone != 1 || wpx.OnDisk != 0 || !wpx.NoListing {
		t.Errorf("a loaded folder gone from disk: %+v", wpx)
	}
	if arrl.Listed != 1 || arrl.OnDisk != 1 || arrl.Loaded != 1 || arrl.NotDownloaded+arrl.NotLoaded+arrl.NotListed != 0 {
		t.Errorf("arrl: %+v", arrl)
	}
	if cq.Listed != 4 || cq.OnDisk != 4 || cq.Loaded != 3 || cq.LoadedGone != 1 || cq.NotDownloaded != 1 || cq.NotLoaded != 2 || cq.NotListed != 1 || cq.NoArrival != 3 {
		t.Errorf("cq: %+v", cq)
	}
	var out bytes.Buffer
	printReconcile(&out, rows, -1) // a negative limit is none, not a panic
	if !strings.Contains(out.String(), "cq-ww/2026cw not loaded:  … and 2 more") {
		t.Errorf("-names -1:\n%s", out.String())
	}
	out.Reset()
	printReconcile(&out, rows, 10)
	for _, want := range []string{"cq-ww/2026cw not downloaded: n0call.log", "cq-ww/2026cw not loaded: extra.log w1aw.log", "cq-ww/2026cw not listed: extra.log", "cq-ww/2026cw loaded, gone from disk: removed.log", "total"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in\n%s", want, out.String())
		}
	}
}

const arrivalHeaderForTest = "file\tbytes\tsha256\tfetched_at\turl\tnote\n"

func TestReconcileRefusesAnUnreadableArchive(t *testing.T) {
	if _, err := reconcileTree(filepath.Join(t.TempDir(), "not-mounted"), "", nil); err == nil {
		t.Error("a missing archive reported as empty")
	}
}

func TestOneLoaderAtATime(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.lock")
	unlock, err := lockIngest(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockIngest(p); err == nil {
		t.Fatal("a second loader took the lock")
	}
	unlock()
}

func TestTheLoadLockIsPerTable(t *testing.T) {
	a := ingestLockPath("contest.bronze")
	if a != "/tmp/contest-ingest-contest.bronze.lock" {
		t.Error(a)
	}
	if a == ingestLockPath("contest.bronze_reload") {
		t.Error("two tables share a lock")
	}
	if strings.Contains(ingestLockPath("../../etc/x"), "/../") {
		t.Error("a name made a path")
	}
}

// A folder with no saved listing shows "?", not zero, and its logs aren't called unlisted.
func TestNoListingIsUnknownNotEmpty(t *testing.T) {
	root := t.TempDir()
	d := filepath.Join(root, "cq-ww", "2027cw")
	os.MkdirAll(d, 0o755)
	os.WriteFile(filepath.Join(d, "k1abc.log"), []byte("x"), 0o644)
	rows, err := reconcileTree(root, "", nil)
	if err != nil || len(rows) != 1 || !rows[0].NoListing || rows[0].NotListed != 0 {
		t.Fatal(rows, err)
	}
	var out bytes.Buffer
	printReconcile(&out, rows, 10)
	if !strings.Contains(out.String(), "no listing saved") || strings.Contains(out.String(), "not listed:") {
		t.Errorf("%s", out.String())
	}
}

func TestReconcileRefusesTheOldArchivesParent(t *testing.T) {
	root := t.TempDir()
	os.MkdirAll(filepath.Join(root, "_v2", "cq-ww", "2026cw"), 0o755)
	if _, err := reconcileTree(root, "", nil); err == nil || !strings.Contains(err.Error(), "_v2") {
		t.Errorf("%v", err)
	}
}

// -contest limits the scan, so another series' unreadable folder doesn't stop the report.
func TestReconcileOneContestScansOnlyIt(t *testing.T) {
	root := t.TempDir()
	os.MkdirAll(filepath.Join(root, "cq-ww", "2026cw"), 0o755)
	os.MkdirAll(filepath.Join(root, "arrl-10m", "2025"), 0o755)
	os.Chmod(filepath.Join(root, "arrl-10m"), 0o000)
	defer os.Chmod(filepath.Join(root, "arrl-10m"), 0o755)
	rows, err := reconcileTree(root, "cq-ww", map[string]bool{"arrl-10m/2025/x.log": true, "cq-ww/2026cw/y.log": true})
	if err != nil || len(rows) != 1 || rows[0].Contest != "cq-ww" || rows[0].LoadedGone != 1 {
		t.Fatal(rows, err)
	}
}
