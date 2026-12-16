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
	for _, f := range []string{"k1abc.log", "w1aw.log", "extra.log", "download.log"} {
		os.WriteFile(filepath.Join(d, f), []byte("x"), 0o644)
	}
	os.WriteFile(filepath.Join(d, "fetched.tsv"), []byte(arrivalHeaderForTest+"k1abc.log\t1\th\t\t\t\n"), 0o644)
	a := filepath.Join(root, "arrl-dx-cw", "2025")
	os.MkdirAll(a, 0o755)
	os.WriteFile(filepath.Join(a, "manifest.txt"), []byte("K1ABC\tcn=dxcw&yr=2025&call=K1ABC\n"), 0o644)
	os.WriteFile(filepath.Join(a, "k1abc.log"), []byte("x"), 0o644)

	loaded := map[string]bool{"cq-ww/2026cw/k1abc.log": true, "arrl-dx-cw/2025/k1abc.log": true}
	rows, err := reconcileTree(root, loaded)
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	arrl, cq := rows[0], rows[1]
	if arrl.Listed != 1 || arrl.OnDisk != 1 || arrl.Loaded != 1 || arrl.NotDownloaded+arrl.NotLoaded+arrl.NotListed != 0 {
		t.Errorf("arrl: %+v", arrl)
	}
	if cq.Listed != 3 || cq.OnDisk != 3 || cq.Loaded != 1 || cq.NotDownloaded != 1 || cq.NotLoaded != 2 || cq.NotListed != 1 || cq.NoArrival != 2 {
		t.Errorf("cq: %+v", cq)
	}
	var out bytes.Buffer
	printReconcile(&out, rows, 10)
	for _, want := range []string{"cq-ww/2026cw not downloaded: n0call.log", "cq-ww/2026cw not loaded: extra.log w1aw.log", "cq-ww/2026cw not listed: extra.log", "total"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in\n%s", want, out.String())
		}
	}
}

const arrivalHeaderForTest = "file\tbytes\tsha256\tfetched_at\turl\tnote\n"
