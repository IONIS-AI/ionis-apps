package main

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func f32(v float32) *float32 { return &v }

func row(min int, bz, bt, bx, by, speed, density, temp *float32) zeroRow {
	t := time.Date(2026, 3, 1, 0, min, 0, 0, time.UTC)
	return zeroRow{Date: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), Time: t, BzGSM: bz, Bt: bt, BxGSM: bx, ByGSM: by,
		Speed: speed, Density: density, Temperature: temp, SourceFile: "dscovr-7day", UpdatedAt: t.Add(time.Hour)}
}

// Each plasma 0 is its own null; the field components go only with a Bt of 0; a Bz of 0 with a
// field present is a reading and stays.
func TestTheRuleRestoresOnlyNullsStoredAsZero(t *testing.T) {
	n := nulled{}
	cases := []struct {
		in    zeroRow
		match bool
		check func(zeroRow) bool
	}{
		{row(0, f32(0), f32(0), f32(0), f32(0), f32(0), f32(0), f32(0)), true,
			func(r zeroRow) bool {
				return r.BzGSM == nil && r.Bt == nil && r.BxGSM == nil && r.ByGSM == nil && r.Speed == nil && r.Density == nil && r.Temperature == nil
			}},
		{row(1, f32(-3), f32(5), f32(1), f32(2), f32(400), f32(5), f32(0)), true,
			func(r zeroRow) bool { return r.Temperature == nil && *r.Speed == 400 && *r.Density == 5 && *r.Bt == 5 }},
		{row(2, f32(0), f32(4), f32(0), f32(2), f32(400), f32(5), f32(9e4)), false, nil},
		{row(3, nil, nil, nil, nil, nil, nil, nil), false, nil},
		{row(4, f32(-2), f32(0), f32(0), f32(1), f32(400), f32(5), f32(9e4)), true,
			func(r zeroRow) bool {
				return r.Bt == nil && r.BxGSM != nil && *r.BxGSM == 0 && *r.ByGSM == 1 && *r.BzGSM == -2
			}},
	}
	for i, c := range cases {
		if falseZero(c.in) != c.match {
			t.Errorf("case %d: matched %v", i, !c.match)
			continue
		}
		if c.match && !c.check(correct(c.in, n)) {
			t.Errorf("case %d: corrected wrong: %+v", i, correct(c.in, nulled{}))
		}
	}
	want := nulled{"speed": 1, "density": 1, "temperature": 2, "bt": 2, "bx_gsm": 1, "by_gsm": 1, "bz_gsm": 1}
	for k, v := range want {
		if n[k] != v {
			t.Errorf("%s nulled %d, want %d", k, n[k], v)
		}
	}
}

// The backup reads back as exactly the rows given, with a meta naming its size and digest, and
// is never written over.
func TestTheBackupHoldsExactlyTheRows(t *testing.T) {
	dir := t.TempDir()
	rows := []zeroRow{
		row(0, f32(0), f32(0), f32(0), f32(0), f32(0), f32(0), f32(0)),
		row(1, f32(-3), f32(5), nil, f32(2), f32(400), f32(5), f32(0)),
	}
	path, err := writeBackup(dir, "b", rows, backupMeta{Table: "x.dscovr"})
	if err != nil {
		t.Fatal(err)
	}
	if path != filepath.Join(dir, "history", "b", "dscovr.parquet") {
		t.Fatalf("backup at %s", path)
	}
	back, sum, size, err := readBackup(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := sameRows(back, rows); err != nil {
		t.Fatal(err)
	}
	metaPath := filepath.Join(filepath.Dir(path), "meta.json")
	var m backupMeta
	b, _ := os.ReadFile(metaPath)
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if m.Rows != 2 || m.SHA256 != sum || m.Bytes != size || m.File != "dscovr.parquet" || m.Table != "x.dscovr" {
		t.Errorf("meta %+v", m)
	}
	if _, err := writeBackup(dir, "b", rows[:1], backupMeta{}); err == nil {
		t.Error("a second backup of the same name was written")
	}
	if again, _, _, _ := readBackup(path); len(again) != 2 {
		t.Error("the first backup changed")
	}
	if b2, _ := os.ReadFile(metaPath); string(b2) != string(b) {
		t.Error("the first backup's meta changed")
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "history", ".*")); len(left) != 0 {
		t.Errorf("left %v", left)
	}
	t.Cleanup(func() { os.Chmod(filepath.Dir(path), 0o755) }) // so the test's folder can be removed
}

// A difference anywhere in a row is caught.
func TestSameRowsCatchesAnyDifference(t *testing.T) {
	a := []zeroRow{row(1, f32(-3), f32(5), nil, f32(2), f32(400), f32(5), f32(0))}
	for name, change := range map[string]func(*zeroRow){
		"value":   func(r *zeroRow) { r.Speed = f32(401) },
		"null":    func(r *zeroRow) { r.BxGSM = f32(0) },
		"source":  func(r *zeroRow) { r.SourceFile = "x" },
		"version": func(r *zeroRow) { r.UpdatedAt = r.UpdatedAt.Add(time.Second) },
		"-0":      func(r *zeroRow) { r.Temperature = f32(float32(math.Copysign(0, -1))) },
	} {
		b := []zeroRow{a[0]}
		change(&b[0])
		if sameRows(b, a) == nil {
			t.Errorf("%s: no difference found", name)
		}
	}
	if sameRows(a[:0], a) == nil {
		t.Error("a missing row went unseen")
	}
}

func TestExpectAfter(t *testing.T) {
	before := counts{Rows: 10, Matching: 3, Speed: 1, Bt: 2}
	got := expectAfter(before, nulled{"speed": 2, "bt": 1, "bz_gsm": 1}, 3)
	if got != (counts{Rows: 10, Matching: 0, Speed: 3, Bt: 3, BzGSM: 1, Run: 3}) {
		t.Errorf("%+v", got)
	}
}

// A NaN stored in a row reads back equal to itself, so it does not block the backup check.
func TestANaNReadsBackEqual(t *testing.T) {
	nan := float32(math.NaN())
	a := []zeroRow{row(1, &nan, f32(5), nil, f32(2), f32(0), f32(5), f32(9e4))}
	if err := sameRows([]zeroRow{a[0]}, a); err != nil {
		t.Fatal(err)
	}
}

// A raw folder that is not there is refused, not made: nothing is re-inserted without a backup
// whose every directory was already durable.
func TestABackupNeedsTheRawFolder(t *testing.T) {
	rows := []zeroRow{row(0, f32(0), f32(0), f32(0), f32(0), f32(0), f32(0), f32(0))}
	if _, err := writeBackup(filepath.Join(t.TempDir(), "absent"), "b", rows, backupMeta{}); err == nil {
		t.Fatal("wrote a backup into a folder it made")
	}
}

// A second applying run is refused while the first holds the raw folder.
func TestOneApplyingRunAtATime(t *testing.T) {
	dir := t.TempDir()
	unlock, err := lockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockDir(dir); err == nil {
		t.Fatal("a second run took the lock")
	}
	unlock()
	u2, err := lockDir(dir)
	if err != nil {
		t.Fatal("not released:", err)
	}
	u2()
}
