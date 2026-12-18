package wdlayout

import "testing"

// The same spots in a file whose columns come in another order and whose azimuth is Float32, not
// Int16 (WsprDaemon has served both), are the same rows; a value that differs is a missing row.
func TestMissingRowsComparesWhatTheValuesHold(t *testing.T) {
	a, b := "testdata/rows-int16.parquet", "testdata/rows-float32-reordered.parquet"
	for _, c := range []struct{ old, new string }{{a, b}, {b, a}, {a, a}} {
		if m, err := MissingRows(c.old, c.new, "ingested_at"); err != nil || m != 0 {
			t.Errorf("%s in %s: %d missing, %v", c.old, c.new, m, err)
		}
	}
	// 25 rows of 123.5, none of which a whole-number azimuth holds.
	if m, err := MissingRows("testdata/rows-float32-half.parquet", a, "ingested_at"); err != nil || m != 25 {
		t.Errorf("a different azimuth: %d missing, %v; want 25", m, err)
	}
	if _, err := MissingRows(a, b, "no_such_column"); err == nil {
		t.Error("a skipped column the file lacks was accepted")
	}
}
