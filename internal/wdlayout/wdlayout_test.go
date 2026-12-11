package wdlayout

import (
	"errors"
	"testing"
)

// A file named for one day whose rows are timed in the next: Days gives the rows' day, not the name's.
func TestDays(t *testing.T) {
	days, n, err := Days("testdata/spots-timed-next-day.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Fatalf("read %d times, the file has 5 rows", n)
	}
	if len(days) != 1 || !days["2023-10-01"] {
		t.Fatalf("days = %v, want only 2023-10-01", days)
	}
	if _, _, err := Days("wdlayout.go"); err == nil {
		t.Fatal("a file that is not Parquet gave days")
	}
}

// WsprDaemon's own files pass; a layout that wants another type, or no nulls where the file allows them, fails.
func TestCheckTypes(t *testing.T) {
	if err := CheckTypes("testdata/spots-timed-next-day.parquet", Spots); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string][]Col{
		"type":       {{"rx_lat", "Float64"}},
		"nullable":   {{"version", "String"}},
		"width":      {{"snr", "Int32"}},
		"sign":       {{"blocksize", "Int16"}},
		"plain wide": {{"distance", "Int16"}},
		"no alt":     {{"rx_lat", "Int32"}},
		"alt width":  {{"band", "Float32"}},
		"not a time": {{"band", "DateTime64(3, 'UTC')"}},
	} {
		if err := CheckTypes("testdata/spots-timed-next-day.parquet", want); err == nil {
			t.Errorf("%s: a different column passed", name)
		}
	}
}

// Whole seconds pass; a timestamp with milliseconds is ErrLayout.
func TestWholeSeconds(t *testing.T) {
	if err := WholeSeconds("testdata/spots-timed-next-day.parquet", 5, "time", "ingested_at"); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"testdata/millis.parquet", "testdata/before1970.parquet"} {
		if err := WholeSeconds(f, 1, "time"); !errors.Is(err, ErrLayout) {
			t.Fatalf("%s: err = %v", f, err)
		}
	}
	if err := WholeSeconds("testdata/spots-timed-next-day.parquet", 6, "ingested_at"); err == nil || errors.Is(err, ErrLayout) {
		t.Fatalf("a short column: err = %v", err)
	}
}
