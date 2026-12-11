package wdlayout

import "testing"

// A file named for one day whose rows are timed in the next: Days gives the rows' day, not the name's.
func TestDays(t *testing.T) {
	days, err := Days("testdata/spots-timed-next-day.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if len(days) != 1 || !days["2023-10-01"] {
		t.Fatalf("days = %v, want only 2023-10-01", days)
	}
	if _, err := Days("wdlayout.go"); err == nil {
		t.Fatal("a file that is not Parquet gave days")
	}
}
