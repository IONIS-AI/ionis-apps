package watermark

import "testing"

func TestBalanced(t *testing.T) {
	if !(Load{RowsRead: 10, RowsLoaded: 7, Rejects: map[string]uint64{"a": 2, "b": 1}}).Balanced() {
		t.Error("10 = 7 + 3 should balance")
	}
	if (Load{RowsRead: 10, RowsLoaded: 7, Rejects: map[string]uint64{"a": 2}}).Balanced() {
		t.Error("10 != 7 + 2 must not balance")
	}
	if !(Load{RowsRead: 5, RowsLoaded: 5}).Balanced() {
		t.Error("no rejects")
	}
}
