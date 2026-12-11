package units

import "testing"

func TestScaled(t *testing.T) {
	for _, c := range []struct {
		v      string
		places int
		want   uint64
		reason string
	}{
		{"7032.9", 3, 7_032_900, ""},
		{"7032", 3, 7_032_000, ""},
		{"14.097120", 6, 14_097_120, ""},
		{".5", 6, 500_000, ""},
		{"14.09712000", 6, 14_097_120, ""},
		{"14.0971201", 6, 0, "f finer than the unit"},
		{"1838000", 0, 1_838_000, ""},
		{"1838000.5", 0, 0, "f finer than the unit"},
		{"-1.7", 6, 0, "f negative"},
		{"", 6, 0, "f empty"},
		{"abc", 6, 0, "f invalid"},
		{"+5", 3, 0, "f invalid"},
		{"7.0329e+3", 3, 7_032_900, ""},
		{"0x10", 3, 0, "f invalid"},
		{"1/2", 3, 0, "f invalid"},
		{".", 3, 0, "f invalid"},
		{"1e3", 3, 1_000_000, ""},
		{"8.1e-05", 6, 81, ""},
		{"8.1e-07", 6, 0, "f finer than the unit"},
		{"1e30", 0, 0, "f invalid"},
		{"7.0.1", 3, 0, "f invalid"},
	} {
		got, reason := Scaled(c.v, c.places, "f")
		if got != c.want || reason != c.reason {
			t.Errorf("Scaled(%q, %d) = %d %q, want %d %q", c.v, c.places, got, reason, c.want, c.reason)
		}
	}
}
