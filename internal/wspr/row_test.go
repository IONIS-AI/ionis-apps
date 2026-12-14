package wspr

import (
	"testing"
	"time"
)

func archive(t *testing.T, line string) (Row, string) {
	t.Helper()
	s, reason := ArchiveSource(SplitArchiveLine(line))
	if reason != "" {
		return Row{}, reason
	}
	return Convert(s)
}

func TestEscapedCommaLinesFromTheArchive(t *testing.T) {
	for line, want := range map[string]string{
		`38447903,1288372920,GM3RXU\,,IO86qg,-3,3.594053,PA3EGO,JO22mb,37,0,683,316,3,2.0_r1714,0`:    "GM3RXU,",
		`339290536,1446825240,WD2XSH/20,CN83,-10,0.475686,WH2XGP\,81,DN07,40,0,543,216,0,4.0 r4171,0`: "WD2XSH/20",
	} {
		r, reason := archive(t, line)
		if reason != "" {
			t.Fatalf("%s: rejected: %s", line, reason)
		}
		if r.Reporter != want {
			t.Errorf("reporter = %q, want %q", r.Reporter, want)
		}
	}
	r, _ := archive(t, `339290536,1446825240,WD2XSH/20,CN83,-10,0.475686,WH2XGP\,81,DN07,40,0,543,216,0,4.0 r4171,0`)
	if r.Callsign != "WH2XGP,81" || r.Grid != "DN07" || r.FrequencyHz != 475686 || r.Version != "4.0 r4171" {
		t.Errorf("columns shifted: %+v", r)
	}
}

func TestABackslashThatIsNotAnEscape(t *testing.T) {
	r, reason := archive(t, `11054543855,1761793680,VA3ROM\,EN58jk,-12,7.040083,K7CMI,DN57,27,0,1477,79,7,web-888,1`)
	if reason != "" || r.Reporter != `VA3ROM\` || r.ReporterGrid != "EN58jk" || r.Version != "web-888" {
		t.Errorf("%q %+v", reason, r)
	}
}

func TestArchiveRowKeepsTheSourceValues(t *testing.T) {
	r, reason := archive(t, "337246515,1446336000,4Z4TI,KM71jg,-18,10.140192,4Z4TJ,KM71jf,23,0,5,0,10,WD_3.3.2-2,-1")
	if reason != "" {
		t.Fatal(reason)
	}
	if r.FrequencyHz != 10_140_192 {
		t.Errorf("frequency = %d Hz, want 10140192", r.FrequencyHz)
	}
	if r.Code != -1 {
		t.Errorf("code = %d, want -1", r.Code)
	}
	if r.Version != "WD_3.3.2-2" {
		t.Errorf("version = %q, cut", r.Version)
	}
	if r.SNR != -18 || r.Power != 23 || r.Distance != 5 || r.ID != 337246515 {
		t.Errorf("row = %+v", r)
	}
	if !r.Timestamp.Equal(time.Unix(1446336000, 0)) || r.Band == 0 {
		t.Errorf("timestamp %v band %d", r.Timestamp, r.Band)
	}
}

func TestFrequencyToHz(t *testing.T) {
	for _, c := range []struct {
		v      string
		mhz    bool
		want   uint64
		reason string
	}{
		{"14.097120", true, 14_097_120, ""},
		{"0.475686", true, 475_686, ""},
		{"0.137", true, 137_000, ""},
		{"14", true, 14_000_000, ""},
		{".5", true, 500_000, ""},
		{"14.0971201", true, 0, "frequency finer than the unit"},
		{"14.09712000", true, 14_097_120, ""},
		{"-1.7", true, 0, "frequency negative"},
		{"", true, 0, "frequency empty"},
		{"abc", true, 0, "frequency invalid"},
		{"1838000", false, 1_838_000, ""},
		{"1838000.5", false, 0, "frequency finer than the unit"},
		{"-1838000", false, 0, "frequency negative"}, // wspr.live sends Hz: the same reject, never a wrap
	} {
		got, reason := hz(c.v, c.mhz)
		if got != c.want || reason != c.reason {
			t.Errorf("hz(%q, %v) = %d %q, want %d %q", c.v, c.mhz, got, reason, c.want, c.reason)
		}
	}
}

func TestRejectsWhatTheTypeCannotHold(t *testing.T) {
	base := "1,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1"
	for line, want := range map[string]string{
		"1,1446336000,K1ABC,FN42,-200,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1":             "snr out of range",
		"1,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,-5,10,20,v,1":             "distance negative",
		"1,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,-10,20,v,1":             "azimuth negative",
		"1,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,,0,5,10,20,v,1":                "power empty",
		"1,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,300":            "code out of range",
		"1,1446336000,K1ABCDEFGHIJKLMNOP,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1": "reporter too long",
		"1,1446336000,K1ABC,FN42,-18,-1.700000,K2XYZ,FN31,23,0,5,10,20,v,1":              "frequency negative",
		"0,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1":              "id invalid",
		"1,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v":                "not 15 columns",
		"1,1446336000,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1,extra":        "not 15 columns",
		"1,x,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1":                       "timestamp invalid",
		"1,-5,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1":                      "timestamp out of range",
		"1,4294967296,K1ABC,FN42,-18,14.097120,K2XYZ,FN31,23,0,5,10,20,v,1":              "timestamp out of range",
	} {
		if _, reason := archive(t, line); reason != want {
			t.Errorf("%s: reason %q, want %q", line, reason, want)
		}
	}
	if _, reason := archive(t, base); reason != "" {
		t.Errorf("base line rejected: %s", reason)
	}
}

func TestLiveRow(t *testing.T) {
	ts, ok := LiveTime("2026-12-09 00:00:00")
	if !ok {
		t.Fatal("time")
	}
	r, reason := Convert(Source{ID: "13830575311", Time: ts, Reporter: "K5JKLM", ReporterGrid: "IO87jp",
		SNR: "-21", Frequency: "1838000", Callsign: "K4GHI", Grid: "IO92sa", Power: "30", Drift: "0",
		Distance: "650", Azimuth: "345", Version: "DXFabric 0", Code: "-1"})
	if reason != "" || r.FrequencyHz != 1_838_000 || r.Code != -1 || r.Version != "DXFabric 0" {
		t.Errorf("%q %+v", reason, r)
	}
}
