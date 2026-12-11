package main

import (
	"context"
	"os"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/chparam"

	"reflect"
	"strings"
	"testing"
)

// Every change the parser makes to a value is named in patches; a line read as-is has none.
func TestPatchesNameEveryChange(t *testing.T) {
	cases := []struct {
		line    string
		patches []string
		check   func(q *QSO) string
	}{
		{"QSO: 14025 CW 2024-11-23 1257 K1ABC 599 05 DL1XYZ 599 14", nil, nil},
		{"QSO: 14025 cw 2024-11-23 1257 k1abc 599 05 DL1XYZ 599 14", []string{"mode-upcased", "call-upcased"}, func(q *QSO) string {
			if q.Mode != "CW" || q.Call1 != "K1ABC" {
				return q.Mode + " " + q.Call1
			}
			return ""
		}},
		{"QSO: 14025 CW 2024-11-23 1257Z K1ABC 599 05 DL1XYZ 599 14", []string{"time-z-dropped"}, nil},
		{"QSO: 14025 CW 2024-11-23 125730 K1ABC 599 05 DL1XYZ 599 14", []string{"time-seconds-dropped"}, nil},
		{"QSO: 14025 CW 2024-11-23 18105 K1ABC 599 05 DL1XYZ 599 14", []string{"time-digits-cut"}, func(q *QSO) string {
			if q.Timestamp.Format("1504") != "1810" {
				return q.Timestamp.Format("1504")
			}
			return ""
		}},
		{"QSO: 14025 CW 2024-11-23 7 K1ABC 599 05 DL1XYZ 599 14", []string{"time-zero-padded"}, nil},
		{"QSO: 14025 CW 11/23/2024 1257 K1ABC 599 05 DL1XYZ 599 14", []string{"date-us-format"}, nil},
		{"QSO: 1868.79 CW 2024-11-23 1257 K1ABC 599 05 DL1XYZ 599 14", []string{"frequency-fraction-dropped"}, func(q *QSO) string {
			if q.Frequency != 1868 {
				return "frequency"
			}
			return ""
		}},
		{"QSO: 14025 CW 2024-11-23 1257 *** 599 05 DL1XYZ 599 14", []string{"call-from-header"}, nil},
		{"QSO: 14025 CW 2024-11-23 1257 K1ABC 599 05 7Q1 599 14", []string{"their-call-positional"}, nil},
		// Bytes that aren't valid UTF-8 are kept as sent, not replaced with U+FFFD.
		{"QSO: 14025 CW 2024-11-23 1257 K1ABC 599 05 DL1X\xffZ 599 14", []string{"their-call-positional"}, func(q *QSO) string {
			if q.Call2 != "DL1X\xffZ" {
				return "call_2 changed: " + q.Call2
			}
			return ""
		}},
	}
	for _, c := range cases {
		q, err := parseQSOLine(strings.Fields(c.line), "W1HDR", "CQ-WW-CW")
		if err != nil {
			t.Errorf("%q: %v", c.line, err)
			continue
		}
		if !reflect.DeepEqual(q.Patches, c.patches) && !(len(q.Patches) == 0 && len(c.patches) == 0) {
			t.Errorf("%q: patches %v, want %v", c.line, q.Patches, c.patches)
		}
		if c.check != nil {
			if msg := c.check(q); msg != "" {
				t.Errorf("%q: %s", c.line, msg)
			}
		}
	}
}

// A frequency UInt32 kHz can't hold is refused (a parse-failed row), never wrapped.
func TestFrequencyOutOfRangeRefused(t *testing.T) {
	for _, f := range []string{"-7000", "4294967296", "NaN", "Inf"} {
		if _, err := parseQSOLine(strings.Fields("QSO: "+f+" CW 2024-11-23 1257 K1ABC 599 05 DL1XYZ 599 14"), "", "CQ-WW-CW"); err == nil {
			t.Errorf("%s: accepted", f)
		} else if rejectReason(err) != "bad frequency" {
			t.Errorf("%s: reason %q", f, rejectReason(err))
		}
	}
}

// The duplicate check sends a file name from a public archive as a query parameter. These are the
// exact encodings the server was shown to read back unchanged (a quote, a backslash, a newline, a
// tab, and a backslash before a newline, which one layer of escaping reads wrongly).
func TestStringParamEscaping(t *testing.T) {
	for in, want := range map[string]string{
		"cq-ww/2005cw/k1abc.log": `'cq-ww/2005cw/k1abc.log'`,
		"o'brien.log":            `'o\'brien.log'`,
		`back\slash.log`:         `'back\\\\slash.log'`,
		"new\nline.log":          `'new\\nline.log'`,
		"tab\there.log":          `'tab\\there.log'`,
		"all'\\\n.log":           `'all\'\\\\\\n.log'`,
	} {
		if got := chparam.String("p", in).Value; got != want {
			t.Errorf("chparam.String(%q) = %s, want %s", in, got, want)
		}
	}
}

// The same names, round-tripped through a server. It runs only against a test server named in
// CONTEST_INGEST_TEST_CH (host:port), and reads no table: SELECT of the parameter alone.
func TestStringParamRoundTrip(t *testing.T) {
	addr := os.Getenv("CONTEST_INGEST_TEST_CH")
	if addr == "" {
		t.Skip("CONTEST_INGEST_TEST_CH not set")
	}
	c, err := ch.Dial(context.Background(), ch.Options{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, v := range []string{"o'brien.log", `back\slash.log`, "new\nline.log", "tab\there.log", "all'\\\n.log", "nul\x00cr\rff\fbs\b.log"} {
		var out proto.ColStr
		if err := c.Do(context.Background(), ch.Query{
			Body:       "SELECT {p:String} AS v",
			Parameters: []proto.Parameter{chparam.String("p", v)},
			Result:     proto.Results{{Name: "v", Data: &out}},
		}); err != nil {
			t.Errorf("%q: %v", v, err)
			continue
		}
		if out.Rows() != 1 || out.Row(0) != v {
			t.Errorf("%q came back as %q", v, out.Row(0))
		}
	}
}

// One log_metadata row per log: a log with no QSO line is still a log, wherever it is in the
// file, and its headers don't leak into the next. The 2020 layout (END-OF-LOG before the QSOs)
// stays one log.
func TestSectionsOnePerLog(t *testing.T) {
	q := func(call string) string { return "QSO: 14000 CW 2020-07-11 1200 K1ABC 599 5 " + call + " 599 5\n" }
	for name, c := range map[string]struct {
		body  string
		calls []string
		qsos  []uint32
	}{
		"zero-QSO first":   {"START-OF-LOG: 3.0\nCALLSIGN: K1AAA\nCREATED-BY: A\nEND-OF-LOG:\nSTART-OF-LOG: 3.0\nCALLSIGN: K1BBB\n" + q("W1X") + "END-OF-LOG:\n", []string{"K1AAA", "K1BBB"}, []uint32{0, 1}},
		"zero-QSO middle":  {"START-OF-LOG: 3.0\nCALLSIGN: K1AAA\n" + q("W1X") + "END-OF-LOG:\nSTART-OF-LOG: 3.0\nCALLSIGN: K1BBB\nEND-OF-LOG:\nSTART-OF-LOG: 3.0\nCALLSIGN: K1CCC\n" + q("W1Y") + q("W1Z"), []string{"K1AAA", "K1BBB", "K1CCC"}, []uint32{1, 0, 2}},
		"zero-QSO last":    {"START-OF-LOG: 3.0\nCALLSIGN: K1AAA\n" + q("W1X") + "END-OF-LOG:\nSTART-OF-LOG: 3.0\nCALLSIGN: K1BBB\nEND-OF-LOG:\n", []string{"K1AAA", "K1BBB"}, []uint32{1, 0}},
		"2020 layout":      {"START-OF-LOG: 3.0\nCALLSIGN: K1AAA\nEND-OF-LOG:\n" + q("W1X") + q("W1Y"), []string{"K1AAA"}, []uint32{2}},
		"header restarted": {"START-OF-LOG: 3.0\nCALLSIGN: K1AAA\nSTART-OF-LOG: 3.0\nCALLSIGN: K1AAA\nCREATED-BY: A\n" + q("W1X") + "END-OF-LOG:\n", []string{"K1AAA"}, []uint32{1}},
		"trailing restart": {"START-OF-LOG: 3.0\nCALLSIGN: K1AAA\n" + q("W1X") + "START-OF-LOG: 3.0\nCALLSIGN: K1AAA\n", []string{"K1AAA"}, []uint32{1}},
		"header only":      {"START-OF-LOG: 3.0\nCALLSIGN: K1AAA\nEND-OF-LOG:\n", []string{"K1AAA"}, []uint32{0}},
	} {
		secs, _, _, err := parseFile(writeTemp(t, c.body), "", "IARU-HF")
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var calls []string
		var qsos []uint32
		for _, s := range secs {
			calls = append(calls, s.Callsign)
			qsos = append(qsos, s.Meta.QSOCount)
		}
		if !reflect.DeepEqual(calls, c.calls) || !reflect.DeepEqual(qsos, c.qsos) {
			t.Errorf("%s: logs %v with QSOs %v, want %v %v", name, calls, qsos, c.calls, c.qsos)
		}
		if name == "zero-QSO first" && secs[1].Meta.CreatedBy != "" {
			t.Errorf("%s: the first log's CREATED-BY leaked into the second", name)
		}
	}
}

// A header value is read from the line as written: 0xA0 inside a UTF-8 character (à is C3 A0)
// is not a non-breaking space, so replacing it would corrupt the value.
func TestHeaderValueAsWritten(t *testing.T) {
	secs, _, _, err := parseFile(writeTemp(t, "CALLSIGN: K1AAA\nCREATED-BY: Logger à 1.0\nCLAIMED-SCORE: -1\n"), "", "IARU-HF")
	if err != nil || len(secs) != 1 {
		t.Fatalf("%v %d", err, len(secs))
	}
	if got := secs[0].Meta.CreatedBy; got != "Logger à 1.0" {
		t.Errorf("CREATED-BY = %q", got)
	}
	if s := secs[0].Meta.ClaimedScore; s == nil || *s != -1 {
		t.Errorf("CLAIMED-SCORE -1 read as %v", s)
	}
}

// HHMMSS drops valid seconds and says so; anything else in those two places is a guess.
func TestSecondsTagOnlyForSeconds(t *testing.T) {
	for line, tag := range map[string]string{
		"QSO: 14000 CW 2020-07-11 125730 K1ABC 599 5 W1X 599 5": "time-seconds-dropped",
		"QSO: 14000 CW 2020-07-11 125799 K1ABC 599 5 W1X 599 5": "time-digits-cut",
	} {
		_, qsos, _, err := parseFile(writeTemp(t, "CALLSIGN: K1ABC\n"+line+"\n"), "", "IARU-HF")
		if err != nil || len(qsos) != 1 {
			t.Fatalf("%q: %v", line, err)
		}
		found := false
		for _, p := range qsos[0].Patches {
			found = found || p == tag
		}
		if !found {
			t.Errorf("%q: patches %v, want %s", line, qsos[0].Patches, tag)
		}
	}
}
