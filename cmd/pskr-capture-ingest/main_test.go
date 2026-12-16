package main

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A real message line as pskr-capture wrote it on 2026-09-26.
const msgLine = `{"rx":"2026-09-26T14:11:29.9Z","topic":"pskr/filter/v2/80m/FT8/EA4BPO/N8LI/IN80/FN41/281/291","payload":{"sq":73113037412,"f":3574299,"md":"FT8","rp":-10,"t":1790386200,"t_tx":1790386185,"sc":"EA4BPO","sl":"IN80ej","rc":"N8LI","rl":"FN41fl75","sa":281,"ra":291,"b":"80m"}}`

func TestMessageLine(t *testing.T) {
	r := parseLine(7, []byte(msgLine))
	if r.parseErr != "" {
		t.Fatal(r.parseErr)
	}
	if *r.sq != 73113037412 || *r.f != 3574299 || *r.rp != -10 || r.md != "FT8" || r.sc != "EA4BPO" || r.rl != "FN41fl75" ||
		*r.sa != 281 || *r.ra != 291 || r.b != "80m" || r.t.Unix() != 1790386200 || r.ttx.Unix() != 1790386185 {
		t.Errorf("fields wrong: %+v", r)
	}
	if r.bandADIF == nil || *r.bandADIF != 103 {
		t.Errorf("band_adif %v, want 103 (80m)", r.bandADIF)
	}
	if len(r.extra) != 0 || r.lineNo != 7 {
		t.Errorf("extra %v line %d", r.extra, r.lineNo)
	}
}

func TestEventLine(t *testing.T) {
	r := parseLine(1, []byte(`{"rx":"2026-09-26T14:11:29.55Z","event":"dropped","detail":"write buffer full","count":42}`))
	if r.parseErr != "" || r.event != "dropped" || *r.count != 42 || r.sq != nil {
		t.Errorf("event parsed wrong: %+v", r)
	}
}

// A field the feed adds later, and a known field arriving with a new type, are kept.
func TestNothingDropped(t *testing.T) {
	r := parseLine(1, []byte(`{"rx":"2026-09-26T14:11:29Z","topic":"x","payload":{"sq":1,"new_field":[1,2],"sa":"ITA"}}`))
	if r.parseErr != "" {
		t.Fatal(r.parseErr)
	}
	if r.extra["new_field"] != "[1,2]" || r.extra["sa"] != `"ITA"` || r.sa != nil {
		t.Errorf("extra %v sa %v, want new_field and the string sa kept in extra", r.extra, r.sa)
	}
}

func TestUnreadableLineKept(t *testing.T) {
	r := parseLine(5, []byte(`{"rx":"2026-09-26T14:1`))
	if r.parseErr == "" || r.raw == "" {
		t.Errorf("cut line not kept: %+v", r)
	}
}

// A crashed hour: gzip cut mid-stream. Every readable line is returned, truncated=true.
func TestTruncatedFile(t *testing.T) {
	var full bytes.Buffer
	zw := gzip.NewWriter(&full)
	for i := 0; i < 2000; i++ {
		zw.Write([]byte(msgLine + "\n"))
	}
	zw.Close()
	cut := full.Bytes()[:full.Len()*2/3]
	p := filepath.Join(t.TempDir(), "capture-000000.jsonl.gz.partial")
	if err := os.WriteFile(p, cut, 0o644); err != nil {
		t.Fatal(err)
	}
	rows, trunc, err := parseFile(p)
	if err != nil || !trunc {
		t.Fatalf("err %v truncated %v, want nil true", err, trunc)
	}
	if len(rows) == 0 || len(rows) >= 2000 {
		t.Fatalf("%d rows from a cut file", len(rows))
	}
	for _, r := range rows[:len(rows)-1] {
		if r.parseErr != "" {
			t.Fatalf("line %d: %s", r.lineNo, r.parseErr)
		}
	}
}

// A JSON null for a known field is the column's NULL and nothing else (OURS-1); a null for a
// field without a column is still kept, like any unknown field.
func TestNullIsNotExtra(t *testing.T) {
	r := parseLine(1, []byte(`{"rx":"2026-09-26T14:11:29Z","topic":"x","payload":{"sq":1,"rp":null,"ra":null,"sl":null,"new_field":null}}`))
	if r.parseErr != "" {
		t.Fatal(r.parseErr)
	}
	if r.rp != nil || r.ra != nil || r.sl != "" {
		t.Errorf("rp %v ra %v sl %q, want NULL, NULL, empty", r.rp, r.ra, r.sl)
	}
	if len(r.extra) != 1 || r.extra["new_field"] != "null" {
		t.Errorf("extra %v, want only new_field", r.extra)
	}
}

// A time DateTime can't hold is NULL with the value in extra, never wrapped (OURS-2: t_tx -15
// became 2106-02-07). 0 is 1970-01-01, which it can hold.
func TestTimeOutOfRangeKept(t *testing.T) {
	r := parseLine(1, []byte(`{"rx":"2026-11-20T13:34:02Z","topic":"x","payload":{"t":0,"t_tx":-15}}`))
	if r.ttx != nil || r.extra["t_tx"] != "-15" {
		t.Errorf("t_tx %v extra %v, want NULL and -15 in extra", r.ttx, r.extra)
	}
	if r.t == nil || r.t.Unix() != 0 || r.extra["t"] != "" {
		t.Errorf("t %v extra %v, want 1970-01-01 in the column", r.t, r.extra)
	}
	r = parseLine(1, []byte(`{"rx":"2026-11-20T13:34:02Z","topic":"x","payload":{"t":4294967296}}`))
	if r.t != nil || r.extra["t"] != "4294967296" {
		t.Errorf("t %v extra %v, want NULL and the value in extra", r.t, r.extra)
	}
}

func msg(sq uint64, rx time.Time) row {
	return row{sq: &sq, rx: &rx}
}

// A standby file loads only messages the table lacks; its events, lines without sq, and repeats
// within it are counted, so read = loaded + rejected.
func TestStandbySelection(t *testing.T) {
	at := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)
	rows := []row{
		{event: "connected"},
		msg(100, at), msg(101, at.Add(time.Second)), msg(102, at.Add(2*time.Second)),
		msg(101, at.Add(3*time.Second)), // a repeat within the file
		{parseErr: "bad json"},          // no sq
		msg(105, at.Add(9*time.Second)),
		{event: "stopped"},
	}
	span := spanOf(rows)
	if span.minSq != 100 || span.maxSq != 105 || span.messages != 5 || !span.lastRx.Equal(at.Add(9*time.Second)) {
		t.Fatalf("span %+v", span)
	}
	keep, rejects := selectStandby(rows, map[uint64]bool{100: true, 105: true})
	var got []uint64
	for _, k := range keep {
		got = append(got, *k.sq)
	}
	if fmt.Sprint(got) != "[101 102]" {
		t.Errorf("kept %v", got)
	}
	if rejects[rejectInCapture] != 3 || rejects[rejectEvent] != 2 || rejects[rejectNoSq] != 1 {
		t.Errorf("rejects %v", rejects)
	}
	var n uint64
	for _, v := range rejects {
		n += v
	}
	if int(n)+len(keep) != len(rows) {
		t.Errorf("read %d != loaded %d + rejected %d", len(rows), len(keep), n)
	}
}

func TestStandbyAllHeld(t *testing.T) {
	at := time.Now()
	keep, rejects := selectStandby([]row{msg(1, at), msg(2, at)}, map[uint64]bool{1: true, 2: true})
	if len(keep) != 0 || rejects[rejectInCapture] != 2 {
		t.Errorf("%v %v", keep, rejects)
	}
	if s := spanOf([]row{{event: "connected"}}); s.messages != 0 {
		t.Errorf("events make a span: %+v", s)
	}
}

// A main capture file not yet loaded holds back a standby file it could overlap (start to last
// write), whatever later rows the table has; one that can't overlap doesn't.
func TestUnloadedMainFileHoldsStandbyBack(t *testing.T) {
	if got := captureStart("2026/12/10/capture-112635.jsonl.gz.partial"); !got.Equal(time.Date(2026, 12, 10, 11, 26, 35, 0, time.UTC)) {
		t.Fatalf("start %v", got)
	}
	if !captureStart("odd-name.jsonl.gz").IsZero() {
		t.Error("an unparsed name has a start")
	}
	at := func(d, h, m int) time.Time { return time.Date(2026, 12, d, h, m, 0, 0, time.UTC) }
	f := func(start, mtime time.Time) []mainFile { return []mainFile{{rel: "x", start: start, mtime: mtime}} }
	for _, c := range []struct {
		name  string
		files []mainFile
		held  bool
	}{
		{"being written, started in the window", f(at(10, 11, 26), at(10, 12, 0)), true},
		{"started after the window", f(at(10, 11, 40), at(10, 12, 0)), false},
		{"an old crashed hour", f(at(1, 1, 0), at(1, 1, 30)), false},
		{"a long rotation running into the window", f(at(10, 8, 0), at(10, 11, 25)), true},
		{"no start", f(time.Time{}, at(10, 12, 0)), true},
		{"no mtime", f(at(1, 1, 0), time.Time{}), true},
	} {
		if _, held := unloadedOverlapping(c.files, at(10, 11, 20), at(10, 11, 28)); held != c.held {
			t.Errorf("%s: held %v", c.name, held)
		}
	}
}

// A message with no rx widens the span to its whole file (name to mtime); with neither, no span.
func TestNoRxWidensToTheFile(t *testing.T) {
	q, r := uint64(1), time.Date(2026, 12, 10, 11, 5, 0, 0, time.UTC)
	q2 := uint64(2)
	s := spanOf([]row{{sq: &q, rx: &r}, {sq: &q2}})
	if s.noRx != 1 {
		t.Fatalf("%+v", s)
	}
	end := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)
	w, ok := widenForNoRx(s, "../capture-standby/m/2026/12/10/capture-110000.jsonl.gz", end)
	if !ok || !w.firstRx.Equal(time.Date(2026, 12, 10, 11, 0, 0, 0, time.UTC)) || !w.lastRx.Equal(end) {
		t.Errorf("%v %+v", ok, w)
	}
	if _, ok := widenForNoRx(s, "../capture-standby/odd.jsonl.gz", end); ok {
		t.Error("a span with no start")
	}
	if _, ok := widenForNoRx(s, "../capture-standby/m/2026/12/10/capture-110000.jsonl.gz", time.Time{}); ok {
		t.Error("a span with no end")
	}
	if w, ok := widenForNoRx(spanOf([]row{{sq: &q, rx: &r}}), "x", end); !ok || !w.lastRx.Equal(r) {
		t.Error("widened with every rx readable")
	}
}

// A payload kept as text still gives its sq, for the choice of what to load.
func TestSqFromPayloadText(t *testing.T) {
	r := row{payloadText: `{ "sq" : 42, "f": 1 }`}
	if q, ok := sqOf(r); !ok || q != 42 {
		t.Errorf("%v %v", q, ok)
	}
	if _, ok := sqOf(row{payloadText: "not json"}); ok {
		t.Error("sq from garbage")
	}
	keep, rejects := selectStandby([]row{r}, map[uint64]bool{})
	if len(keep) != 1 || len(rejects) != 0 {
		t.Errorf("%v %v", keep, rejects)
	}
}

func TestCaptureFileNames(t *testing.T) {
	for name, want := range map[string][2]bool{
		"capture-112635.jsonl.gz":         {true, false},
		"capture-112635.jsonl.gz.partial": {false, true},
		"capture-112635.jsonl.gz.bak":     {false, false},
		"other-112635.jsonl.gz":           {false, false},
	} {
		if c, p := captureFile(name); c != want[0] || p != want[1] {
			t.Errorf("%s: %v %v", name, c, p)
		}
	}
}

func TestLoadLockIsExclusive(t *testing.T) {
	table := fmt.Sprintf("test_%d.lock_check", os.Getpid())
	unlock, err := lockLoad(table)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove("/tmp/pskr-capture-ingest-" + table + ".lock")
	if _, err := lockLoad(table); err == nil {
		t.Error("a second run took the lock")
	}
	unlock()
	again, err := lockLoad(table)
	if err != nil {
		t.Fatalf("not released: %v", err)
	}
	again()
}

// The lock in /tmp works across accounts: a lock file made by one account (a hand run) is taken
// by another (the service) under fs.protected_regular, which refuses O_CREAT on another user's
// file in a sticky folder. Needs two accounts, so it runs only when asked:
//
//	PSKR_LOCK_TABLE=x.y PSKR_LOCK_ROLE=make  ./test -test.run LoadLockAcrossAccounts   # account A
//	PSKR_LOCK_TABLE=x.y PSKR_LOCK_ROLE=take  ./test -test.run LoadLockAcrossAccounts   # account B
//
// "make" creates the lock and holds it for PSKR_LOCK_HOLD (default 5s); "take", started while it is
// held, must be refused, then must get it once released.
func TestLoadLockAcrossAccounts(t *testing.T) {
	table, role := os.Getenv("PSKR_LOCK_TABLE"), os.Getenv("PSKR_LOCK_ROLE")
	if table == "" {
		t.Skip("PSKR_LOCK_TABLE not set: run by hand with two accounts")
	}
	switch role {
	case "make":
		hold, err := time.ParseDuration(os.Getenv("PSKR_LOCK_HOLD"))
		if err != nil {
			hold = 5 * time.Second
		}
		unlock, err := lockLoad(table)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(hold)
		unlock()
	case "take":
		if _, err := lockLoad(table); err == nil {
			t.Fatal("took a lock another account holds")
		} else {
			t.Logf("held elsewhere, refused: %v", err)
		}
		deadline := time.Now().Add(time.Minute)
		for {
			unlock, err := lockLoad(table)
			if err == nil {
				unlock()
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("never got the lock: %v", err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	default:
		t.Fatalf("PSKR_LOCK_ROLE=%q: make or take", role)
	}
}

// Only the key "sq" exactly, as ClickHouse reads it.
func TestSqKeyIsExact(t *testing.T) {
	if _, ok := sqOf(row{payloadText: `{ "SQ": 5 }`}); ok {
		t.Error("read SQ as sq")
	}
	if _, ok := sqOf(row{payloadText: `{ "sq": "5" }`}); ok {
		t.Error("read a string as sq")
	}
	if _, ok := sqOf(row{payloadText: `{ "sq": null }`}); ok {
		t.Error("read null as sq")
	}
	if q, ok := sqOf(row{payloadText: `{ "sq": 0 }`}); !ok || q != 0 {
		t.Error("sq 0 not read")
	}
}
