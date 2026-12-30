package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"

	"github.com/IONIS-AI/ionis-apps/internal/wspr"
)

const goodLine = `{"id":13800000000,"t":"2026-12-05 00:08:00","rx_sign":"K1ABC","rx_loc":"FM08rd","snr":-13,"frequency":7040050,"tx_sign":"K2XYZ","tx_loc":"DN70mq","power":30,"drift":0,"distance":2278,"azimuth":88,"version":"WD_3.3.2-2","code":-1}`

func TestALineIsStoredInHzWithASignedCodeAndTheWholeVersion(t *testing.T) {
	p, err := parse(strings.NewReader(goodLine+"\n"), "2026-12-05")
	if err != nil || len(p.rows) != 1 || p.rejected() != 0 {
		t.Fatalf("rows %d rejected %d err %v", len(p.rows), p.rejected(), err)
	}
	r := p.rows[0]
	if r.FrequencyHz != 7_040_050 || r.Code != -1 || r.Version != "WD_3.3.2-2" || r.Band != 105 || r.Distance != 2278 {
		t.Errorf("row %+v", r)
	}
}

func TestBadLinesAreCountedNotLoaded(t *testing.T) {
	neg := strings.Replace(goodLine, `"frequency":7040050`, `"frequency":-4`, 1)
	in := strings.Join([]string{goodLine, "not json", neg, ""}, "\n")
	p, err := parse(strings.NewReader(in), "2026-12-05")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.rows) != 1 || p.lines != 3 || p.rejects["json invalid"] != 1 || p.rejects["frequency negative"] != 1 {
		t.Errorf("rows %d lines %d rejects %v", len(p.rows), p.lines, p.rejects)
	}
}

func TestAServerErrorRefusesTheFile(t *testing.T) {
	in := goodLine + "\nCode: 159. DB::Exception: Timeout exceeded\n"
	if _, err := parse(strings.NewReader(in), "2026-12-05"); !errors.Is(err, wspr.ErrServerError) {
		t.Errorf("err %v", err)
	}
}

func TestASpotOfAnotherDayRefusesTheFile(t *testing.T) {
	if _, err := parse(strings.NewReader(goodLine), "2026-12-06"); err == nil || !strings.Contains(err.Error(), "wrong name") {
		t.Errorf("err %v", err)
	}
}

func TestTheInsertKeepsOneCopyByTheReloadsRule(t *testing.T) {
	q := insertSQL("scratch.bronze")
	for _, want := range []string{
		"INSERT INTO scratch.bronze (id, timestamp, reporter, reporter_grid, snr, frequency, frequency_precision,",
		"band, mode, version, code, column_count, source)",
		"frequency, 'Hz',", "'WSPR', version, code, 15, 'wspr.live daily'",
		"FROM " + copiesTable, "ORDER BY id, " + wspr.CopyOrder, "LIMIT 1 BY id",
	} {
		if !strings.Contains(q, want) {
			t.Errorf("insert lacks %q:\n%s", want, q)
		}
	}
	// The insert names every column of the shape, in its order.
	at := 0
	for _, c := range wspr.BronzeColumns {
		j := strings.Index(q[at:], c.Name)
		if j < 0 {
			t.Fatalf("column %s is not next in the insert", c.Name)
		}
		at += j + len(c.Name)
	}
}

func TestTheCopiesTableIsTypedAsTheReloadsStaging(t *testing.T) {
	// wspr.RowHash must hash the same values the same way in both programs.
	for _, want := range []string{"version String", "code Int8", "reporter FixedString(16)", "frequency UInt64", "band Int32"} {
		if !strings.Contains(copiesDDL, want) {
			t.Errorf("copies table lacks %q", want)
		}
	}
}

func TestSkipFilesNameACopyBySize(t *testing.T) {
	m, err := parseSkips(" 2026/08/25.jsonl.gz=123, 2026/12/10.jsonl.gz=456 ,")
	if err != nil || m["2026/08/25.jsonl.gz"] != 123 || m["2026/12/10.jsonl.gz"] != 456 || len(m) != 2 {
		t.Errorf("%v %v", m, err)
	}
	for _, bad := range []string{"2026-08-25", "2026/08/25.jsonl.gz", "2026/08/25.jsonl.gz=0", "2026/02/30.jsonl.gz=5", "x/y.jsonl.gz=5", "2026/08/25.txt=5"} {
		if _, err := parseSkips(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestAFileWithNoValidSpotHasNoRows(t *testing.T) {
	neg := strings.Replace(goodLine, `"frequency":7040050`, `"frequency":-4`, 1)
	p, err := parse(strings.NewReader(neg+"\nnot json\n"), "2026-12-05")
	if err != nil || len(p.rows) != 0 || p.rejected() != 2 {
		t.Errorf("rows %d rejected %d err %v", len(p.rows), p.rejected(), err)
	}
}

func TestTheLoadRecordAddsUp(t *testing.T) {
	neg := strings.Replace(goodLine, `"frequency":7040050`, `"frequency":-4`, 1)
	second := strings.Replace(goodLine, `"distance":2278`, `"distance":0`, 1)
	other := strings.Replace(goodLine, `13800000000`, `13800000001`, 1)
	p, err := parse(strings.NewReader(strings.Join([]string{goodLine, second, other, neg, "not json"}, "\n")), "2026-12-05")
	if err != nil {
		t.Fatal(err)
	}
	// other is held already; goodLine and second are two copies of one new id.
	l := loadRecord("2026/12/05.jsonl.gz", 99, p, 1, 2, 1, 7)
	if !l.Balanced() || l.RowsRead != 5 || l.RowsLoaded != 1 || l.Rejects[reasonHeld] != 1 || l.Rejects[reasonCopy] != 1 || l.Rejects["frequency negative"] != 1 || l.Rejects["json invalid"] != 1 {
		t.Errorf("%+v", l)
	}
}

// The earlier copies wspr-live-download keeps in history/ are never loaded: the folder is
// skipped, and a kept copy's .kept suffix keeps it off *.jsonl.gz even where history/ is not.
func TestKeptCopiesAreNotLoaded(t *testing.T) {
	root := t.TempDir()
	for _, p := range []string{
		"2026/12/10.jsonl.gz",
		"history/2026/12/10.20261212T200300Z.jsonl.gz.kept",
		"history/2026/12/10.20261212T200300Z.jsonl.gz.meta.json",
		"history/2026/12/11.jsonl.gz", // even a name the loader would read
		"2026/12/09.20261211T200300Z.jsonl.gz.kept",
	} {
		full := filepath.Join(root, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := discoverFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(root, "2026/12/10.jsonl.gz"); len(got) != 1 || got[0] != want {
		t.Errorf("found %v, want only %s", got, want)
	}
}

// ClickHouse 26.12 refuses a compressed block over 256 MiB uncompressed; ch-go sends each insert as
// one block. On 2026-12-30 a 5.4-million-spot day went as one insert and was refused.
func TestNoBatchIsTooLargeForClickHouse(t *testing.T) {
	const limit = 256 << 20
	row := wspr.Row{Timestamp: time.Unix(0, 0), Version: strings.Repeat("v", 64)} // far longer than a real version
	rows := make([]wspr.Row, batchRows)
	for i := range rows {
		rows[i] = row
	}
	err := sendCopies(rows, batchRows, func(in proto.Input) error {
		var b proto.Buffer
		for _, c := range in {
			c.Data.EncodeColumn(&b)
		}
		if len(b.Buf) > limit/2 {
			t.Errorf("a batch is %d bytes; keep it under half of ClickHouse's %d", len(b.Buf), limit)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestEveryRowIsSentOnceInOrder(t *testing.T) {
	for _, n := range []int{0, 1, 9, 10, 11, 20, 25} {
		rows := make([]wspr.Row, n)
		for i := range rows {
			rows[i] = wspr.Row{ID: uint64(i), Timestamp: time.Unix(0, 0)}
		}
		var got []uint64
		if err := sendCopies(rows, 10, func(in proto.Input) error {
			id := *in[0].Data.(*proto.ColUInt64)
			if len(id) == 0 || len(id) > 10 {
				t.Errorf("%d rows: a batch of %d", n, len(id))
			}
			got = append(got, id...)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != n {
			t.Fatalf("%d rows: %d sent", n, len(got))
		}
		for i, id := range got {
			if id != uint64(i) {
				t.Fatalf("%d rows: row %d sent as %d", n, i, id)
			}
		}
	}
}

func TestAFailedBatchStopsTheRest(t *testing.T) {
	sent := 0
	err := sendCopies(make([]wspr.Row, 30), 10, func(proto.Input) error {
		if sent++; sent == 2 {
			return errors.New("refused")
		}
		return nil
	})
	if err == nil || sent != 2 {
		t.Errorf("err=%v after %d batches, want the second one's error", err, sent)
	}
}
