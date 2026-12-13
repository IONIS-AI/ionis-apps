package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/IONIS-AI/ionis-apps/internal/units"
	"github.com/klauspost/compress/gzip"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/IONIS-AI/ionis-apps/internal/wspr"
)

// item is one line or row of an input, before the shared converter. reason is set when the line
// cannot even be read as a spot; the converter decides everything else.
type item struct {
	src    wspr.Source
	reason string
	where  string // id, or line number, for the reject example
	// An export row: bronze held its frequency in whole MHz (OURS-1), so the row is stored with
	// frequency_precision 'MHz' and keeps bronze's band code, never one computed from whole MHz.
	wholeMHz bool
	band     int32
}

type emit func(item) error

// openGzip opens a planned input. The open file is checked against the plan before a byte is
// read: a file renamed over the path later is a different file, and this one stays what was
// planned while it is read.
func openGzip(in input) (io.ReadCloser, *os.File, error) {
	f, err := os.Open(in.Path)
	if err != nil {
		return nil, nil, err
	}
	fi, err := f.Stat()
	if err == nil {
		err = same(in, fi)
	}
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	z, err := gzip.NewReader(bufio.NewReaderSize(f, 1<<20))
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	return z, f, nil
}

func lines(r io.Reader, each func(n int, line string) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<20)
	n := 0
	for sc.Scan() {
		n++
		line := strings.TrimSuffix(sc.Text(), "\r")
		if line == "" {
			continue // a blank line is not a spot; the archive ends with none, wspr.live with one
		}
		if err := each(n, line); err != nil {
			return err
		}
	}
	return sc.Err()
}

// readArchive reads one WSPRnet monthly CSV.
// readArchive reads a WSPRnet monthly archive. month, when given, is the UTC month its name says
// it holds: a spot of another month means the file is under the wrong name, and it is refused
// (the archives keep to their month: 2012-06, 2025-01 and 2026-04 checked, every row).
func readArchive(r io.Reader, month string, out emit) error {
	return lines(r, func(n int, line string) error {
		s, reason := wspr.ArchiveSource(wspr.SplitArchiveLine(line))
		where := s.ID
		if where == "" {
			where = "line " + strconv.Itoa(n)
		}
		if month != "" && reason == "" && storable(s.Time) {
			if got := s.Time.UTC().Format("2006-01"); got != month {
				return fmt.Errorf("line %d is a spot of %s, in the archive of %s; the file is under the wrong name", n, got, month)
			}
		}
		return out(item{src: s, reason: reason, where: where})
	})
}

// liveRow is one line of a wspr.live day file. Numbers are kept as their text, so the converter sees
// exactly what was sent.
type liveRow struct {
	ID       json.Number `json:"id"`
	T        string      `json:"t"`
	RxSign   string      `json:"rx_sign"`
	RxLoc    string      `json:"rx_loc"`
	SNR      json.Number `json:"snr"`
	Freq     json.Number `json:"frequency"`
	TxSign   string      `json:"tx_sign"`
	TxLoc    string      `json:"tx_loc"`
	Power    json.Number `json:"power"`
	Drift    json.Number `json:"drift"`
	Distance json.Number `json:"distance"`
	Azimuth  json.Number `json:"azimuth"`
	Version  string      `json:"version"`
	Code     json.Number `json:"code"`
}

// readLive reads one wspr.live day file (JSON lines, frequency in Hz).
// readLive reads a wspr.live day file. day, when given, is the UTC day its name says it holds:
// a spot of another day means the file is under the wrong name, and it is refused, since a
// day file stands in for that day's other copies.
func readLive(r io.Reader, day string, out emit) error {
	return lines(r, func(n int, line string) error {
		var v liveRow
		where := "line " + strconv.Itoa(n)
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			// wspr.live's server writes its error into a body it has already started with a 200
			// (spec OURS-11): the day is cut short, not one bad spot. The file is refused.
			if strings.Contains(line, "__exception__") || strings.HasPrefix(strings.TrimSpace(line), "Code: ") {
				return fmt.Errorf("%s: the file holds a wspr.live server error, so the day is cut short; fetch it again", where)
			}
			return out(item{reason: "json invalid", where: where})
		}
		if v.ID != "" {
			where = v.ID.String()
		}
		ts, ok := wspr.LiveTime(v.T)
		if !ok {
			return out(item{reason: "timestamp invalid", where: where})
		}
		if day != "" && storable(ts) && ts.UTC().Format("2006-01-02") != day {
			return fmt.Errorf("line %d is a spot of %s, in the file of %s; the file is under the wrong name", n, ts.UTC().Format("2006-01-02"), day)
		}
		return out(item{where: where, src: wspr.Source{
			ID: v.ID.String(), Time: ts, Reporter: v.RxSign, ReporterGrid: v.RxLoc, SNR: v.SNR.String(),
			Frequency: v.Freq.String(), Callsign: v.TxSign, Grid: v.TxLoc, Power: v.Power.String(),
			Drift: v.Drift.String(), Distance: v.Distance.String(), Azimuth: v.Azimuth.String(),
			Version: v.Version, Code: v.Code.String(),
		}})
	})
}

// exportRow is one row of the export of bronze's own rows, in bronze's types.
type exportRow struct {
	ID           uint64   `parquet:"id"`
	Timestamp    int64    `parquet:"timestamp,timestamp(millisecond)"` // milliseconds, UTC, as bronze exports it
	Reporter     [16]byte `parquet:"reporter"`                         // FixedString: as bytes, since parquet-go gives a string field hex
	ReporterGrid [8]byte  `parquet:"reporter_grid"`
	SNR          int32    `parquet:"snr"`
	Frequency    uint64   `parquet:"frequency"` // whole MHz; a negative source value wrapped near 2^64 (OURS-4)
	Callsign     [16]byte `parquet:"callsign"`
	Grid         [8]byte  `parquet:"grid"`
	Power        int32    `parquet:"power"`
	Drift        int32    `parquet:"drift"`
	Distance     uint32   `parquet:"distance"`
	Azimuth      uint32   `parquet:"azimuth"`
	Band         int32    `parquet:"band"`
	Version      [8]byte  `parquet:"version"`
	Code         uint32   `parquet:"code"` // UInt8: the source's -1 is held as 255 (OURS-3)
}

func trimNul(b []byte) string { return strings.TrimRight(string(b), "\x00") }

// exportSource turns an export row back into the text the converter takes. The two wraps bronze
// made are undone rather than read as values: a frequency above 2^63 is a negative number held in
// an unsigned column, and is handed on as negative so the converter rejects it; a code above 127 is
// a signed byte held as unsigned (255 is -1).
func exportSource(e exportRow) item {
	freq := strconv.FormatUint(e.Frequency, 10)
	if e.Frequency > math.MaxInt64 {
		freq = strconv.FormatInt(int64(e.Frequency), 10)
	}
	code := strconv.FormatInt(int64(int8(uint8(e.Code))), 10)
	// wspr-turbo stored the source's -1 as 0 (spec OURS-3), and the source has used 0 only
	// through 2020: a 0 after 2020 is a lost -1.
	if e.Code == 0 && time.UnixMilli(e.Timestamp).UTC().Year() > 2020 {
		code = "-1"
	}
	if e.Code > math.MaxUint8 {
		code = strconv.FormatUint(uint64(e.Code), 10) // not a byte: let the converter reject it
	}
	ms := e.Timestamp
	return item{where: strconv.FormatUint(e.ID, 10), wholeMHz: true, band: e.Band, src: wspr.Source{
		ID: strconv.FormatUint(e.ID, 10), Time: time.Unix(ms/1000, (ms%1000)*int64(time.Millisecond)),
		Reporter: trimNul(e.Reporter[:]), ReporterGrid: trimNul(e.ReporterGrid[:]),
		SNR: strconv.Itoa(int(e.SNR)), Frequency: freq, FrequencyMHz: true,
		Callsign: trimNul(e.Callsign[:]), Grid: trimNul(e.Grid[:]), Power: strconv.Itoa(int(e.Power)),
		Drift: strconv.Itoa(int(e.Drift)), Distance: strconv.FormatUint(uint64(e.Distance), 10),
		Azimuth: strconv.FormatUint(uint64(e.Azimuth), 10), Version: trimNul(e.Version[:]), Code: code,
	}}
}

func readExport(path, month string, out emit) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	pf, err := parquet.OpenFile(f, fi.Size())
	if err != nil {
		return err
	}
	// The reader fills a column the file lacks with zeros, which would stage invented values.
	// Every column read must be in the file, with the physical type bronze exported.
	for _, c := range exportColumns {
		leaf, ok := pf.Schema().Lookup(c.name)
		if !ok {
			return fmt.Errorf("%s has no column %s", path, c.name)
		}
		typ := leaf.Node.Type()
		if typ.Kind().String() != c.kind || (c.length > 0 && typ.Length() != c.length) ||
			(c.name == "timestamp" && typ.String() != exportTimestamp) {
			return fmt.Errorf("%s column %s is %s, want %s", path, c.name, typ, c.kind)
		}
	}
	rd := parquet.NewGenericReader[exportRow](pf)
	defer rd.Close()
	buf := make([]exportRow, 4096)
	for {
		n, err := rd.Read(buf)
		for i := 0; i < n; i++ {
			// Every row must be in the month the export was given for: an export of another
			// month has the same shape and would load without a word.
			if month != "" {
				if got := time.UnixMilli(buf[i].Timestamp).UTC().Format("2006-01"); got != month {
					return fmt.Errorf("%s holds a row of %s; it was given as the export of %s", path, got, month)
				}
			}
			if e := out(exportSource(buf[i])); e != nil {
				return e
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// same reports whether fi is the file the plan listed. A file replaced between planning and
// reading would otherwise be read and recorded under the old file's key.
func same(in input, fi os.FileInfo) error {
	if fi.Size() != in.Size || fi.ModTime().UnixNano() != in.MTime {
		return fmt.Errorf("%s changed after it was planned (size %d, was %d); stage again", in.Path, fi.Size(), in.Size)
	}
	return nil
}

// read sends every line or row of the input to out, after checking the file is the one planned.
func read(in input, out emit) error {
	switch in.Source {
	case srcExport:
		fi, err := os.Stat(in.Path)
		if err != nil {
			return err
		}
		if err := same(in, fi); err != nil {
			return err
		}
		if err := readExport(in.Path, in.Month, out); err != nil {
			return err
		}
		if fi, err = os.Stat(in.Path); err != nil {
			return err
		}
		return same(in, fi)
	case srcArchive, srcRefetch, srcDaily:
		z, f, err := openGzip(in)
		if err != nil {
			return err
		}
		defer f.Close()
		defer z.Close()
		if in.Source == srcArchive {
			err = readArchive(z, in.Month, out)
		} else {
			err = readLive(z, in.Day, out)
		}
		if err != nil {
			return err
		}
		// The open file stays the planned one while it is read, but a newer copy may have been
		// renamed over the path meanwhile. Then what was read is already old: refused, so the
		// input is not recorded and the next run stages the new copy.
		fi, err := os.Stat(in.Path)
		if err != nil {
			return err
		}
		return same(in, fi)
	}
	return fmt.Errorf("unknown source %q", in.Source)
}

// exportTimestamp is the timestamp's logical type: exportSource reads milliseconds, so a file in
// micro- or nanoseconds would put every spot out of range.
const exportTimestamp = "TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS)"

// exportColumns is the export's required schema: the columns exportRow reads, by physical type.
var exportColumns = []struct {
	name, kind string
	length     int
}{
	{"id", "INT64", 0}, {"timestamp", "INT64", 0}, {"reporter", "FIXED_LEN_BYTE_ARRAY", 16},
	{"reporter_grid", "FIXED_LEN_BYTE_ARRAY", 8}, {"snr", "INT32", 0}, {"frequency", "INT64", 0},
	{"callsign", "FIXED_LEN_BYTE_ARRAY", 16}, {"grid", "FIXED_LEN_BYTE_ARRAY", 8}, {"power", "INT32", 0},
	{"drift", "INT32", 0}, {"distance", "INT32", 0}, {"azimuth", "INT32", 0}, {"band", "INT32", 0},
	{"version", "FIXED_LEN_BYTE_ARRAY", 8}, {"code", "INT32", 0},
}

// storable reports whether a timestamp fits the target's DateTime, by the converter's own test.
// One that doesn't is a bad row, which the converter rejects and counts; the wrong-name checks
// look only at the rest.
func storable(t time.Time) bool { return units.DateTimeFits(t) }
