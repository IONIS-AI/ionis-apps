// Package wdlayout holds the layouts of WsprDaemon's spots and noise tables as its Parquet exports
// hold them, shared by wsprdaemon-download (which refuses a file that differs) and wsprdaemon-ingest
// (which loads by them).
package wdlayout

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// Col is a column as WsprDaemon's files hold it: its name and the type ClickHouse reads it as.
type Col struct{ Name, Type string }

// Spots and Noise are WsprDaemon's spots and noise tables as its Parquet exports hold them (its
// LowCardinality strings come out as String and its DateTime as DateTime64(3, 'UTC')).
var (
	Spots = []Col{
		{"time", "DateTime64(3, 'UTC')"}, {"band", "Int16"}, {"rx_sign", "String"}, {"rx_lat", "Float32"},
		{"rx_lon", "Float32"}, {"rx_loc", "String"}, {"tx_sign", "String"}, {"tx_lat", "Float32"},
		{"tx_lon", "Float32"}, {"tx_loc", "String"}, {"distance", "Int32"}, {"azimuth", "Int16"},
		{"rx_azimuth", "Int16"}, {"frequency", "UInt64"}, {"power", "Int8"}, {"snr", "Int8"}, {"drift", "Int8"},
		{"version", "Nullable(String)"}, {"code", "Int8"}, {"frequency_mhz", "Float64"}, {"rx_id", "String"},
		{"v_lat", "Float32"}, {"v_lon", "Float32"}, {"c2_noise", "Float32"}, {"sync_quality", "UInt16"},
		{"dt", "Float32"}, {"decode_cycles", "UInt32"}, {"jitter", "Int16"}, {"rms_noise", "Float32"},
		{"blocksize", "UInt16"}, {"metric", "Int32"}, {"osd_decode", "UInt8"}, {"nhardmin", "UInt16"},
		{"ipass", "UInt8"}, {"proxy_upload", "UInt8"}, {"ov_count", "UInt32"}, {"rx_status", "String"},
		{"band_m", "Int16"}, {"ingested_at", "DateTime64(3, 'UTC')"},
	}
	Noise = []Col{
		{"time", "DateTime64(3, 'UTC')"}, {"site", "String"}, {"receiver", "String"}, {"rx_loc", "String"},
		{"band", "String"}, {"rms_level", "Float32"}, {"c2_level", "Float32"}, {"ov", "Int32"},
		{"ingested_at", "DateTime64(3, 'UTC')"},
	}
)

// Check says how a file's columns differ from a layout: a column missing, or one the layout lacks.
func Check(have []string, want []Col) error {
	h := map[string]bool{}
	for _, c := range have {
		h[c] = true
	}
	var missing, extra []string
	w := map[string]bool{}
	for _, c := range want {
		w[c.Name] = true
		if !h[c.Name] {
			missing = append(missing, c.Name)
		}
	}
	for _, c := range have {
		if !w[c] {
			extra = append(extra, c)
		}
	}
	if len(missing) > 0 || len(extra) > 0 {
		return fmt.Errorf("columns differ from WsprDaemon's layout: missing %v, not in the table %v", missing, extra)
	}
	return nil
}

// ErrTimeEncoding is a time column not in milliseconds UTC: a different layout, not a damaged file.
var ErrTimeEncoding = errors.New("its time column is not UTC milliseconds")

// Days gives the UTC days a WsprDaemon file's rows are timed in, and how many times it read (to be
// compared with the footer's row count: a column cut short at a page boundary reads as fewer), from its time column: the
// layouts above make it milliseconds since the epoch, UTC. It reads that one column only.
func Days(path string) (map[string]bool, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, 0, err
	}
	pf, err := parquet.OpenFile(f, fi.Size())
	if err != nil {
		return nil, 0, err
	}
	leaf, ok := pf.Schema().Lookup("time")
	if !ok {
		return nil, 0, ErrTimeEncoding
	}
	if lt := leaf.Node.Type().LogicalType(); lt == nil || lt.Timestamp == nil || lt.Timestamp.Unit.Millis == nil || !lt.Timestamp.IsAdjustedToUTC {
		return nil, 0, ErrTimeEncoding
	}
	days := map[string]bool{}
	var n int64
	buf := make([]parquet.Value, 4096)
	for _, rg := range pf.RowGroups() {
		pages := rg.ColumnChunks()[leaf.ColumnIndex].Pages()
		for {
			p, err := pages.ReadPage()
			if err == io.EOF {
				break
			}
			if err != nil {
				pages.Close()
				return nil, 0, err
			}
			vr := p.Values()
			for {
				k, err := vr.ReadValues(buf)
				n += int64(k)
				for _, v := range buf[:k] {
					if v.IsNull() {
						return nil, 0, fmt.Errorf("a null time")
					}
					days[time.UnixMilli(v.Int64()).UTC().Format("2006-01-02")] = true
				}
				if err == io.EOF {
					break
				}
				if err != nil {
					parquet.Release(p)
					pages.Close()
					return nil, 0, err
				}
			}
			parquet.Release(p)
		}
		pages.Close()
	}
	return days, n, nil
}

// CheckTypes checks a file's columns against a layout by how Parquet stores them: the physical type
// each ClickHouse type is written as, and optional only where the layout is Nullable. A column
// WsprDaemon changed without renaming would otherwise pass Check and fail only at the load.
func CheckTypes(path string, want []Col) error {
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
	var bad []string
	for _, c := range want {
		leaf, ok := pf.Schema().Lookup(c.Name)
		if !ok {
			bad = append(bad, c.Name+": missing")
			continue
		}
		if strings.HasPrefix(c.Type, "DateTime64(3") {
			if lt := leaf.Node.Type().LogicalType(); lt == nil || lt.Timestamp == nil || lt.Timestamp.Unit.Millis == nil || !lt.Timestamp.IsAdjustedToUTC {
				bad = append(bad, c.Name+": not a UTC millisecond timestamp")
			}
		}
		base, nullable := strings.CutPrefix(c.Type, "Nullable(")
		if nullable {
			base = strings.TrimSuffix(base, ")")
		}
		kind, known := physical(base)
		if !known {
			return fmt.Errorf("%s: no Parquet type known for %s", c.Name, c.Type)
		}
		got := leaf.Node.Type().Kind()
		alt, hasAlt := alsoAs[c.Name]
		switch {
		case hasAlt && got == alt:
			// the column's other encoding: no width to compare
		case got != kind:
			bad = append(bad, fmt.Sprintf("%s: %v, not %v", c.Name, got, kind))
		default:
			if err := intWidth(leaf.Node.Type(), base); err != nil {
				bad = append(bad, c.Name+": "+err.Error())
			}
		}
		if leaf.Node.Optional() && !nullable {
			bad = append(bad, c.Name+": may be null")
		}
		if leaf.Node.Repeated() {
			bad = append(bad, c.Name+": repeated")
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("%w: %s", ErrLayout, strings.Join(bad, "; "))
	}
	return nil
}

// ErrLayout is a file whose columns are not the layout's: a different layout, not a damaged file.
var ErrLayout = errors.New("column types differ from WsprDaemon's layout")

// alsoAs names a second Parquet type a column has been served as. WsprDaemon's azimuths come as
// Int16 in its early files and Float32 in later ones (2023 on), whole degrees in both, and load
// into the table's Int16 either way.
var alsoAs = map[string]parquet.Kind{"azimuth": parquet.Float, "rx_azimuth": parquet.Float}

// intWidth checks an integer column's width and sign, which the physical type does not give (Int8
// and Int32 are both INT32). ClickHouse annotates every width but Int32 and Int64, which it writes
// plain.
func intWidth(t parquet.Type, base string) error {
	var width int8
	signed := !strings.HasPrefix(base, "UInt")
	switch strings.TrimPrefix(strings.TrimPrefix(base, "U"), "Int") {
	case "8":
		width = 8
	case "16":
		width = 16
	case "32":
		width = 32
	case "64":
		width = 64
	default:
		return nil // not an integer
	}
	lt := t.LogicalType()
	if lt == nil || *lt == (format.LogicalType{}) {
		if signed && (width == 32 || width == 64) {
			return nil // written plain
		}
		return fmt.Errorf("no integer width given, %s wanted", base)
	}
	if lt.Integer == nil {
		return fmt.Errorf("annotated as something other than an integer, %s wanted", base)
	}
	if lt.Integer.BitWidth != width || lt.Integer.IsSigned != signed {
		return fmt.Errorf("Int(%d, signed %v), not %s", lt.Integer.BitWidth, lt.Integer.IsSigned, base)
	}
	return nil
}

// physical is the Parquet type ClickHouse writes a type as.
func physical(t string) (parquet.Kind, bool) {
	switch {
	case t == "String":
		return parquet.ByteArray, true
	case t == "Float32":
		return parquet.Float, true
	case t == "Float64":
		return parquet.Double, true
	case t == "Int64" || t == "UInt64" || strings.HasPrefix(t, "DateTime64("):
		return parquet.Int64, true
	case t == "Int8" || t == "Int16" || t == "Int32" || t == "UInt8" || t == "UInt16" || t == "UInt32":
		return parquet.Int32, true
	}
	return 0, false
}
