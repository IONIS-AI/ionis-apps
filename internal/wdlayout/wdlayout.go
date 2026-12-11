// Package wdlayout holds the layouts of WsprDaemon's spots and noise tables as its Parquet exports
// hold them, shared by wsprdaemon-download (which refuses a file that differs) and wsprdaemon-ingest
// (which loads by them).
package wdlayout

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/parquet-go/parquet-go"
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

// Days gives the UTC days a WsprDaemon file's rows are timed in, from its time column: the
// layouts above make it milliseconds since the epoch, UTC. It reads that one column only.
func Days(path string) (map[string]bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pf, err := parquet.OpenFile(f, fi.Size())
	if err != nil {
		return nil, err
	}
	leaf, ok := pf.Schema().Lookup("time")
	if !ok {
		return nil, fmt.Errorf("no time column")
	}
	if lt := leaf.Node.Type().LogicalType(); lt == nil || lt.Timestamp == nil || lt.Timestamp.Unit.Millis == nil || !lt.Timestamp.IsAdjustedToUTC {
		return nil, fmt.Errorf("its time column is not UTC milliseconds")
	}
	days := map[string]bool{}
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
				return nil, err
			}
			vr := p.Values()
			for {
				n, err := vr.ReadValues(buf)
				for _, v := range buf[:n] {
					if v.IsNull() {
						return nil, fmt.Errorf("a null time")
					}
					days[time.UnixMilli(v.Int64()).UTC().Format("2006-01-02")] = true
				}
				if err == io.EOF {
					break
				}
				if err != nil {
					parquet.Release(p)
					pages.Close()
					return nil, err
				}
			}
			parquet.Release(p)
		}
		pages.Close()
	}
	return days, nil
}
