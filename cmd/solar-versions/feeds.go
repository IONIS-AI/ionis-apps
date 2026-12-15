package main

import (
	"bytes"
	"fmt"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/solarparse"
)

// kind is a column's ClickHouse type, as the versions tables declare it (ionis-core
// src/54-solar_asof_versions.sql).
type kind int

const (
	kDateTime64s kind = iota // DateTime64(0, 'UTC'), carried as Unix seconds
	kDateTime                // DateTime, Unix seconds
	kDate32                  // Date32, Unix seconds of its midnight
	kFloat64                 // Float64
	kFloat32N                // Nullable(Float32)
	kUInt16N                 // Nullable(UInt16)
	kUInt8N                  // Nullable(UInt8)
	kInt16N                  // Nullable(Int16)
)

type column struct {
	name string
	kind kind
}

// readExpr is the SELECT expression that brings a column back as Float64 (Nullable for values).
func (c column) readExpr() string {
	switch c.kind {
	case kDateTime64s:
		return fmt.Sprintf("toFloat64(toUnixTimestamp64Second(%s))", c.name)
	case kDateTime:
		return fmt.Sprintf("toFloat64(toUnixTimestamp(%s))", c.name)
	case kDate32:
		return fmt.Sprintf("toFloat64(toInt32(%s)) * 86400", c.name)
	default:
		return fmt.Sprintf("toFloat64(%s)", c.name)
	}
}

// builder fills one insert column from float64 values.
type builder struct {
	data proto.ColInput
	add  func(v *float64)
}

func ts(v float64) time.Time { return time.Unix(int64(v), 0).UTC() }

func newBuilder(k kind) builder {
	switch k {
	case kDateTime64s:
		c := new(proto.ColDateTime64).WithPrecision(proto.PrecisionSecond).WithLocation(time.UTC)
		return builder{c, func(v *float64) { c.Append(ts(*v)) }}
	case kDateTime:
		c := &proto.ColDateTime{Location: time.UTC}
		return builder{c, func(v *float64) { c.Append(ts(*v)) }}
	case kDate32:
		c := new(proto.ColDate32)
		return builder{c, func(v *float64) { c.Append(ts(*v)) }}
	case kFloat64:
		c := new(proto.ColFloat64)
		return builder{c, func(v *float64) { c.Append(*v) }}
	case kFloat32N:
		c := proto.NewColNullable[float32](new(proto.ColFloat32))
		return builder{c, func(v *float64) {
			if v == nil {
				c.Append(proto.Null[float32]())
			} else {
				c.Append(proto.NewNullable(float32(*v)))
			}
		}}
	case kUInt16N:
		c := proto.NewColNullable[uint16](new(proto.ColUInt16))
		return builder{c, func(v *float64) {
			if v == nil {
				c.Append(proto.Null[uint16]())
			} else {
				c.Append(proto.NewNullable(uint16(*v)))
			}
		}}
	case kUInt8N:
		c := proto.NewColNullable[uint8](new(proto.ColUInt8))
		return builder{c, func(v *float64) {
			if v == nil {
				c.Append(proto.Null[uint8]())
			} else {
				c.Append(proto.NewNullable(uint8(*v)))
			}
		}}
	case kInt16N:
		c := proto.NewColNullable[int16](new(proto.ColInt16))
		return builder{c, func(v *float64) {
			if v == nil {
				c.Append(proto.Null[int16]())
			} else {
				c.Append(proto.NewNullable(int16(*v)))
			}
		}}
	}
	panic(fmt.Sprintf("kind %d", k))
}

// feed is one published file and its versions table.
type feed struct {
	name    string // the -feed name
	file    string // the kept copies are history/YYYY/MM/DD/HHMMSS-<file>.gz
	table   string
	keys    []column
	vals    []column
	rolling bool // NOAA's 7-day window: coverage is the window, not the whole series
	// parse reads one copy. complete is false when any line or element could not be read.
	parse func(body []byte) (recs []rec, complete bool, err error)
}

func f(v float64) *float64 { return &v }

func opt[T float32 | uint16 | uint8 | int16](p *T) *float64 {
	if p == nil {
		return nil
	}
	return f(float64(*p))
}

func parseGFZ(body []byte) ([]rec, bool, error) {
	rows, err := solarparse.ParseGFZFile(bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	complete := true
	recs := make([]rec, 0, len(rows))
	for _, r := range rows {
		if r.ParseErr != "" {
			complete = false
			continue
		}
		recs = append(recs, rec{key: []float64{float64(r.T.Unix())}, vals: []*float64{opt(r.Value), opt(r.Ap), opt(r.Definitive)}})
	}
	return recs, complete, nil
}

var feeds = []feed{
	{
		name: "kp", file: "gfz_kp_ap_since_1932.txt", table: "solar.kp_versions",
		keys:  []column{{"observed_at", kDateTime64s}},
		vals:  []column{{"kp", kFloat32N}, {"ap", kUInt16N}, {"definitive", kUInt8N}},
		parse: parseGFZ,
	},
	{
		name: "hp30", file: "gfz_hp30_ap30_complete_series.txt", table: "solar.hp30_versions",
		keys:  []column{{"observed_at", kDateTime64s}},
		vals:  []column{{"hp30", kFloat32N}, {"ap30", kUInt16N}, {"definitive", kUInt8N}},
		parse: parseGFZ,
	},
	{
		name: "sfi", file: "penticton_fluxtable.txt", table: "solar.sfi_versions",
		keys: []column{{"observed_at", kDateTime}, {"julian", kFloat64}, {"carrington", kFloat64}},
		vals: []column{{"observed_flux", kFloat32N}, {"adjusted_flux", kFloat32N}, {"ursi_flux", kFloat32N}},
		parse: func(body []byte) ([]rec, bool, error) {
			rows, err := solarparse.ParseSFIFile(bytes.NewReader(body))
			if err != nil {
				return nil, false, err
			}
			complete := true
			recs := make([]rec, 0, len(rows))
			for _, r := range rows {
				if r.ParseErr != "" {
					complete = false
					continue
				}
				recs = append(recs, rec{
					key:  []float64{float64(r.T.Unix()), r.Julian, r.Car},
					vals: []*float64{opt(&r.Obs), opt(&r.Adj), opt(&r.Ursi)},
				})
			}
			return recs, complete, nil
		},
	},
	{
		name: "ssn", file: "sidc_ssn_daily.csv", table: "solar.ssn_versions",
		keys: []column{{"observed_on", kDate32}},
		vals: []column{{"ssn", kInt16N}, {"ssn_stddev", kFloat32N}, {"observations", kUInt16N}, {"definitive", kUInt8N}},
		parse: func(body []byte) ([]rec, bool, error) {
			rows, err := solarparse.ParseSSNFile(bytes.NewReader(body))
			if err != nil {
				return nil, false, err
			}
			complete := true
			recs := make([]rec, 0, len(rows))
			for _, r := range rows {
				if r.ParseErr != "" {
					complete = false
					continue
				}
				recs = append(recs, rec{
					key:  []float64{float64(r.Day.Unix())},
					vals: []*float64{opt(r.SSN), opt(r.Stddev), opt(r.Nobs), opt(r.Definitive)},
				})
			}
			return recs, complete, nil
		},
	},
	{
		name: "kp_noaa", file: "noaa_kp_index.json", table: "solar.kp_noaa_versions",
		keys:    []column{{"observed_at", kDateTime64s}},
		vals:    []column{{"kp", kFloat32N}, {"a_running", kUInt16N}, {"station_count", kUInt8N}},
		rolling: true,
		parse: func(body []byte) ([]rec, bool, error) {
			rows, err := solarparse.ParseNOAAKp(body)
			if err != nil {
				return nil, false, err
			}
			complete := true
			recs := make([]rec, 0, len(rows))
			for _, r := range rows {
				if r.ParseErr != "" {
					complete = false
					continue
				}
				recs = append(recs, rec{key: []float64{float64(r.T.Unix())}, vals: []*float64{opt(r.Kp), opt(r.ARunning), opt(r.StationCount)}})
			}
			return recs, complete, nil
		},
	},
}

// noaaCovered is NOAA's window for a copy fetched at fetched: from 00:00 UTC seven days before the
// fetch's UTC date to the fetch itself (checked on five copies, 2026-12-11 to 12-15). A key outside
// it has expired from the window, not been withdrawn.
func noaaCovered(fetched time.Time) func(key []float64) bool {
	d := fetched.UTC()
	start := time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -7)
	return func(key []float64) bool {
		t := ts(key[0])
		return !t.Before(start) && !t.After(fetched)
	}
}
