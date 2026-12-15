// Package solarparse reads the published solar index files line by line: GFZ's Kp and Hp30
// (one fixed-width format), Penticton's flux table, SIDC's daily sunspot number, and NOAA's
// planetary K-index JSON. The bronze ingesters and solar-versions share it, so a value in a
// *_bronze table and its row in a *_versions table come from the same reading of the same line
// (KI7MT/ki7mt-ai-lab-devel#78, B6). Every data line is kept: a source's -1 ("no value") is
// nil, never a number, and an unreadable line carries ParseErr.
package solarparse

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
)

// row is one data line of the file.
// GFZRow is one data line of a GFZ index file: Kp_ap_since_1932.txt (Value = Kp, Ap = ap) or
// Hp30_ap30_complete_series.txt (Value = Hp30, Ap = ap30). Both are
// YYYY MM DD hh.h hh._m days days_m <index> <ap> D, with -1 for no value.
type GFZRow struct {
	LineNo        uint32
	Raw           string
	T             time.Time
	HourMid       float32
	Days, DaysMid float64
	Value         *float32
	Ap            *uint16
	Definitive    *uint8
	ParseErr      string
}

func ParseGFZFile(r io.Reader) ([]GFZRow, error) {
	var rows []GFZRow
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var n uint32
	for sc.Scan() {
		n++
		raw := sc.Text()
		t := strings.TrimSpace(raw)
		if t == "" || strings.HasPrefix(t, "#") {
			continue
		}
		rows = append(rows, ParseGFZLine(n, raw))
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan: %w", err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("no data lines -- refusing to replace the table with nothing")
	}
	return rows, nil
}

func ParseGFZLine(n uint32, raw string) GFZRow {
	r := GFZRow{LineNo: n, Raw: raw}
	fs := strings.Fields(raw)
	if len(fs) != 10 {
		r.ParseErr = fmt.Sprintf("%d fields, want 10", len(fs))
		return r
	}
	var ints [3]int
	for i := 0; i < 3; i++ {
		v, err := strconv.Atoi(fs[i])
		if err != nil {
			r.ParseErr = "date: " + err.Error()
			return r
		}
		ints[i] = v
	}
	var fl [5]float64 // hh.h hh._m days days_m Kp
	for i, s := range []string{fs[3], fs[4], fs[5], fs[6], fs[7]} {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			r.ParseErr = "number: " + err.Error()
			return r
		}
		fl[i] = v
	}
	ap, e1 := strconv.Atoi(fs[8])
	df, e2 := strconv.Atoi(fs[9])
	if e1 != nil || e2 != nil {
		r.ParseErr = fmt.Sprintf("ap/D: %v %v", e1, e2)
		return r
	}
	// hh.h is the interval's start hour: whole for Kp (3-hour intervals), x.5 for Hp30 (30-minute).
	// Rounded to the minute, so 00.5 is 00:30 and float noise cannot move it.
	mins := int(math.Round(fl[0] * 60))
	r.T = time.Date(ints[0], time.Month(ints[1]), ints[2], 0, mins, 0, 0, time.UTC)
	r.HourMid, r.Days, r.DaysMid = float32(fl[1]), fl[2], fl[3]
	if fl[4] >= 0 { // -1 is GFZ's "no value"
		k := float32(fl[4])
		r.Value = &k
	}
	if ap >= 0 {
		a := uint16(ap)
		r.Ap = &a
	}
	if df >= 0 {
		d := uint8(df)
		r.Definitive = &d
	}
	return r
}

type SFIRow struct {
	LineNo         uint32
	Raw            string
	T              time.Time
	Julian, Car    float64
	Obs, Adj, Ursi float32
	ParseErr       string
}

func ParseSFIFile(r io.Reader) ([]SFIRow, error) {
	var rows []SFIRow
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var n uint32
	for sc.Scan() {
		n++
		raw := sc.Text()
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "fluxdate") || strings.HasPrefix(line, "---") {
			continue
		}
		rows = append(rows, ParseSFILine(n, raw))
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan: %w", err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("no data lines -- refusing to replace the table with nothing")
	}
	return rows, nil
}

func ParseSFILine(n uint32, raw string) SFIRow {
	r := SFIRow{LineNo: n, Raw: raw}
	fs := strings.Fields(raw)
	if len(fs) < 7 {
		r.ParseErr = fmt.Sprintf("%d fields, want 7", len(fs))
		return r
	}
	t, err := time.Parse("20060102150405", fs[0]+fmt.Sprintf("%06s", fs[1]))
	if err != nil {
		r.ParseErr = "date/time: " + err.Error()
		return r
	}
	jul, e0 := strconv.ParseFloat(fs[2], 64)
	car, e1 := strconv.ParseFloat(fs[3], 64)
	obs, e2 := strconv.ParseFloat(fs[4], 32)
	adj, e3 := strconv.ParseFloat(fs[5], 32)
	ursi, e4 := strconv.ParseFloat(fs[6], 32)
	for _, e := range []error{e0, e1, e2, e3, e4} {
		if e != nil {
			r.ParseErr = "number: " + e.Error()
			return r
		}
	}
	r.T, r.Julian, r.Car = t, jul, car
	r.Obs, r.Adj, r.Ursi = float32(obs), float32(adj), float32(ursi)
	return r
}

type SSNRow struct {
	LineNo      uint32
	Raw         string
	Day         time.Time
	DecimalYear float64
	SSN         *int16
	Stddev      *float32
	Nobs        *uint16
	Definitive  *uint8
	ParseErr    string
}

func ParseSSNFile(r io.Reader) ([]SSNRow, error) {
	var rows []SSNRow
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var n uint32
	for sc.Scan() {
		n++
		raw := sc.Text()
		if strings.TrimSpace(raw) == "" {
			continue
		}
		rows = append(rows, ParseSSNLine(n, raw))
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan: %w", err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("no data lines -- refusing to replace the table with nothing")
	}
	return rows, nil
}

func ParseSSNLine(n uint32, raw string) SSNRow {
	r := SSNRow{LineNo: n, Raw: raw}
	fs := strings.Split(strings.TrimSpace(raw), ";")
	if len(fs) != 8 {
		r.ParseErr = fmt.Sprintf("%d fields, want 8", len(fs))
		return r
	}
	for i := range fs {
		fs[i] = strings.TrimSpace(fs[i])
	}
	y, e1 := strconv.Atoi(fs[0])
	mo, e2 := strconv.Atoi(fs[1])
	d, e3 := strconv.Atoi(fs[2])
	dec, e4 := strconv.ParseFloat(fs[3], 64)
	v, e5 := strconv.Atoi(fs[4])
	er, e6 := strconv.ParseFloat(fs[5], 32)
	no, e7 := strconv.Atoi(fs[6])
	df, e8 := strconv.Atoi(fs[7])
	for _, e := range []error{e1, e2, e3, e4, e5, e6, e7, e8} {
		if e != nil {
			r.ParseErr = "number: " + e.Error()
			return r
		}
	}
	r.Day = time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC)
	r.DecimalYear = dec
	if v >= 0 {
		s := int16(v)
		r.SSN = &s
	}
	if er >= 0 {
		s := float32(er)
		r.Stddev = &s
	}
	if no >= 0 {
		s := uint16(no)
		r.Nobs = &s
	}
	if df >= 0 {
		s := uint8(df)
		r.Definitive = &s
	}
	return r
}
