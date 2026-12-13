package main

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"

	"github.com/IONIS-AI/ionis-apps/internal/wspr"
)

// tables names the reload's tables: the target, the staging table every input is read into, and the
// meta tables that record what each input held and why any line was rejected.
type tables struct{ Target, Stage, Inputs, Rejects, Plan string }

func names(db, table string) tables {
	t := db + "." + table
	return tables{Target: t, Stage: t + "_stage", Inputs: t + "_inputs", Rejects: t + "_rejects", Plan: t + "_plan"}
}

// The target is wspr.bronze's shape with the spec's planned changes (IONIS Data Spec 4.3.0,
// wspr.bronze `planned`): frequency in Hz, frequency_precision, source, a signed code and a whole
// version. Staging is ordered by id so the merge reads each id's copies together.
func (t tables) ddl() []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS ` + t.Target + ` (
    id UInt64, timestamp DateTime,
    reporter FixedString(16), reporter_grid FixedString(8), snr Int8,
    frequency UInt64 COMMENT 'Hz', frequency_precision LowCardinality(String) COMMENT 'Hz, or MHz for rows from the 2026-05 export',
    callsign FixedString(16), grid FixedString(8), power Int8, drift Int8,
    distance UInt32, azimuth UInt16, band Int32, mode FixedString(8),
    version String, code Int8, column_count UInt8,
    source LowCardinality(String) COMMENT 'the input the row came from'
) ENGINE = MergeTree PARTITION BY toYYYYMM(timestamp, 'UTC') ORDER BY (timestamp, band, callsign)`,
		`CREATE TABLE IF NOT EXISTS ` + t.Stage + ` (
    id UInt64, timestamp DateTime,
    reporter FixedString(16), reporter_grid FixedString(8), snr Int8, frequency UInt64,
    callsign FixedString(16), grid FixedString(8), power Int8, drift Int8,
    distance UInt32, azimuth UInt16, band Int32, version String, code Int8,
    rank UInt8, input UInt64
) ENGINE = MergeTree PARTITION BY intDiv(id, 100000000) ORDER BY (id, rank, timestamp)`,
		`CREATE TABLE IF NOT EXISTS ` + t.Inputs + ` (
    input UInt64, path String, source LowCardinality(String), day String,
    lines UInt64, kept UInt64, rejected UInt64, seconds Float64, loaded_at DateTime DEFAULT now()
) ENGINE = MergeTree ORDER BY input`,
		// _plan holds every input a stage run planned, written before any row is read, so an
		// input that stopped before its first batch is still known: merge and check require a
		// completion record for each one.
		`CREATE TABLE IF NOT EXISTS ` + t.Plan + ` (
    input UInt64, path String, source LowCardinality(String), month String, day String
) ENGINE = ReplacingMergeTree ORDER BY input`,
		`CREATE TABLE IF NOT EXISTS ` + t.Rejects + ` (
    input UInt64, reason LowCardinality(String), n UInt64, example String
) ENGINE = MergeTree ORDER BY (input, reason)`,
	}
}

// tally is what one input held.
type tally struct {
	Lines, Kept uint64
	Reasons     map[string]uint64
	Example     map[string]string
}

func (t *tally) reject(reason, where string) {
	if t.Reasons == nil {
		t.Reasons, t.Example = map[string]uint64{}, map[string]string{}
	}
	if t.Reasons[reason] == 0 {
		t.Example[reason] = where
	}
	t.Reasons[reason]++
}

func (t *tally) Rejected() (n uint64) {
	for _, c := range t.Reasons {
		n += c
	}
	return n
}

// batch holds converted rows in ClickHouse's column form.
type batch struct {
	id                       proto.ColUInt64
	ts                       proto.ColDateTime
	rep, repGrid, call, grid proto.ColFixedStr
	snr, power, drift, code  proto.ColInt8
	freq                     proto.ColUInt64
	dist                     proto.ColUInt32
	az                       proto.ColUInt16
	band                     proto.ColInt32
	version                  proto.ColStr
	rank                     proto.ColUInt8
	input                    proto.ColUInt64
}

func newBatch() *batch {
	b := &batch{}
	b.rep.SetSize(wspr.CallWidth)
	b.call.SetSize(wspr.CallWidth)
	b.repGrid.SetSize(wspr.GridWidth)
	b.grid.SetSize(wspr.GridWidth)
	return b
}

func pad(s string, n int) []byte {
	b := make([]byte, n)
	copy(b, s) // the converter has already refused anything longer than n
	return b
}

func (b *batch) add(r wspr.Row, rank uint8, input uint64) {
	b.id.Append(r.ID)
	b.ts.Append(r.Timestamp)
	b.rep.Append(pad(r.Reporter, wspr.CallWidth))
	b.repGrid.Append(pad(r.ReporterGrid, wspr.GridWidth))
	b.snr.Append(r.SNR)
	b.freq.Append(r.FrequencyHz)
	b.call.Append(pad(r.Callsign, wspr.CallWidth))
	b.grid.Append(pad(r.Grid, wspr.GridWidth))
	b.power.Append(r.Power)
	b.drift.Append(r.Drift)
	b.dist.Append(r.Distance)
	b.az.Append(r.Azimuth)
	b.band.Append(r.Band)
	b.version.Append(r.Version)
	b.code.Append(r.Code)
	b.rank.Append(rank)
	b.input.Append(input)
}

func (b *batch) rows() int { return b.id.Rows() }

func (b *batch) reset() {
	for _, c := range b.cols() {
		c.Data.(proto.Resettable).Reset()
	}
}

func (b *batch) cols() proto.Input {
	return proto.Input{
		{Name: "id", Data: &b.id}, {Name: "timestamp", Data: &b.ts},
		{Name: "reporter", Data: &b.rep}, {Name: "reporter_grid", Data: &b.repGrid},
		{Name: "snr", Data: &b.snr}, {Name: "frequency", Data: &b.freq},
		{Name: "callsign", Data: &b.call}, {Name: "grid", Data: &b.grid},
		{Name: "power", Data: &b.power}, {Name: "drift", Data: &b.drift},
		{Name: "distance", Data: &b.dist}, {Name: "azimuth", Data: &b.az},
		{Name: "band", Data: &b.band}, {Name: "version", Data: &b.version},
		{Name: "code", Data: &b.code}, {Name: "rank", Data: &b.rank}, {Name: "input", Data: &b.input},
	}
}

// insertInto names a db.table as written: ch-go's Input.Into quotes its argument as one identifier,
// so "db.table" would be read as a table named with a dot.
func insertInto(table string, cols proto.Input) string {
	return "INSERT INTO " + table + " " + cols.Columns() + " VALUES"
}

func (b *batch) flush(ctx context.Context, conn *ch.Client, table string) error {
	if b.rows() == 0 {
		return nil
	}
	cols := b.cols()
	if err := conn.Do(ctx, ch.Query{Body: insertInto(table, cols), Input: cols}); err != nil {
		return err
	}
	b.reset()
	return nil
}

// stageInput reads one input through the shared converter into staging, then records what it held.
// The record is written last, so a recorded input is a fully staged one.
func stageInput(ctx context.Context, conn *ch.Client, t tables, in input, b *batch, batchRows int) (tally, error) {
	start := time.Now()
	var tl tally
	b.reset() // the worker's batch: whatever a failed input left in it is not this input's
	rank, key := in.Rank(), in.Key()
	err := read(in, func(it item) error {
		tl.Lines++
		if tl.Lines%65536 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if it.reason != "" {
			tl.reject(it.reason, it.where)
			return nil
		}
		r, reason := wspr.Convert(it.src)
		if reason != "" {
			tl.reject(reason, it.where)
			return nil
		}
		if it.wholeMHz {
			r.Band = it.band
		}
		tl.Kept++
		b.add(r, rank, key)
		if b.rows() >= batchRows {
			return b.flush(ctx, conn, t.Stage)
		}
		return nil
	})
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = b.flush(ctx, conn, t.Stage)
	}
	// Every input the reload takes is a day or a month of WSPR: one with no spots is a broken
	// file (an empty gzip, say), not a quiet day, and recording it would let it stand in for
	// the copies it replaces.
	if err == nil && tl.Kept == 0 {
		err = fmt.Errorf("holds no spots (%d lines, all rejected or none)", tl.Lines)
	}
	if err != nil {
		return tl, fmt.Errorf("%s: %w", in.Path, err)
	}
	return tl, record(ctx, conn, t, in, tl, time.Since(start))
}

func record(ctx context.Context, conn *ch.Client, t tables, in input, tl tally, took time.Duration) error {
	key := in.Key()
	if len(tl.Reasons) > 0 {
		var cIn, cN proto.ColUInt64
		var cReason, cEx proto.ColStr
		reasons := make([]string, 0, len(tl.Reasons))
		for r := range tl.Reasons {
			reasons = append(reasons, r)
		}
		sort.Strings(reasons)
		for _, r := range reasons {
			cIn.Append(key)
			cReason.Append(r)
			cN.Append(tl.Reasons[r])
			cEx.Append(tl.Example[r])
		}
		cols := proto.Input{{Name: "input", Data: &cIn}, {Name: "reason", Data: &cReason},
			{Name: "n", Data: &cN}, {Name: "example", Data: &cEx}}
		if err := conn.Do(ctx, ch.Query{Body: insertInto(t.Rejects, cols), Input: cols}); err != nil {
			return err
		}
	}
	var cIn, cLines, cKept, cRej proto.ColUInt64
	var cPath, cSrc, cDay proto.ColStr
	var cSec proto.ColFloat64
	cIn.Append(key)
	cPath.Append(in.Path)
	cSrc.Append(in.Source)
	cDay.Append(in.Day)
	cLines.Append(tl.Lines)
	cKept.Append(tl.Kept)
	cRej.Append(tl.Rejected())
	cSec.Append(took.Seconds())
	cols := proto.Input{{Name: "input", Data: &cIn}, {Name: "path", Data: &cPath}, {Name: "source", Data: &cSrc},
		{Name: "day", Data: &cDay}, {Name: "lines", Data: &cLines}, {Name: "kept", Data: &cKept},
		{Name: "rejected", Data: &cRej}, {Name: "seconds", Data: &cSec}}
	return conn.Do(ctx, ch.Query{Body: insertInto(t.Inputs, cols), Input: cols})
}

func summary(tl tally) string {
	if len(tl.Reasons) == 0 {
		return ""
	}
	var parts []string
	for r, n := range tl.Reasons {
		parts = append(parts, fmt.Sprintf("%s %d", r, n))
	}
	sort.Strings(parts)
	return " (" + strings.Join(parts, ", ") + ")"
}

// targetColumns is the target's required shape, in order, as the DDL above creates it. merge and
// check refuse a target that differs: a code column of UInt8, say, would store -1 as 255 and the
// check, casting to the same type, would not see it.
var targetColumns = []column{
	{"id", "UInt64"}, {"timestamp", "DateTime"}, {"reporter", "FixedString(16)"}, {"reporter_grid", "FixedString(8)"},
	{"snr", "Int8"}, {"frequency", "UInt64"}, {"frequency_precision", "LowCardinality(String)"},
	{"callsign", "FixedString(16)"}, {"grid", "FixedString(8)"}, {"power", "Int8"}, {"drift", "Int8"},
	{"distance", "UInt32"}, {"azimuth", "UInt16"}, {"band", "Int32"}, {"mode", "FixedString(8)"},
	{"version", "String"}, {"code", "Int8"}, {"column_count", "UInt8"}, {"source", "LowCardinality(String)"},
}

// stageColumns is the staging table's required shape, as the DDL above creates it: a narrower
// id or a different code type would alter rows before the merge, and check, which recomputes
// from staging, could not see it.
var stageColumns = []column{
	{"id", "UInt64"}, {"timestamp", "DateTime"}, {"reporter", "FixedString(16)"}, {"reporter_grid", "FixedString(8)"},
	{"snr", "Int8"}, {"frequency", "UInt64"}, {"callsign", "FixedString(16)"}, {"grid", "FixedString(8)"},
	{"power", "Int8"}, {"drift", "Int8"}, {"distance", "UInt32"}, {"azimuth", "UInt16"}, {"band", "Int32"},
	{"version", "String"}, {"code", "Int8"}, {"rank", "UInt8"}, {"input", "UInt64"},
}
