package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// rec is one key's values in one kept copy. Every column is carried as float64: times as Unix
// seconds (a Date32 as its midnight), the numeric values as float64 of the column's own type, so
// a Float32 read back from ClickHouse with toFloat64 equals float64(float32(v)) here exactly.
// A nil value is NULL.
type rec struct {
	key  []float64
	vals []*float64
}

func keyString(k []float64) string {
	parts := make([]string, len(k))
	for i, v := range k {
		parts[i] = strconv.FormatFloat(v, 'g', -1, 64)
	}
	return strings.Join(parts, "|")
}

// version is a key's latest row in a versions table.
type version struct {
	key       []float64
	vals      []*float64
	withdrawn bool
	firstSeen time.Time
	src       string // the kept copy it came from
}

// copyInfo is what the loader knows about one kept copy before reading its rows.
type copyInfo struct {
	rel       string    // history/YYYY/MM/DD/HHMMSS-<file>.gz
	copyOrder time.Time // fetched_at as recorded
	firstSeen time.Time // the receipt, or for a legacy copy fetched_at + legacyBound
	baseline  bool      // the feed's first kept copy: asof_known = 0
}

// out is a row to insert.
type out struct {
	key       []float64
	vals      []*float64
	withdrawn bool
	confirm   bool // same values, earlier first_seen
}

// diffResult is what one copy changes.
type diffResult struct {
	rows      []out
	unchanged int // keys whose latest version already holds these values
	changed   int
	added     int
	confirmed int
	withdrawn int
	already   int // keys an earlier, interrupted attempt at this same copy already stored
}

func sameVals(a, b []*float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if (a[i] == nil) != (b[i] == nil) {
			return false
		}
		if a[i] != nil && *a[i] != *b[i] {
			return false
		}
	}
	return true
}

// diff compares one copy with the latest versions. complete says every line or element of the
// copy was read: only such a copy may withdraw a key, since a line that turned unreadable is not
// a reading withdrawn. covered says whether a key absent from the copy was the copy's to hold
// (always, for a whole-series file; inside its window, for NOAA's rolling one).
func diff(state map[string]*version, recs []rec, ci copyInfo, complete bool, covered func(key []float64) bool) (diffResult, error) {
	var res diffResult
	seen := make(map[string]bool, len(recs))
	for _, r := range recs {
		ks := keyString(r.key)
		if seen[ks] {
			return res, fmt.Errorf("%s holds key %s twice: the key no longer identifies a reading; refusing the copy", ci.rel, ks)
		}
		seen[ks] = true
		cur, ok := state[ks]
		switch {
		case !ok:
			res.added++
			res.rows = append(res.rows, out{key: r.key, vals: r.vals})
		case cur.withdrawn || !sameVals(cur.vals, r.vals):
			res.changed++
			res.rows = append(res.rows, out{key: r.key, vals: r.vals})
		case cur.src == ci.rel:
			// Stored by an earlier attempt at this copy that stopped before logging it: neither
			// new nor unchanged, so it is not counted as skipped.
			res.already++
		case ci.firstSeen.Before(cur.firstSeen):
			// The same values, known earlier than the latest version says: only across the
			// downloader fix, where a legacy copy's bound is fetched_at + legacyBound.
			res.confirmed++
			res.rows = append(res.rows, out{key: r.key, vals: r.vals, confirm: true})
		default:
			res.unchanged++
		}
	}
	if complete {
		keys := make([]string, 0)
		for ks, v := range state {
			if !seen[ks] && !v.withdrawn && covered(v.key) {
				keys = append(keys, ks)
			}
		}
		sort.Strings(keys) // a stable insert order
		for _, ks := range keys {
			v := state[ks]
			res.withdrawn++
			res.rows = append(res.rows, out{key: v.key, vals: make([]*float64, len(v.vals)), withdrawn: true})
		}
	}
	return res, nil
}

// apply moves the in-memory latest versions on by one copy's rows.
func apply(state map[string]*version, rows []out, ci copyInfo) {
	for _, o := range rows {
		state[keyString(o.key)] = &version{key: o.key, vals: o.vals, withdrawn: o.withdrawn, firstSeen: ci.firstSeen, src: ci.rel}
	}
}
