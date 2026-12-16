package main

// -standby (#78:C13): load what a standby capture received while the main capture was stopped.
//
// The standby runs on another machine only around planned work on the capture host, overlapping it
// on both sides. Its files are copied into a folder beside the capture root and loaded from there:
// a message whose sq the table already holds is left out, and so are the standby's own connection
// events (they describe its connection, not the feed). What is loaded, and why each other line
// wasn't, is the file's load-log row, so rows_read still balances.
//
// A standby file is loaded only once the main capture is loaded past its last message: its rows
// reach past it, and no main capture file that starts at or before it is still unloaded (being
// written, or a crashed hour not yet old enough to load). Until then the check against the table
// could let the overlap in twice. Such a file is left for a later run.

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"

	"github.com/IONIS-AI/ionis-apps/internal/chparam"
	"github.com/IONIS-AI/ionis-apps/internal/common"
)

// lockLoad takes the load lock for a table, without waiting. In /tmp, as the other loaders' are,
// keyed by the table name alone.
func lockLoad(table string) (func(), error) {
	p := filepath.Join("/tmp", "pskr-capture-ingest-"+strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '.' || r == '_' {
			return r
		}
		return '-'
	}, table)+".lock")
	f, err := common.OpenLock(p)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("another pskr-capture-ingest run holds %s -- nothing loaded", p)
	}
	return func() { f.Close() }, nil
}

// skew widens "past the standby file's end" for the two machines' clocks and for writes queued
// behind a file's rotation: the main capture must be loaded this far beyond the last standby
// message. Both clocks are NTP-set, so seconds apart; ten minutes is far more than that, and only
// delays a standby load.
const skew = 10 * time.Minute

// captureFile reports whether a file name is a capture hour, closed or being written: the one
// rule for both walks, so a stray name neither loads nor holds a standby file back.
func captureFile(name string) (complete, partial bool) {
	if !strings.HasPrefix(name, "capture-") {
		return false, false
	}
	return strings.HasSuffix(name, ".jsonl.gz"), strings.HasSuffix(name, ".jsonl.gz.partial")
}

// Rejection reasons a standby file's load-log row can carry.
const (
	rejectInCapture = "in_capture_already" // its sq is in the table already
	rejectEvent     = "standby_event"      // the standby's own connection event
	rejectNoSq      = "no_sq"              // a line with no sq (unreadable, or none sent): can't be told from a duplicate
)

// sqOf is a message's sq: its column, or for a payload kept as text (valid JSON pskr-capture
// didn't compact) the sq inside it. Only the choice of what to load uses the latter.
func sqOf(r row) (uint64, bool) {
	if r.sq != nil {
		return *r.sq, true
	}
	if r.payloadText == "" {
		return 0, false
	}
	var p struct {
		Sq *uint64 `json:"sq"`
	}
	if json.Unmarshal([]byte(r.payloadText), &p) != nil || p.Sq == nil {
		return 0, false
	}
	return *p.Sq, true
}

// standbySpan is what a standby file covers: its messages' sq range and receive times.
type standbySpan struct {
	minSq, maxSq    uint64
	firstRx, lastRx time.Time
	messages        int
	noRx            int // messages with no readable rx: their time is known only from the file
}

func spanOf(rows []row) standbySpan {
	var s standbySpan
	for _, r := range rows {
		q, ok := sqOf(r)
		if r.event != "" || !ok {
			continue
		}
		if s.messages == 0 || q < s.minSq {
			s.minSq = q
		}
		if q > s.maxSq {
			s.maxSq = q
		}
		if r.rx == nil {
			s.noRx++
		} else {
			if s.firstRx.IsZero() || r.rx.Before(s.firstRx) {
				s.firstRx = *r.rx
			}
			if r.rx.After(s.lastRx) {
				s.lastRx = *r.rx
			}
		}
		s.messages++
	}
	return s
}

var captureNameRe = regexp.MustCompile(`([0-9]{4})/([0-9]{2})/([0-9]{2})/capture-([0-9]{6})\.jsonl\.gz(\.partial)?$`)

// captureStart is when a capture file began, from its path (YYYY/MM/DD/capture-HHMMSS...). A
// name that doesn't say is the zero time, so it holds every standby file back until it is loaded.
func captureStart(path string) time.Time {
	m := captureNameRe.FindStringSubmatch(filepath.ToSlash(path))
	if m == nil {
		return time.Time{}
	}
	t, err := time.Parse("2006/01/02 150405", m[1]+"/"+m[2]+"/"+m[3]+" "+m[4])
	if err != nil {
		return time.Time{}
	}
	return t
}

// fileSpan is how long a capture file can cover from its start: it rotates hourly, so two hours
// is a safe bound.
const fileSpan = 2 * time.Hour

// unloadedOverlapping returns an unloaded main capture file that could hold messages from
// [from, to]: one starting at or before to, and not ending (start + fileSpan) before from. A name
// that doesn't say when it started could hold anything.
func unloadedOverlapping(unloaded []string, from, to time.Time) (string, bool) {
	for _, u := range unloaded {
		start := captureStart(u)
		if start.IsZero() || (!start.After(to) && !start.Add(fileSpan).Before(from)) {
			return u, true
		}
	}
	return "", false
}

// widenForNoRx extends a span to the whole of its file when any message has no readable rx (it
// could have been received any time the file was open). ok is false when the file's name doesn't
// say when that was.
func widenForNoRx(s standbySpan, rel string) (standbySpan, bool) {
	if s.noRx == 0 {
		return s, true
	}
	start := captureStart(rel)
	if start.IsZero() {
		return s, false
	}
	if s.firstRx.IsZero() || start.Before(s.firstRx) {
		s.firstRx = start
	}
	if end := start.Add(fileSpan); end.After(s.lastRx) {
		s.lastRx = end
	}
	return s, true
}

// selectStandby returns the rows to load from a standby file, and the rest counted by reason.
func selectStandby(rows []row, have map[uint64]bool) ([]row, map[string]uint64) {
	rejects := map[string]uint64{}
	var keep []row
	seen := map[uint64]bool{}
	for _, r := range rows {
		q, ok := sqOf(r)
		switch {
		case r.event != "":
			rejects[rejectEvent]++
		case !ok:
			rejects[rejectNoSq]++
		case have[q] || seen[q]:
			rejects[rejectInCapture]++
		default:
			seen[q] = true
			keep = append(keep, r)
		}
	}
	return keep, rejects
}

// mainCaptureReaches reports whether the table holds a row of the main capture (a file_path not
// starting "../") received after t.
func mainCaptureReaches(ctx context.Context, conn *ch.Client, table string, t time.Time) (bool, error) {
	var n proto.ColUInt8
	err := conn.Do(ctx, ch.Query{
		Body:       fmt.Sprintf("SELECT 1 FROM %s WHERE rx > {t:DateTime64(9, 'UTC')} AND NOT startsWith(file_path, '../') LIMIT 1", table),
		Parameters: []proto.Parameter{chparam.String("t", t.UTC().Format("2006-01-02 15:04:05.000000000"))},
		Result:     proto.Results{{Name: "1", Data: &n}},
	})
	return n.Rows() > 0, err
}

// sqsHeld returns the sq values the table holds in [lo, hi] (from the column, or for a payload
// kept as text, from inside it, as sqOf reads it), among rows received within a day of
// [from, to] or with no rx (an unreadable time, sq still read): the table is partitioned by month of rx and not ordered by sq, so the time bound is
// what keeps this from reading the whole archive's sq column. A day is far wider than any delay
// between a message's sq and its receipt.
func sqsHeld(ctx context.Context, conn *ch.Client, table string, lo, hi uint64, from, to time.Time) (map[uint64]bool, error) {
	have := map[uint64]bool{}
	var col proto.ColUInt64
	ts := func(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05.000000000") }
	err := conn.Do(ctx, ch.Query{
		Body: fmt.Sprintf("SELECT assumeNotNull(q) AS sq FROM (SELECT ifNull(sq, if(payload_text = '', NULL, JSONExtract(payload_text, 'sq', 'Nullable(UInt64)'))) AS q FROM %s WHERE rx IS NULL OR rx BETWEEN {from:DateTime64(9, 'UTC')} AND {to:DateTime64(9, 'UTC')}) WHERE q BETWEEN {lo:UInt64} AND {hi:UInt64}", table),
		Parameters: []proto.Parameter{chparam.String("lo", fmt.Sprint(lo)), chparam.String("hi", fmt.Sprint(hi)),
			chparam.String("from", ts(from.Add(-24*time.Hour))), chparam.String("to", ts(to.Add(24*time.Hour)))},
		Result: proto.Results{{Name: "sq", Data: &col}},
		OnResult: func(ctx context.Context, b proto.Block) error {
			for i := 0; i < col.Rows(); i++ {
				have[col.Row(i)] = true
			}
			return nil
		},
	})
	return have, err
}
