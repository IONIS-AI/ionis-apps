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

// skew is how far apart the two machines' receive times for one message may be (their clocks, and
// writes queued behind a file's rotation). One bound for every time comparison of a standby file:
// the main capture must be loaded this far past it, an unloaded main file this close to it holds
// it back, and the table's sq are looked up this far either side. Both clocks are NTP-set, so
// seconds apart; 30 minutes is far more, and only delays a standby load.
const skew = 30 * time.Minute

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
	// The key "sq" exactly, as ClickHouse's JSONExtract and the payload parser read it (a struct
	// tag would also take "SQ"), and only a whole number. JSONExtract also takes "5" or 5.0; where
	// they differ this finds no sq, and the line is left out (no_sq), never loaded twice.
	var p map[string]json.RawMessage
	var q *uint64 // a pointer: "sq": null is no sq, not 0
	if json.Unmarshal([]byte(r.payloadText), &p) != nil || p["sq"] == nil || json.Unmarshal(p["sq"], &q) != nil || q == nil {
		return 0, false
	}
	return *q, true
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

// A capture file's time is from its start (its name) to its last write (its mtime): nothing in it
// was received after it was last written, whatever the rotation interval. A file being written
// has an mtime of about now. A copy that didn't keep the mtime only widens this.

// mainFile is an unloaded main capture file and its time.
type mainFile struct {
	rel          string
	start, mtime time.Time
}

// unloadedOverlapping returns an unloaded main capture file that could hold messages from
// [from, to]. A file whose start or mtime isn't known could hold anything.
func unloadedOverlapping(unloaded []mainFile, from, to time.Time) (string, bool) {
	for _, u := range unloaded {
		if u.start.IsZero() || u.mtime.IsZero() || (!u.start.After(to) && !u.mtime.Before(from)) {
			return u.rel, true
		}
	}
	return "", false
}

// widenForNoRx extends a span to the whole of its file, start to mtime, when any message has no
// readable rx (it could have been received any time the file was open). ok is false when the
// file's name or mtime doesn't say when that was.
func widenForNoRx(s standbySpan, rel string, mtime time.Time) (standbySpan, bool) {
	if s.noRx == 0 {
		return s, true
	}
	start := captureStart(rel)
	if start.IsZero() || mtime.IsZero() {
		return s, false
	}
	if s.firstRx.IsZero() || start.Before(s.firstRx) {
		s.firstRx = start
	}
	if mtime.After(s.lastRx) {
		s.lastRx = mtime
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
// kept as text, from inside it, as sqOf reads it), among rows received within skew of [from, to]
// or with no rx (an unreadable time, sq still read): the table is partitioned by month of rx and
// not ordered by sq, so the time bound is what keeps this from reading the whole archive's sq
// column.
func sqsHeld(ctx context.Context, conn *ch.Client, table string, lo, hi uint64, from, to time.Time) (map[uint64]bool, error) {
	have := map[uint64]bool{}
	var col proto.ColUInt64
	ts := func(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05.000000000") }
	err := conn.Do(ctx, ch.Query{
		Body: fmt.Sprintf("SELECT assumeNotNull(q) AS sq FROM (SELECT ifNull(sq, if(payload_text = '', NULL, JSONExtract(payload_text, 'sq', 'Nullable(UInt64)'))) AS q FROM %s WHERE rx IS NULL OR rx BETWEEN {from:DateTime64(9, 'UTC')} AND {to:DateTime64(9, 'UTC')}) WHERE q BETWEEN {lo:UInt64} AND {hi:UInt64}", table),
		Parameters: []proto.Parameter{chparam.String("lo", fmt.Sprint(lo)), chparam.String("hi", fmt.Sprint(hi)),
			chparam.String("from", ts(from.Add(-skew))), chparam.String("to", ts(to.Add(skew)))},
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
