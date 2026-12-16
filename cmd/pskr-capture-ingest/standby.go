package main

// -standby (#78:C13): load what a standby capture received while the main capture was stopped.
//
// The standby runs on another machine only around planned work on the capture host, overlapping it
// on both sides. Its files are copied into a folder beside the capture root and loaded from there:
// a message whose sq the table already holds is left out, and so are the standby's own connection
// events (they describe its connection, not the feed). What is loaded, and why each other line
// wasn't, is the file's load-log row, so rows_read still balances.
//
// A standby file is loaded only once the main capture's own rows reach past its last message:
// until then the main capture's file for the overlap may still be being written, and the check
// against the table would let the overlap in twice. Such a file is left for a later run.

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"

	"github.com/IONIS-AI/ionis-apps/internal/chparam"
)

// Rejection reasons a standby file's load-log row can carry.
const (
	rejectInCapture = "in_capture_already" // its sq is in the table already
	rejectEvent     = "standby_event"      // the standby's own connection event
	rejectNoSq      = "no_sq"              // a line with no sq (unreadable, or none sent): can't be told from a duplicate
)

// standbySpan is what a standby file covers: its messages' sq range and last receive time.
type standbySpan struct {
	minSq, maxSq uint64
	lastRx       time.Time
	messages     int
}

func spanOf(rows []row) standbySpan {
	var s standbySpan
	for _, r := range rows {
		if r.event != "" || r.sq == nil {
			continue
		}
		if s.messages == 0 || *r.sq < s.minSq {
			s.minSq = *r.sq
		}
		if *r.sq > s.maxSq {
			s.maxSq = *r.sq
		}
		if r.rx != nil && r.rx.After(s.lastRx) {
			s.lastRx = *r.rx
		}
		s.messages++
	}
	return s
}

// selectStandby returns the rows to load from a standby file, and the rest counted by reason.
func selectStandby(rows []row, have map[uint64]bool) ([]row, map[string]uint64) {
	rejects := map[string]uint64{}
	var keep []row
	seen := map[uint64]bool{}
	for _, r := range rows {
		switch {
		case r.event != "":
			rejects[rejectEvent]++
		case r.sq == nil:
			rejects[rejectNoSq]++
		case have[*r.sq] || seen[*r.sq]:
			rejects[rejectInCapture]++
		default:
			seen[*r.sq] = true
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

// sqsHeld returns the sq values the table holds in [lo, hi].
func sqsHeld(ctx context.Context, conn *ch.Client, table string, lo, hi uint64) (map[uint64]bool, error) {
	have := map[uint64]bool{}
	var col proto.ColUInt64
	err := conn.Do(ctx, ch.Query{
		Body:       fmt.Sprintf("SELECT assumeNotNull(sq) AS sq FROM %s WHERE sq BETWEEN {lo:UInt64} AND {hi:UInt64}", table),
		Parameters: []proto.Parameter{chparam.String("lo", fmt.Sprint(lo)), chparam.String("hi", fmt.Sprint(hi))},
		Result:     proto.Results{{Name: "sq", Data: &col}},
		OnResult: func(ctx context.Context, b proto.Block) error {
			for i := 0; i < col.Rows(); i++ {
				have[col.Row(i)] = true
			}
			return nil
		},
	})
	return have, err
}
