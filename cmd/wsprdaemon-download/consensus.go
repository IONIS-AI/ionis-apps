package main

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strings"
	"time"
)

// CONSENSUS (-refetch DAY,... -consensus). WsprDaemon's three servers do not always hold the same
// copy of a day: for 2026-04-19 to 05-21 wd20 differs from wd10 and wd30, and in June all three agree
// on a copy that is not the one we fetched (#78:C3). KI7MT decided (2026-12-18) that where they
// differ, bronze keeps the copy two of the three agree on.
//
// So for the listed days, -consensus first asks every server for its day counts (one request per
// server per table per month the days fall in), and for each day:
//
//   - no two servers agree: the file is kept, nothing is fetched, and the day is named;
//   - our file is already the agreed copy (its rows are the agreed count, and it came from a server
//     that agrees): nothing to do;
//   - otherwise the day is fetched from a server that agrees, and the answer must hold exactly the
//     agreed count. It replaces the file without the every-row check of a plain -refetch (the agreed
//     copy may lack rows of ours: that is what being outvoted means). The old file and record are
//     kept in history/ as always; the .meta.json gives every server's count and how many of the old
//     copy's rows the new one lacks, and the new record carries the same ("consensus").
//
// Agreement is by count, as decided: two servers holding the same number of rows for a day hold the
// same copy of it. A content fingerprint per server and day would prove more, but it reads every row
// of the day on each volunteer-run server; the counts cost one small request per server per month.
//
// -dry-run with -consensus sends the count requests (and nothing else) and prints, per day, our rows,
// each server's count, the agreed count and what a run would do.

// agreement is what the servers said of one day.
type agreement struct {
	Counts    map[string]int64 // by server (host[:port])
	Agreed    int64
	Servers   []string // those holding Agreed, sorted
	Found     bool     // at least two agree
	CountedAt time.Time
}

// Consensus is the agreement a re-fetched copy was chosen by, as its fetch record keeps it.
type Consensus struct {
	Counts    map[string]int64 `json:"counts"`
	Agreed    int64            `json:"agreed"`
	Agreeing  []string         `json:"agreeing"`
	CountedAt string           `json:"counted_at"`
	Lacks     int64            `json:"lacks"` // rows of the replaced copy not in this one (all columns but ingested_at)
}

// serverName is how a server is named in counts: host and port, which is the host alone for
// WsprDaemon's servers.
func serverName(base string) string {
	if u, err := url.Parse(base); err == nil && u.Host != "" {
		return u.Host
	}
	return base
}

// decide finds the count at least two servers give.
func decide(counts map[string]int64, at time.Time) agreement {
	a := agreement{Counts: counts, CountedAt: at}
	by := map[int64][]string{}
	for s, n := range counts {
		by[n] = append(by[n], s)
	}
	for n, ss := range by {
		if len(ss) >= 2 {
			sort.Strings(ss)
			a.Agreed, a.Servers, a.Found = n, ss, true
		}
	}
	return a
}

func (a agreement) countsText() string {
	var names []string
	for s := range a.Counts {
		names = append(names, s)
	}
	sort.Strings(names)
	var parts []string
	for _, s := range names {
		parts = append(parts, fmt.Sprintf("%s %d", s, a.Counts[s]))
	}
	return strings.Join(parts, ", ")
}

// agrees says whether a record's server is one of those agreeing (records name the host alone).
func (a agreement) agrees(server string) bool {
	for _, s := range a.Servers {
		if s == server || host("https://"+s) == server {
			return true
		}
	}
	return false
}

// askEach sends q to every server once, in turn, paced like every other request; all must answer.
func (f *fetcher) askEach(ctx context.Context, q url.Values, limit int64, check func(string, []byte) error) error {
	for _, s := range f.servers {
		tried := map[*server]bool{}
		for _, o := range f.servers {
			if o != s {
				tried[o] = true
			}
		}
		name := serverName(s.base)
		if _, _, err := f.askTried(ctx, q, limit, func(b []byte) error { return check(name, b) }, tried); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// agreements counts the listed days on every server: one request per server per table per month,
// covering the listed days of that month.
func (f *fetcher) agreements(ctx context.Context, w io.Writer, todo []day) (map[string]agreement, error) {
	const layout = "2006-01-02 15:04:05"
	type span struct{ table, month string }
	first, last := map[span]time.Time{}, map[span]time.Time{}
	var spans []span
	for _, d := range todo {
		t, err := time.Parse("2006-01-02", d.date)
		if err != nil {
			return nil, err
		}
		k := span{d.table, t.Format("2006-01")}
		if _, ok := first[k]; !ok {
			spans = append(spans, k)
			first[k], last[k] = t, t
		}
		if t.Before(first[k]) {
			first[k] = t
		}
		if t.After(last[k]) {
			last[k] = t
		}
	}
	counts := map[string]map[string]int64{} // "table day" -> server -> count
	at := map[string]time.Time{}
	for _, k := range spans {
		from, to := first[k], last[k].AddDate(0, 0, 1)
		q := url.Values{"query": {fmt.Sprintf(monthCounts[k.table], from.Format(layout), to.Format(layout))}}
		err := f.askEach(ctx, q, 4<<10, func(name string, b []byte) error {
			got, err := parseMonthCounts(b, from, to)
			if err != nil {
				return err
			}
			// A day with no rows is absent from the answer: it counts 0.
			for d := from; d.Before(to); d = d.AddDate(0, 0, 1) {
				key := k.table + " " + d.Format("2006-01-02")
				if counts[key] == nil {
					counts[key] = map[string]int64{}
				}
				counts[key][name] = got[d.Format("2006-01-02")]
				at[key] = f.now().UTC()
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("counting %s %s on every server: %w", k.table, k.month, err)
		}
		fmt.Fprintf(w, "  %s %s: counted on %d servers\n", k.table, k.month, len(f.servers))
	}
	out := map[string]agreement{}
	for _, d := range todo {
		key := d.table + " " + d.date
		out[key] = decide(counts[key], at[key])
	}
	return out, nil
}

// consensusPlan prints each listed day against the agreement and returns the days to fetch, with
// the agreements of those days.
func consensusPlan(w io.Writer, todo []day, olds map[string]FetchRecord, agr map[string]agreement) ([]day, map[string]agreement) {
	var fetch []day
	use := map[string]agreement{}
	for _, d := range todo {
		key := d.table + " " + d.date
		a, o := agr[key], olds[key]
		head := fmt.Sprintf("  %s %s: ours %d (%s); %s", d.table, d.date, o.Rows, o.Server, a.countsText())
		switch {
		case !a.Found:
			fmt.Fprintf(w, "%s; no two servers agree: kept, not fetched\n", head)
		case o.Rows == a.Agreed && a.agrees(o.Server):
			fmt.Fprintf(w, "%s; agreed %d (%s): ours is the agreed copy, not fetched\n", head, a.Agreed, strings.Join(a.Servers, ", "))
		default:
			fmt.Fprintf(w, "%s; agreed %d (%s): fetch, %+d rows\n", head, a.Agreed, strings.Join(a.Servers, ", "), a.Agreed-o.Rows)
			fetch = append(fetch, d)
			use[key] = a
		}
	}
	return fetch, use
}
