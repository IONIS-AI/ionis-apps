package main

import (
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 15, 2, 20, 49, 0, time.UTC)

func r(k float64, v ...float64) rec {
	vals := make([]*float64, len(v))
	for i := range v {
		if v[i] >= 0 {
			vals[i] = f(v[i])
		}
	}
	return rec{key: []float64{k}, vals: vals}
}

func all([]float64) bool { return true }

func TestDiffRules(t *testing.T) {
	state := map[string]*version{}
	ci := copyInfo{rel: "c1", firstSeen: t0, baseline: true}
	res, err := diff(state, []rec{r(1, 2.0), r(2, 3.0), r(3, 4.0)}, ci, true, all)
	if err != nil || res.added != 3 || len(res.rows) != 3 {
		t.Fatalf("first copy: %+v %v", res, err)
	}
	apply(state, res.rows, ci)

	// Key 1 unchanged, key 2 revised, key 3 gone, key 4 new.
	ci2 := copyInfo{rel: "c2", firstSeen: t0.Add(time.Hour)}
	res, err = diff(state, []rec{r(1, 2.0), r(2, 3.5), r(4, 1.0)}, ci2, true, all)
	if err != nil {
		t.Fatal(err)
	}
	if res.unchanged != 1 || res.changed != 1 || res.added != 1 || res.withdrawn != 1 || len(res.rows) != 3 {
		t.Fatalf("second copy: %+v", res)
	}
	for _, o := range res.rows {
		if o.withdrawn && (o.key[0] != 3 || o.vals[0] != nil) {
			t.Errorf("withdrawal must be key 3 with NULL values: %+v", o)
		}
	}
	apply(state, res.rows, ci2)

	// A withdrawn key that comes back is a new version; A -> B -> A adds a row each time.
	ci3 := copyInfo{rel: "c3", firstSeen: t0.Add(2 * time.Hour)}
	res, _ = diff(state, []rec{r(1, 2.0), r(2, 3.0), r(3, 4.0), r(4, 1.0)}, ci3, true, all)
	if res.changed != 2 || res.unchanged != 2 || res.withdrawn != 0 {
		t.Fatalf("third copy: %+v", res)
	}
}

func TestIncompleteCopyWithdrawsNothing(t *testing.T) {
	state := map[string]*version{}
	ci := copyInfo{rel: "c1", firstSeen: t0}
	res, _ := diff(state, []rec{r(1, 1), r(2, 2)}, ci, true, all)
	apply(state, res.rows, ci)
	res, _ = diff(state, []rec{r(1, 1)}, copyInfo{rel: "c2", firstSeen: t0.Add(time.Hour)}, false, all)
	if res.withdrawn != 0 || len(res.rows) != 0 {
		t.Fatalf("a copy with an unreadable line must not withdraw: %+v", res)
	}
}

func TestConfirmationAcrossTheFix(t *testing.T) {
	// A legacy copy fetched at 10:00 is dated 10:05:01; the fixed downloader receives the same
	// value at 10:02. The value was known at 10:02, so it is written again with that first_seen.
	state := map[string]*version{}
	legacy := copyInfo{rel: "c1", firstSeen: t0.Add(legacyBound)}
	res, _ := diff(state, []rec{r(1, 5)}, legacy, true, all)
	apply(state, res.rows, legacy)
	res, _ = diff(state, []rec{r(1, 5)}, copyInfo{rel: "c2", firstSeen: t0.Add(2 * time.Minute)}, true, all)
	if res.confirmed != 1 || len(res.rows) != 1 || !res.rows[0].confirm {
		t.Fatalf("want one confirmation: %+v", res)
	}
	// Later and unchanged: nothing.
	res, _ = diff(state, []rec{r(1, 5)}, copyInfo{rel: "c3", firstSeen: t0.Add(time.Hour)}, true, all)
	if len(res.rows) != 0 {
		t.Fatalf("unchanged and later must add nothing: %+v", res)
	}
}

func TestNullsCompare(t *testing.T) {
	state := map[string]*version{}
	ci := copyInfo{rel: "c1", firstSeen: t0}
	res, _ := diff(state, []rec{r(1, -1, 7)}, ci, true, all) // first value NULL
	apply(state, res.rows, ci)
	res, _ = diff(state, []rec{r(1, -1, 7)}, copyInfo{rel: "c2", firstSeen: t0.Add(time.Hour)}, true, all)
	if len(res.rows) != 0 {
		t.Fatalf("NULL equals NULL: %+v", res)
	}
	res, _ = diff(state, []rec{r(1, 0, 7)}, copyInfo{rel: "c3", firstSeen: t0.Add(2 * time.Hour)}, true, all)
	if res.changed != 1 {
		t.Fatalf("NULL to 0 is a change: %+v", res)
	}
}

func TestDuplicateKeyRefused(t *testing.T) {
	_, err := diff(map[string]*version{}, []rec{r(1, 1), r(1, 2)}, copyInfo{rel: "c1"}, true, all)
	if err == nil || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("want a refusal, got %v", err)
	}
}

func TestNOAACoverage(t *testing.T) {
	fetched := time.Date(2026, 12, 15, 9, 15, 18, 0, time.UTC)
	cov := noaaCovered(fetched)
	day := func(s string) []float64 {
		tt, _ := time.Parse(time.RFC3339, s)
		return []float64{float64(tt.Unix())}
	}
	for s, want := range map[string]bool{
		"2026-12-08T00:00:00Z": true,  // the window's first interval
		"2026-12-07T21:00:00Z": false, // expired
		"2026-12-15T09:00:00Z": true,  // newest, before the fetch
		"2026-12-15T12:00:00Z": false, // after the fetch: not yet published
	} {
		if got := cov(day(s)); got != want {
			t.Errorf("%s covered = %v, want %v", s, got, want)
		}
	}
}

func TestTimes(t *testing.T) {
	o, s, err := times(fetchRecord("2026-12-15T02:20:49Z", ""))
	if err != nil || !o.Equal(t0) || !s.Equal(t0.Add(5*time.Minute+time.Second)) {
		t.Fatalf("legacy: %v %v %v", o, s, err)
	}
	o, s, err = times(fetchRecord("2026-12-15T02:20:49.123Z", "receipt"))
	if err != nil || !o.Equal(s) || !s.Equal(t0.Add(123*time.Millisecond)) {
		t.Fatalf("receipt: %v %v %v", o, s, err)
	}
	if _, _, err := times(fetchRecord("2026-12-15T02:20:49Z", "guess")); err == nil {
		t.Fatal("an unknown kind must be refused")
	}
}

func fetchRecord(at, kind string) common.FetchRecord {
	return common.FetchRecord{FetchedAt: at, FetchedAtKind: kind}
}

// A copy whose insert landed but whose log row did not is run again. The keys it already stored
// are counted as already stored, neither new nor skipped, and nothing is written twice.
func TestRetryOfAnInterruptedCopy(t *testing.T) {
	state := map[string]*version{}
	c1 := copyInfo{rel: "c1", firstSeen: t0}
	res, _ := diff(state, []rec{r(1, 1), r(2, 2)}, c1, true, all)
	apply(state, res.rows, c1)
	c2 := copyInfo{rel: "c2", firstSeen: t0.Add(time.Hour)}
	res, _ = diff(state, []rec{r(1, 1), r(2, 5), r(3, 3)}, c2, true, all)
	apply(state, res.rows, c2) // stored; the process stops before ingest_log
	res, _ = diff(state, []rec{r(1, 1), r(2, 5), r(3, 3)}, c2, true, all)
	if len(res.rows) != 0 || res.already != 2 || res.unchanged != 1 {
		t.Fatalf("retry: want 0 rows, 2 already stored (keys 2, 3), 1 unchanged (key 1): %+v", res)
	}
}
