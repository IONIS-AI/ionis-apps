package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// voter is one WsprDaemon server for the consensus tests: it counts 2024-01-01 as count and serves
// testdata/<file> for the day; asked records what reached it.
type voter struct {
	srv   *httptest.Server
	mu    sync.Mutex
	asked []string
}

func newVoter(t *testing.T, count, file string) *voter {
	t.Helper()
	body, err := os.ReadFile("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	v := &voter{}
	v.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		v.mu.Lock()
		defer v.mu.Unlock()
		switch {
		case strings.Contains(q, "GROUP BY d"):
			v.asked = append(v.asked, "month")
			w.Write([]byte("2024-01-01\t" + count + "\n"))
		case strings.HasPrefix(q, "SELECT count() "):
			v.asked = append(v.asked, "count")
			w.Write([]byte(count + "\n"))
		default:
			v.asked = append(v.asked, "download")
			w.Write(body)
		}
	}))
	t.Cleanup(v.srv.Close)
	return v
}

func (v *voter) log() string { v.mu.Lock(); defer v.mu.Unlock(); return strings.Join(v.asked, ",") }

// planConsensus is what main does before a -consensus run: plan, count on every server, decide.
func planConsensus(t *testing.T, f *fetcher, dest string) ([]day, string) {
	t.Helper()
	todo, olds, err := refetchPlan(dest, []string{"spots"}, "2024-01-01", time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	agr, err := f.agreements(context.Background(), &out, todo)
	if err != nil {
		t.Fatal(err)
	}
	fetch, use := consensusPlan(&out, todo, olds, agr)
	f.replacing, f.consensus = olds, use
	return fetch, out.String()
}

// Our copy came from the server the other two outvote: it is replaced by the copy they agree on,
// fetched from one of them, although that copy lacks a row of ours. The old copy is kept with every
// server's count, and the new record says how it was chosen.
func TestConsensusReplacesOursWithTheAgreedCopy(t *testing.T) {
	dest := t.TempDir()
	p, _ := archived(t, dest, "spots-gone.parquet") // 20 rows, one of them not in spots.parquet
	oldSum := sha(t, p)
	a, b, odd := newVoter(t, "25", "spots.parquet"), newVoter(t, "25", "spots.parquet"), newVoter(t, "20", "spots-gone.parquet")
	f, _ := newFetcher(t, a.srv.URL, odd.srv.URL, b.srv.URL)
	fetch, out := planConsensus(t, f, dest)
	if len(fetch) != 1 || !strings.Contains(out, "ours 20") || !strings.Contains(out, "agreed 25") || !strings.Contains(out, "fetch, +5 rows") {
		t.Fatalf("plan %v:\n%s", fetch, out)
	}
	f.next = 1 // the outvoted server is next in rotation: it must still not be asked
	got, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	if err != nil {
		t.Fatalf("not replaced: %v", err)
	}
	if got.Rows != 25 || sha(t, p) != got.SHA256 {
		t.Fatalf("new file %+v", got)
	}
	if odd.log() != "month" {
		t.Errorf("the outvoted server was asked %q; want only its count", odd.log())
	}
	if a.log()+b.log() != "month,downloadmonth" && a.log()+b.log() != "monthmonth,download" {
		t.Errorf("agreeing servers asked %q and %q; want each counted once and one download", a.log(), b.log())
	}
	var side FetchRecord
	raw, _ := os.ReadFile(p + ".fetch.json")
	if json.Unmarshal(raw, &side) != nil || side.Consensus == nil || side.Consensus.Agreed != 25 ||
		side.Consensus.Lacks != 1 || len(side.Consensus.Agreeing) != 2 || len(side.Consensus.Counts) != 3 {
		t.Fatalf("record %s", raw)
	}
	if side.Replaces == nil || side.Replaces.SHA256 != oldSum || sha(t, filepath.Join(dest, side.Replaces.File)) != oldSum {
		t.Fatalf("replaces %+v", side.Replaces)
	}
	metas, _ := filepath.Glob(filepath.Join(dest, "history", "spots", "*.parquet.meta.json"))
	if len(metas) != 1 {
		t.Fatalf("metas %v", metas)
	}
	var m keptMeta
	mb, _ := os.ReadFile(metas[0])
	json.Unmarshal(mb, &m)
	if !strings.Contains(m.Reason, "-consensus") || !strings.Contains(m.Reason, "lacks 1 of its rows") || !strings.Contains(m.Reason, "agree on 25 rows") {
		t.Errorf("reason %q", m.Reason)
	}
}

// With no two servers agreeing nothing is fetched, and the day is named.
func TestConsensusFetchesNothingWhereNoTwoAgree(t *testing.T) {
	dest := t.TempDir()
	p, _ := archived(t, dest, "spots-gone.parquet")
	before := sha(t, p)
	x, y, z := newVoter(t, "25", "spots.parquet"), newVoter(t, "20", "spots.parquet"), newVoter(t, "30", "spots.parquet")
	f, _ := newFetcher(t, x.srv.URL, y.srv.URL, z.srv.URL)
	fetch, out := planConsensus(t, f, dest)
	if len(fetch) != 0 || !strings.Contains(out, "no two servers agree: kept") {
		t.Fatalf("plan %v:\n%s", fetch, out)
	}
	if sha(t, p) != before || x.log()+y.log()+z.log() != "monthmonthmonth" {
		t.Errorf("file changed or more was asked: %q %q %q", x.log(), y.log(), z.log())
	}
}

// Our copy already is the agreed one: nothing to do.
func TestConsensusLeavesTheAgreedCopy(t *testing.T) {
	dest := t.TempDir()
	archived(t, dest, "spots.parquet") // 25 rows, recorded from wd10
	a, b, odd := newVoter(t, "25", "spots.parquet"), newVoter(t, "25", "spots.parquet"), newVoter(t, "20", "spots-gone.parquet")
	f, _ := newFetcher(t, a.srv.URL, b.srv.URL, odd.srv.URL)
	// The record names wd10; make the first server answer as wd10 does.
	f.servers[0].base = strings.Replace(a.srv.URL, "127.0.0.1", "localhost", 1)
	rec := filepath.Join(dest, "spots", "2024-01-01.parquet.fetch.json")
	var r FetchRecord
	raw, _ := os.ReadFile(rec)
	json.Unmarshal(raw, &r)
	r.Server = "localhost"
	writeRecord(rec, r)
	fetch, out := planConsensus(t, f, dest)
	if len(fetch) != 0 || !strings.Contains(out, "ours is the agreed copy") {
		t.Fatalf("plan %v:\n%s", fetch, out)
	}
}

// Ours from a server outvoted but holding the agreed count is still fetched: the count alone does not
// make it the agreed copy.
func TestConsensusFetchesOursFromAnOutvotedServerOfTheSameCount(t *testing.T) {
	agr := decide(map[string]int64{"wd10.wsprdaemon.org": 25, "wd20.wsprdaemon.org": 20, "wd30.wsprdaemon.org": 25}, time.Now())
	var out bytes.Buffer
	d := day{"spots", "2024-01-01", "x"}
	fetch, _ := consensusPlan(&out, []day{d}, map[string]FetchRecord{"spots 2024-01-01": {Rows: 25, Server: "wd20.wsprdaemon.org"}},
		map[string]agreement{"spots 2024-01-01": agr})
	if len(fetch) != 1 {
		t.Fatalf("not fetched:\n%s", out.String())
	}
}

// An answer from an agreeing server that is not the agreed count is not the agreed copy: kept.
func TestConsensusRefusesAnAnswerOfAnotherCount(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-first20.parquet")
	before := sha(t, p)
	a := newVoter(t, "20", "spots.parquet") // counts 20, serves 25
	f, _ := newFetcher(t, a.srv.URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	f.consensus = map[string]agreement{"spots 2024-01-01": {Counts: map[string]int64{serverName(a.srv.URL): 20, "b": 20, "c": 25},
		Agreed: 20, Servers: []string{serverName(a.srv.URL), "b"}, Found: true, CountedAt: time.Now()}}
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	if !errors.Is(err, errNoServer) || !strings.Contains(err.Error(), "not the 20 the agreeing servers count") {
		t.Fatalf("err = %v", err)
	}
	if sha(t, p) != before {
		t.Error("the file changed")
	}
	if _, err := os.Stat(filepath.Join(dest, "history")); err == nil {
		t.Error("something was kept for a day not replaced")
	}
}

// A copy holding more than the agreed count (the server changed since the count) is not taken, and
// the other agreeing server is asked for it.
func TestConsensusAsksTheOtherAgreeingServerAfterAnotherCount(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots.parquet")                                                   // ours: 25 rows
	grown, exact := newVoter(t, "20", "spots.parquet"), newVoter(t, "20", "spots-first20.parquet") // agreed: 20
	f, _ := newFetcher(t, grown.srv.URL, exact.srv.URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	f.consensus = map[string]agreement{"spots 2024-01-01": {Agreed: 20, Found: true, CountedAt: time.Now(),
		Servers: []string{serverName(grown.srv.URL), serverName(exact.srv.URL)}}}
	got, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	if err != nil || got.Rows != 20 || got.Server != host(exact.srv.URL) {
		t.Fatalf("got %+v, %v", got, err)
	}
	if grown.log() != "download" {
		t.Errorf("the grown server was asked %q", grown.log())
	}
}

// The agreed copy with our size and rows but other bytes is not put in place: the loader knows a
// replaced day only by its size or rows changing.
func TestConsensusRefusesACopyTheLoaderCouldNotTellApart(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-reingested.parquet") // 25 rows, other bytes than spots.parquet
	body, _ := os.ReadFile("testdata/spots.parquet")
	if int64(len(body)) != rec.Bytes {
		t.Fatalf("the fixtures differ in size (%d, %d): nothing planted", len(body), rec.Bytes)
	}
	before := sha(t, p)
	a := newVoter(t, "25", "spots.parquet")
	f, _ := newFetcher(t, a.srv.URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	f.consensus = map[string]agreement{"spots 2024-01-01": {Agreed: 25, Servers: []string{serverName(a.srv.URL)}, Found: true, CountedAt: time.Now()}}
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	var ke keptError
	if !errors.As(err, &ke) || !strings.Contains(err.Error(), "could not tell them apart") || sha(t, p) != before {
		t.Fatalf("err = %v", err)
	}
}

// The same, against the copy the file on disk replaced (not loaded yet): ours is first20 now, but the
// load log may still hold a copy of the agreed copy's size and rows.
func TestConsensusRefusesACopyLikeTheOneOursReplaced(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots-first20.parquet")
	re, _ := os.ReadFile("testdata/spots-reingested.parquet") // 25 rows, the size of spots.parquet
	rec.Replaces = &Replaced{File: "history/spots/x.parquet.kept", Bytes: int64(len(re)), Rows: 25, SHA256: "other"}
	a := newVoter(t, "25", "spots.parquet")
	f, _ := newFetcher(t, a.srv.URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	f.consensus = map[string]agreement{"spots 2024-01-01": {Agreed: 25, Servers: []string{serverName(a.srv.URL)}, Found: true, CountedAt: time.Now()}}
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	var ke keptError
	if !errors.As(err, &ke) || !strings.Contains(err.Error(), "could not tell them apart") {
		t.Fatalf("err = %v", err)
	}
}

// The agreed copy is our file byte for byte: the day is done, nothing replaced, nothing kept.
func TestConsensusTakesAnIdenticalCopyAsDone(t *testing.T) {
	dest := t.TempDir()
	p, rec := archived(t, dest, "spots.parquet")
	a := newVoter(t, "25", "spots.parquet")
	f, _ := newFetcher(t, a.srv.URL)
	f.replacing = map[string]FetchRecord{"spots 2024-01-01": rec}
	f.consensus = map[string]agreement{"spots 2024-01-01": {Agreed: 25, Servers: []string{serverName(a.srv.URL)}, Found: true, CountedAt: time.Now()}}
	got, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p)
	if err != nil || got.SHA256 != rec.SHA256 {
		t.Fatalf("got %+v, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(dest, "history")); err == nil {
		t.Error("something was kept for a day not replaced")
	}
}
