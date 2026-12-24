package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
)

var window = regexp.MustCompile(`time >= '([^']+)' AND time < '([^']+)'`)

// fakeServer answers each piece with rows timed inside the window it was asked for. The
// answer function may replace a given request's body.
type fakeServer struct {
	mu       sync.Mutex
	requests []string // "from|to" of each rows request, in order
	counts   int      // count requests answered
	answer   func(n int, from, to string) (status int, header http.Header, body string)
	count    func(from string) string // the count answer; default "3", the rows rowsFor makes
	days     string                   // the grouped day-count answer
}

func (s *fakeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m := window.FindStringSubmatch(r.URL.Query().Get("query"))
	if m == nil {
		http.Error(w, "no window", 400)
		return
	}
	if strings.Contains(r.URL.Query().Get("query"), "GROUP BY d") {
		s.mu.Lock()
		s.counts++
		s.mu.Unlock()
		io.WriteString(w, s.days)
		return
	}
	if strings.Contains(r.URL.Query().Get("query"), "count()") {
		s.mu.Lock()
		s.counts++
		s.mu.Unlock()
		c := "3"
		if s.count != nil {
			c = s.count(m[1])
		}
		io.WriteString(w, c+"\n")
		return
	}
	s.mu.Lock()
	s.requests = append(s.requests, m[1]+"|"+m[2])
	n := len(s.requests)
	s.mu.Unlock()
	status, header, body := http.StatusOK, http.Header{}, rowsFor(m[1], 3)
	if s.answer != nil {
		status, header, body = s.answer(n, m[1], m[2])
	}
	for k, v := range header {
		w.Header()[k] = v
	}
	w.WriteHeader(status)
	io.WriteString(w, body)
}

// rowsFor makes n rows timed at the start of a window.
func rowsFor(from string, n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, `{"id":%d,"t":"%s","rx_sign":"K1ABC","rx_loc":"FN42","snr":-10,"frequency":14097050,"tx_sign":"W1XYZ","tx_loc":"FN31","power":23,"drift":0,"distance":100,"azimuth":10,"version":"","code":1}`+"\n", i, from)
	}
	return b.String()
}

// sent returns a copy of the request log, taken under the lock.
func (s *fakeServer) sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...)
}

func newFetcher(url string, chunk int) *fetcher {
	return &fetcher{client: &http.Client{Timeout: 5 * time.Second}, endpoint: url, delay: 0, chunkHours: chunk}
}

var day = time.Date(2025, 9, 26, 0, 0, 0, 0, time.UTC)

func readDay(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimRight(string(b), "\n"), "\n")
}

// leftovers lists anything in the day's folder besides the published file.
func leftovers(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	filepath.Walk(root, func(p string, fi os.FileInfo, err error) error {
		receipt := filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(p)))) == "receipts" && strings.HasSuffix(p, ".receipt.json")
		if err == nil && !fi.IsDir() && !strings.HasSuffix(p, ".jsonl.gz") && fi.Name() != common.ArrivalFile && !receipt {
			out = append(out, filepath.Base(p))
		}
		return nil
	})
	return out
}

func TestDayInFourPieces(t *testing.T) {
	s := &fakeServer{}
	ts := httptest.NewServer(s)
	defer ts.Close()
	root := t.TempDir()
	rows, size, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"2025-09-26 00:00:00|2025-09-26 06:00:00",
		"2025-09-26 06:00:00|2025-09-26 12:00:00",
		"2025-09-26 12:00:00|2025-09-26 18:00:00",
		"2025-09-26 18:00:00|2025-09-27 00:00:00",
	}
	if strings.Join(s.sent(), ",") != strings.Join(want, ",") {
		t.Fatalf("requests:\n%v\nwant\n%v", s.sent(), want)
	}
	if rows != 12 || size <= 0 {
		t.Fatalf("rows %d size %d", rows, size)
	}
	lines := readDay(t, dayPath(root, day))
	if len(lines) != 12 || !strings.Contains(lines[0], "00:00:00") || !strings.Contains(lines[11], "18:00:00") {
		t.Fatalf("day file holds %d lines, first %q last %q", len(lines), lines[0], lines[len(lines)-1])
	}
	if l := leftovers(t, root); len(l) != 0 {
		t.Fatalf("left behind: %v", l)
	}
	// The lake's receipt names the bytes on disk, their rows, and the day (IONIS-LAKE-0010).
	recs, _ := filepath.Glob(filepath.Join(root, "receipts", "*", "*", "*.wspr.live.26.jsonl.gz.receipt.json"))
	if len(recs) != 1 {
		t.Fatalf("receipts: %v", recs)
	}
	var rec struct {
		Source    string         `json:"source"`
		Partition map[string]int `json:"partition"`
		Precision string         `json:"fetched_at_precision"`
		Files     []struct {
			Name   string `json:"name"`
			Bytes  int64  `json:"bytes"`
			SHA256 string `json:"sha256"`
			Rows   int64  `json:"rows"`
		} `json:"files"`
	}
	rb, _ := os.ReadFile(recs[0])
	if err := json.Unmarshal(rb, &rec); err != nil {
		t.Fatal(err)
	}
	body, _ := os.ReadFile(dayPath(root, day))
	sum := sha256.Sum256(body)
	if rec.Source != "wspr.live" || rec.Partition["year"] != 2025 || rec.Partition["month"] != 9 || rec.Partition["day"] != 26 ||
		rec.Precision != "microsecond" || len(rec.Files) != 1 || rec.Files[0].Name != "26.jsonl.gz" ||
		rec.Files[0].Bytes != int64(len(body)) || rec.Files[0].SHA256 != hex.EncodeToString(sum[:]) || rec.Files[0].Rows != 12 {
		t.Fatalf("receipt %s", rb)
	}
	// Its arrival is recorded beside it, with the size it has on disk (#78:A3).
	tsv, _ := os.ReadFile(filepath.Join(filepath.Dir(dayPath(root, day)), common.ArrivalFile))
	if ln := strings.Split(string(tsv), "\n"); len(ln) != 3 || !strings.HasPrefix(ln[1], filepath.Base(dayPath(root, day))+"\t"+strconv.FormatInt(size, 10)+"\t") {
		t.Fatalf("fetched.tsv:\n%s", tsv)
	}
}

// The failure that was saved as complete five times: a 200 whose body ends in ClickHouse's
// mid-stream exception. It must fail, retry, and leave no day file while it keeps failing.
func TestServerStoppedMidAnswerIsNotADay(t *testing.T) {
	s := &fakeServer{answer: func(n int, from, to string) (int, http.Header, string) {
		if strings.HasPrefix(from, "2025-09-26 12") {
			return 200, nil, rowsFor(from, 2) + "__exception__\r\nsgadzwmxzojpdgjc\r\nCode: 159. DB::Exception: Timeout exceeded: elapsed 15082.770 ms, maximum: 15000.000 ms. (TIMEOUT_EXCEEDED)\n"
		}
		return 200, nil, rowsFor(from, 3)
	}}
	ts := httptest.NewServer(s)
	defer ts.Close()
	root := t.TempDir()
	_, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 0)
	if err == nil || !strings.Contains(err.Error(), "not a JSON row") {
		t.Fatalf("want a not-a-JSON-row failure, got %v", err)
	}
	if _, statErr := os.Stat(dayPath(root, day)); statErr == nil {
		t.Fatal("a truncated day was published")
	}
	if l := leftovers(t, root); len(l) != 0 {
		t.Fatalf("left behind: %v", l)
	}
	// Two good pieces, then the bad one three times; the last piece is never asked for.
	if len(s.sent()) != 2+attempts {
		t.Fatalf("%d requests: %v", len(s.sent()), s.sent())
	}
}

func TestRetryRecoversThePiece(t *testing.T) {
	s := &fakeServer{answer: func(n int, from, to string) (int, http.Header, string) {
		if n == 2 {
			return 200, nil, rowsFor(from, 1) + "__exception__\r\nx\r\nCode: 159.\n"
		}
		return 200, nil, rowsFor(from, 3)
	}}
	ts := httptest.NewServer(s)
	defer ts.Close()
	root := t.TempDir()
	rows, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 0)
	if err != nil {
		t.Fatal(err)
	}
	// The failed piece's one row must not survive into the day.
	if lines := readDay(t, dayPath(root, day)); rows != 12 || len(lines) != 12 {
		t.Fatalf("rows %d, lines %d", rows, len(lines))
	}
}

func TestRowOutsideThePieceFails(t *testing.T) {
	s := &fakeServer{answer: func(n int, from, to string) (int, http.Header, string) {
		return 200, nil, rowsFor(to, 1) // timed at the window's exclusive end
	}}
	ts := httptest.NewServer(s)
	defer ts.Close()
	_, _, err := newFetcher(ts.URL, 24).fetchDay(context.Background(), t.TempDir(), day, 0)
	if err == nil || !strings.Contains(err.Error(), "outside") {
		t.Fatalf("want an outside-the-window failure, got %v", err)
	}
}

func TestHeaderExceptionFails(t *testing.T) {
	s := &fakeServer{answer: func(n int, from, to string) (int, http.Header, string) {
		return 200, http.Header{"X-Clickhouse-Exception-Code": {"159"}}, ""
	}}
	ts := httptest.NewServer(s)
	defer ts.Close()
	_, _, err := newFetcher(ts.URL, 24).fetchDay(context.Background(), t.TempDir(), day, 0)
	if err == nil || !strings.Contains(err.Error(), "ClickHouse exception 159") {
		t.Fatalf("got %v", err)
	}
}

func TestRetryAfterClamp(t *testing.T) {
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	for raw, want := range map[string]time.Duration{
		"5":    time.Minute,
		"120":  2 * time.Minute,
		"9999": time.Hour,
		now.Add(10 * time.Minute).Format(http.TimeFormat): 10 * time.Minute,
		"10000000000":                time.Hour, // overflows time.Duration if multiplied first
		"99999999999999999999999999": time.Hour, // too long to parse: the longest wait
	} {
		got, ok := retryAfter(raw, now)
		if !ok || got != want {
			t.Errorf("%q: got %v %v, want %v", raw, got, ok, want)
		}
	}
	for _, raw := range []string{"", "soon"} {
		if _, ok := retryAfter(raw, now); ok {
			t.Errorf("%q read as a wait", raw)
		}
	}
}

func Test429RetryAfterIsCarried(t *testing.T) {
	s := &fakeServer{answer: func(n int, from, to string) (int, http.Header, string) {
		return 429, http.Header{"Retry-After": {"300"}}, "slow down"
	}}
	ts := httptest.NewServer(s)
	defer ts.Close()
	var buf strings.Builder
	_, err := fetchPiece(context.Background(), &http.Client{}, ts.URL, day, day.Add(time.Hour), &buf)
	re, ok := err.(*restError)
	if !ok || re.rest != 5*time.Minute {
		t.Fatalf("got %#v", err)
	}
}

// A Retry-After on the last attempt still holds for the next request, whichever day it is.
func TestRetryAfterOutlivesTheLastAttempt(t *testing.T) {
	s := &fakeServer{answer: func(n int, from, to string) (int, http.Header, string) {
		return 429, http.Header{"Retry-After": {"300"}}, "slow down"
	}}
	ts := httptest.NewServer(s)
	defer ts.Close()
	f := newFetcher(ts.URL, 24)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err := f.fetchDay(ctx, t.TempDir(), day, 0)
	if err == nil {
		t.Fatal("want a failure")
	}
	if len(s.sent()) != 1 {
		t.Fatalf("asked again %d times inside a 300 s Retry-After", len(s.sent())-1)
	}
	if until := time.Until(f.notBefore); until < 4*time.Minute {
		t.Fatalf("cooldown not kept: %v left", until)
	}
}

// A rerun straight after a Retry-After waits it out: the time is kept on disk.
func TestRetryAfterKeptAcrossRuns(t *testing.T) {
	path := notBeforePath(t.TempDir(), "https://x")
	a := &fetcher{endpoint: "https://x", statePath: path, notBefore: time.Now().Add(20 * time.Minute)}
	if err := a.saveNotBefore(); err != nil {
		t.Fatal(err)
	}
	b := &fetcher{endpoint: "https://x", statePath: path}
	if err := b.loadNotBefore(); err != nil {
		t.Fatal(err)
	}
	if until := time.Until(b.notBefore); until < 19*time.Minute {
		t.Fatalf("rerun would wait only %v", until)
	}
	c := &fetcher{endpoint: "https://other", statePath: path}
	c.loadNotBefore()
	if !c.notBefore.IsZero() {
		t.Fatal("another endpoint's wait applied")
	}
}

func TestReclaimRemovesOnlyStaging(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "2025", "09")
	os.MkdirAll(dir, 0o755)
	keep := []string{"26.jsonl.gz", "notes.partial"}
	nested := filepath.Join(root, "other", "2025", "09")
	os.MkdirAll(nested, 0o755)
	os.WriteFile(filepath.Join(nested, "26.jsonl.gz.piece-9"), []byte("x"), 0o644)
	defer func() {
		if _, err := os.Stat(filepath.Join(nested, "26.jsonl.gz.piece-9")); err != nil {
			t.Error("a nested archive's staging file was removed")
		}
	}()
	drop := []string{"26.jsonl.gz.partial", "26.jsonl.gz.partial-123", "26.jsonl.gz.piece-456"}
	for _, n := range append(keep, drop...) {
		os.WriteFile(filepath.Join(dir, n), []byte("x"), 0o644)
	}
	reclaim(root)
	for _, n := range keep {
		if _, err := os.Stat(filepath.Join(dir, n)); err != nil {
			t.Errorf("%s removed", n)
		}
	}
	for _, n := range drop {
		if _, err := os.Stat(filepath.Join(dir, n)); err == nil {
			t.Errorf("%s left", n)
		}
	}
}

// The wait file keeps the host, never a path or credentials in the URL.
func TestWaitFileHoldsHostOnly(t *testing.T) {
	root := t.TempDir()
	ep := "https://user:secret@db1.example.org/some/path"
	f := &fetcher{endpoint: ep, statePath: notBeforePath(root, ep), notBefore: time.Now().Add(time.Minute)}
	if err := f.saveNotBefore(); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(f.statePath)
	if strings.Contains(string(data), "secret") || strings.Contains(string(data), "/some") || !strings.HasPrefix(string(data), "db1.example.org ") {
		t.Fatalf("wait file holds %q", data)
	}
	g := &fetcher{endpoint: "https://db1.example.org", statePath: notBeforePath(root, "https://db1.example.org")}
	if err := g.loadNotBefore(); err != nil || g.notBefore.IsZero() {
		t.Fatalf("same host did not see the wait: %v", err)
	}
}

func TestEndpointHostOneSpelling(t *testing.T) {
	for _, ep := range []string{"https://db1.wspr.live", "https://DB1.wspr.live:443", "https://db1.wspr.live/"} {
		if h := endpointHost(ep); h != "db1.wspr.live" {
			t.Errorf("%s -> %s", ep, h)
		}
	}
	if h := endpointHost("https://db1.wspr.live:8443"); h != "db1.wspr.live:8443" {
		t.Errorf("non-default port dropped: %s", h)
	}
}

// A piece cut short with no exception text at all (a clean end at a line boundary) is
// refused by the count asked for first.
func TestCleanCutIsRefusedByTheCount(t *testing.T) {
	s := &fakeServer{answer: func(n int, from, to string) (int, http.Header, string) {
		if strings.HasPrefix(from, "2025-09-26 06") {
			return 200, nil, rowsFor(from, 2) // the count says 3
		}
		return 200, nil, rowsFor(from, 3)
	}}
	ts := httptest.NewServer(s)
	defer ts.Close()
	root := t.TempDir()
	_, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 0)
	if err == nil || !strings.Contains(err.Error(), "not the whole window") {
		t.Fatalf("want a not-the-whole-window failure, got %v", err)
	}
	if _, statErr := os.Stat(dayPath(root, day)); statErr == nil {
		t.Fatal("a short day was published")
	}
	if l := leftovers(t, root); len(l) != 0 {
		t.Fatalf("left behind: %v", l)
	}
}

// A window still filling can gain rows between the count and the rows: more is accepted
// there, and only there. A closed window must match exactly.
func TestRowsBeyondTheCount(t *testing.T) {
	s := &fakeServer{count: func(string) string { return "2" }}
	ts := httptest.NewServer(s)
	defer ts.Close()
	today := time.Now().UTC().Truncate(24 * time.Hour)
	rows, _, err := newFetcher(ts.URL, 24).fetchDay(context.Background(), t.TempDir(), today, 0)
	if err != nil || rows != 3 {
		t.Fatalf("filling window: rows %d, err %v", rows, err)
	}
	_, _, err = newFetcher(ts.URL, 24).fetchDay(context.Background(), t.TempDir(), day, 0)
	if err == nil || !strings.Contains(err.Error(), "not the whole window") {
		t.Fatalf("closed window with rows beyond its count: got %v", err)
	}
}

// A count that is not a number (an exception in its place) fails the piece.
func TestCountNotANumberFails(t *testing.T) {
	s := &fakeServer{count: func(string) string { return "Code: 159. DB::Exception" }}
	ts := httptest.NewServer(s)
	defer ts.Close()
	_, _, err := newFetcher(ts.URL, 24).fetchDay(context.Background(), t.TempDir(), day, 0)
	if err == nil || !strings.Contains(err.Error(), "not a number") {
		t.Fatalf("got %v", err)
	}
	if len(s.sent()) != 0 {
		t.Fatal("rows asked for after a bad count")
	}
}

// writeDay puts a day file of n rows on disk, as a run would have left it.
func writeDay(t *testing.T, root string, d time.Time, n int) {
	t.Helper()
	p := dayPath(root, d)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	io.WriteString(gz, rowsFor(d.Format(time.DateTime), n))
	gz.Close()
	f.Close()
}

// Spots keep reaching wspr.live days after their day ends. A file one row short of the
// server's count is fetched again; equal, fewer on the server, and not on disk are not.
func TestADayThatGrewIsFetchedAgain(t *testing.T) {
	root := t.TempDir()
	d1, d2, d3, d4 := day, day.AddDate(0, 0, 1), day.AddDate(0, 0, 2), day.AddDate(0, 0, 3)
	writeDay(t, root, d1, 3) // the server now has 4: one arrived late
	writeDay(t, root, d2, 3) // equal
	writeDay(t, root, d3, 3) // the server has 2: never re-fetched to a smaller file
	s := &fakeServer{days: "2025-09-26\t4\n2025-09-27\t3\n2025-09-28\t2\n2025-09-29\t9\n"}
	ts := httptest.NewServer(s)
	defer ts.Close()
	got, err := newFetcher(ts.URL, 6).grown(context.Background(), root, d1, d4.AddDate(0, 0, 1), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !got[0].Day.Equal(d1) || got[0].Have != 3 {
		t.Errorf("grown %v, want only %s", got, d1.Format(time.DateOnly))
	}
	if s.counts != 1 || len(s.sent()) != 0 {
		t.Errorf("%d count requests and %d row requests, want one grouped count and nothing else", s.counts, len(s.sent()))
	}
}

func TestDayCountsThatAreNotDayCountsAreRefused(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 3)
	for name, answer := range map[string]string{
		"not a number":       "2025-09-26\tlots\n",
		"not a date":         "Sept 26\t4\n",
		"outside the window": "2025-10-26\t4\n",
		"a cut answer":       "2025-09-26\t4\n__exception__\nCode: 159\n",
	} {
		s := &fakeServer{days: answer}
		ts := httptest.NewServer(s)
		if _, err := newFetcher(ts.URL, 6).grown(context.Background(), root, day, day.AddDate(0, 0, 1), 0); err == nil {
			t.Errorf("%s: accepted %q", name, answer)
		}
		ts.Close()
	}
}

// Late spots trickle into many days at once; one night re-fetches only the days furthest
// behind, up to the limit, so a day the source caught up on late goes first and the load stays
// bounded. Equal gaps go oldest first.
func TestGrownDaysAreCappedFurthestBehindFirst(t *testing.T) {
	root := t.TempDir()
	var answer strings.Builder
	for i, gap := range []int{1, 5, 2, 9, 5} {
		d := day.AddDate(0, 0, i)
		writeDay(t, root, d, 3)
		fmt.Fprintf(&answer, "%s\t%d\n", d.Format(time.DateOnly), 3+gap)
	}
	s := &fakeServer{days: answer.String()}
	ts := httptest.NewServer(s)
	defer ts.Close()
	got, err := newFetcher(ts.URL, 6).grown(context.Background(), root, day, day.AddDate(0, 0, 5), 3)
	if err != nil {
		t.Fatal(err)
	}
	want := []time.Time{day.AddDate(0, 0, 3), day.AddDate(0, 0, 1), day.AddDate(0, 0, 4)} // 9, then the two 5s, older first
	if len(got) != len(want) {
		t.Fatalf("grown %v, want %v", got, want)
	}
	for i := range want {
		if !got[i].Day.Equal(want[i]) || got[i].Have != 3 {
			t.Errorf("grown[%d] = %s (have %d), want %s", i, got[i].Day.Format(time.DateOnly), got[i].Have, want[i].Format(time.DateOnly))
		}
	}
}

// A file this machine cannot read is skipped, never a reason to stop the night's download.
// A file that reads but is damaged (not gzip, or cut short) is queued: a re-fetch repairs it.
func TestAnUnreadableFileIsSkipped(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 3)
	notGzip := dayPath(root, day.AddDate(0, 0, 1))
	if err := os.WriteFile(notGzip, []byte("not gzip"), 0o644); err != nil {
		t.Fatal(err)
	}
	cut := writeRaw(t, root, day.AddDate(0, 0, 2), rowsFor(day.Format(time.DateTime), 3))
	b, _ := os.ReadFile(cut)
	os.WriteFile(cut, b[:len(b)-12], 0o644)
	locked := dayPath(root, day.AddDate(0, 0, 3))
	writeDay(t, root, day.AddDate(0, 0, 3), 3)
	os.Chmod(locked, 0)
	defer os.Chmod(locked, 0o644)
	s := &fakeServer{days: "2025-09-26\t4\n2025-09-27\t9\n2025-09-28\t9\n2025-09-29\t9\n"}
	ts := httptest.NewServer(s)
	defer ts.Close()
	got, err := newFetcher(ts.URL, 6).grown(context.Background(), root, day, day.AddDate(0, 0, 4), 0)
	if err != nil {
		t.Fatal(err)
	}
	want := 3
	if os.Getuid() == 0 {
		want = 4 // root reads the locked file
	}
	if len(got) != want {
		t.Fatalf("grown %v: want the grown day and both damaged days", got)
	}
	for _, g := range got {
		if g.Day.Equal(day.AddDate(0, 0, 3)) && os.Getuid() != 0 {
			t.Errorf("the unreadable day was queued: %v", g)
		}
		if g.Day.Equal(day.AddDate(0, 0, 1)) && g.Have != 0 {
			t.Errorf("not-gzip day queued holding %d rows, want 0", g.Have)
		}
	}
}

// One row that is not a spot does not hide the spots after it: each is still compared.
func TestSpotsAfterABadRowAreCompared(t *testing.T) {
	root := t.TempDir()
	tail := strings.Replace(rowsFor(day.Format(time.DateTime), 1), `"id":0`, `"id":77`, 1)
	live := writeRaw(t, root, day, rowsFor(day.Format(time.DateTime), 2)+"__exception__\n"+tail)
	before := sha(t, live)
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	_, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 3)
	if err == nil || !strings.Contains(err.Error(), "lacks 1 spots") {
		t.Fatalf("spot 77, after the bad row, was dropped: %v", err)
	}
	if sha(t, live) != before {
		t.Error("the file changed")
	}
}

// The server can drop rows between the count and the fetch: a re-fetch with fewer rows
// than the file on disk never replaces it.
func TestARefetchNeverShrinksTheFile(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 20)
	before := readDay(t, dayPath(root, day))
	s := &fakeServer{} // 3 rows a piece, 12 a day
	ts := httptest.NewServer(s)
	defer ts.Close()
	if _, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 20); err == nil {
		t.Fatal("a 12-row answer replaced a 20-row file")
	}
	if after := readDay(t, dayPath(root, day)); len(after) != len(before) {
		t.Errorf("file now %d rows, was %d", len(after), len(before))
	}
	if left := leftovers(t, root); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
}

func TestOversizedDayCountsAreRefused(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 3)
	s := &fakeServer{days: "2025-09-26\t4\n" + strings.Repeat("\n", 64<<10)}
	ts := httptest.NewServer(s)
	defer ts.Close()
	if _, err := newFetcher(ts.URL, 6).grown(context.Background(), root, day, day.AddDate(0, 0, 1), 0); err == nil {
		t.Error("an answer over the limit was read as a part")
	}
}

// More rows is not every row: a spot the server has dropped since the file was written
// must not leave the archive with the re-fetch.
func TestARefetchKeepsEverySpotTheFileHolds(t *testing.T) {
	root := t.TempDir()
	p := dayPath(root, day)
	writeDay(t, root, day, 3) // ids 0, 1, 2: each piece of the answer holds them
	s := &fakeServer{}
	ts := httptest.NewServer(s)
	defer ts.Close()
	if _, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 3); err != nil {
		t.Fatalf("an answer holding every id was refused: %v", err)
	}

	f, err := os.Create(p) // now a file holding id 77, which the server no longer has
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	io.WriteString(gz, strings.Replace(rowsFor(day.Format(time.DateTime), 1), `"id":0`, `"id":77`, 1))
	gz.Close()
	f.Close()
	_, _, err = newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 1)
	if err == nil || !strings.Contains(err.Error(), "lacks 1 spots") {
		t.Fatalf("the file's spot 77 was dropped: %v", err)
	}
	if got := readDay(t, p); len(got) != 1 || !strings.Contains(got[0], `"id":77`) {
		t.Errorf("the file changed: %v", got)
	}
}

// No older file on disk: nothing to compare, so nothing is asked.
func TestNoFilesNoCountRequest(t *testing.T) {
	s := &fakeServer{days: "2025-09-26\t4\n"}
	ts := httptest.NewServer(s)
	defer ts.Close()
	got, err := newFetcher(ts.URL, 6).grown(context.Background(), t.TempDir(), day, day.AddDate(0, 0, 30), 0)
	if err != nil || len(got) != 0 || s.counts != 0 {
		t.Errorf("grown %v, %v, %d requests: want nothing asked", got, err, s.counts)
	}
}

// ClickHouse may send a 64-bit id quoted; both forms are the same spot.
func TestQuotedAndPlainIDsAreTheSameSpot(t *testing.T) {
	dir := t.TempDir()
	plain, quoted := filepath.Join(dir, "plain"), filepath.Join(dir, "quoted")
	os.WriteFile(plain, []byte(`{"id":13845390295,"t":"x"}`+"\n"), 0o644)
	os.WriteFile(quoted, []byte(`{"id":"13845390295","t":"x"}`+"\n"), 0o644)
	var got []uint64
	for _, p := range []string{plain, quoted} {
		if err := eachID(context.Background(), p, false, func(id uint64) { got = append(got, id) }); err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 2 || got[0] != 13845390295 || got[1] != got[0] {
		t.Errorf("ids %v", got)
	}
}

// A row without a readable id fails that day, never the run: it is not a machine fault.
func TestABadIDFailsTheDayNotTheRun(t *testing.T) {
	p := filepath.Join(t.TempDir(), "piece")
	os.WriteFile(p, []byte(`{"id":"x","t":"x"}`+"\n"), 0o644)
	err := eachID(context.Background(), p, false, func(uint64) {})
	var le localError
	if err == nil || errors.As(err, &le) {
		t.Errorf("err %v: want a day failure, not a machine failure", err)
	}
}

// sha returns the SHA-256 of a file's bytes, as hex.
func sha(t *testing.T, p string) string {
	t.Helper()
	sum, _, err := hashFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return sum
}

// A re-fetch replaces the live file, and the copy it held stays in history/, byte for byte,
// with a record of what it was and why it was replaced.
func TestARefetchKeepsTheEarlierCopy(t *testing.T) {
	root := t.TempDir()
	live := dayPath(root, day)
	writeDay(t, root, day, 3)
	mod := time.Date(2025, 9, 27, 20, 3, 0, 0, time.UTC)
	if err := os.Chtimes(live, mod, mod); err != nil {
		t.Fatal(err)
	}
	before := sha(t, live)
	ts := httptest.NewServer(&fakeServer{}) // 3 rows a piece, 12 a day
	defer ts.Close()
	if _, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 3); err != nil {
		t.Fatal(err)
	}
	if got := readDay(t, live); len(got) != 12 {
		t.Errorf("live file holds %d rows, want the re-fetch's 12", len(got))
	}
	kept := filepath.Join(root, "history", "2025", "09", "26.20250927T200300Z."+before[:12]+".jsonl.gz.kept")
	if got := sha(t, kept); got != before {
		t.Errorf("kept copy %s differs from the file it replaced", kept)
	}
	b, err := os.ReadFile(strings.TrimSuffix(kept, ".kept") + ".meta.json")
	if err != nil {
		t.Fatal(err)
	}
	var m keptMeta
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(kept)
	if m.File != "history/2025/09/26.20250927T200300Z."+before[:12]+".jsonl.gz.kept" || m.Was != "2025/09/26.jsonl.gz" || m.Day != "2025-09-26" ||
		m.SHA256 != before || m.Bytes != fi.Size() || m.Rows == nil || *m.Rows != 3 || m.How != "hard link" || m.Modified != "2025-09-27T20:03:00Z" ||
		!strings.Contains(m.Reason, "grew past this copy's 3 rows") || !strings.Contains(m.Reason, "12 rows") {
		t.Errorf("meta %+v", m)
	}
}

// The settle window's nightly re-fetch replaces a file too, so it keeps the earlier copy the
// same way; a day fetched for the first time has nothing to keep.
func TestSettleRefetchKeepsAndANewDayKeepsNothing(t *testing.T) {
	root := t.TempDir()
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	f := newFetcher(ts.URL, 6)
	if _, _, err := f.fetchDay(context.Background(), root, day, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "history")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a first fetch made history/: %v", err)
	}
	old := time.Now().Add(-time.Hour)
	os.Chtimes(dayPath(root, day), old, old)
	if _, _, err := f.fetchDay(context.Background(), root, day, 0); err != nil {
		t.Fatal(err)
	}
	m, _ := filepath.Glob(filepath.Join(root, "history", "2025", "09", "26.*.jsonl.gz.kept"))
	j, _ := filepath.Glob(filepath.Join(root, "history", "2025", "09", "26.*.jsonl.gz.meta.json"))
	if len(m) != 1 || len(j) != 1 {
		t.Fatalf("kept %v, meta %v: want one of each", m, j)
	}
	b, _ := os.ReadFile(j[0])
	if !strings.Contains(string(b), "settle window") {
		t.Errorf("reason: %s", b)
	}
}

// If the earlier copy cannot be kept, the new one is not published: the live file stays as it
// was, nothing is left staged, and the error stops the run (a failure on this machine).
func TestNoKeepNoReplace(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the permission this plants")
	}
	root := t.TempDir()
	writeDay(t, root, day, 3)
	before := sha(t, dayPath(root, day))
	hist := filepath.Join(root, "history")
	if err := os.Mkdir(hist, 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(hist, 0o755)
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	_, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 3)
	var le localError
	if err == nil || !errors.As(err, &le) {
		t.Fatalf("got %v, want a local error that stops the run", err)
	}
	if got := sha(t, dayPath(root, day)); got != before {
		t.Error("the live file changed although its copy was not kept")
	}
	for _, p := range leftovers(t, filepath.Dir(dayPath(root, day))) {
		t.Errorf("left behind: %s", p)
	}
}

// A run stopped after keeping but before publishing finds its own link next time: accepted,
// and the record is written again. A different file under that name is refused.
func TestKeepingTwiceIsAcceptedOnlyForTheSameFile(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 3)
	k1, err := keepEarlier(context.Background(), root, day, "test")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := keepEarlier(context.Background(), root, day, "test")
	if err != nil || k2 != k1 {
		t.Fatalf("second keep: %q, %v", k2, err)
	}
	fi, _ := os.Stat(dayPath(root, day))
	if err := os.Remove(k1); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(k1, []byte("another file"), 0o644); err != nil {
		t.Fatal(err)
	}
	os.Chtimes(dayPath(root, day), fi.ModTime(), fi.ModTime())
	if _, err := keepEarlier(context.Background(), root, day, "test"); err == nil {
		t.Error("a different file under the kept name was accepted")
	}
}

// A copy that will not decompress is kept as it is, and the re-fetch still repairs the day: the
// record says the rows could not be counted.
func TestADamagedCopyIsKeptAndReplaced(t *testing.T) {
	root := t.TempDir()
	live := dayPath(root, day)
	os.MkdirAll(filepath.Dir(live), 0o755)
	if err := os.WriteFile(live, []byte("not gzip at all"), 0o644); err != nil {
		t.Fatal(err)
	}
	before := sha(t, live)
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	if _, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 0); err != nil {
		t.Fatalf("a damaged day was not repaired: %v", err)
	}
	if got := readDay(t, live); len(got) != 12 {
		t.Errorf("live file holds %d rows, want 12", len(got))
	}
	j, _ := filepath.Glob(filepath.Join(root, "history", "2025", "09", "26.*.jsonl.gz.meta.json"))
	if len(j) != 1 {
		t.Fatalf("meta %v", j)
	}
	b, _ := os.ReadFile(j[0])
	var m keptMeta
	json.Unmarshal(b, &m)
	if m.Rows != nil || m.RowsErr == "" || m.SHA256 != before {
		t.Errorf("meta %s", b)
	}
}

// Where a hard link is refused (protected hard links, another filesystem), the bytes are copied.
func TestARefusedLinkFallsBackToACopy(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 3)
	before := sha(t, dayPath(root, day))
	linkFile = func(string, string) error { return &os.LinkError{Op: "link", Err: syscall.EPERM} }
	defer func() { linkFile = os.Link }()
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	if _, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 3); err != nil {
		t.Fatal(err)
	}
	k, _ := filepath.Glob(filepath.Join(root, "history", "2025", "09", "26.*.jsonl.gz.kept"))
	if len(k) != 1 || sha(t, k[0]) != before {
		t.Fatalf("kept %v: want one copy with the old bytes", k)
	}
	b, _ := os.ReadFile(strings.TrimSuffix(k[0], ".kept") + ".meta.json")
	if !strings.Contains(string(b), `"how": "copy"`) {
		t.Errorf("meta %s", b)
	}
}

// Two copies of a day written in the same second keep apart: the name carries their digest.
func TestSameSecondCopiesKeepApart(t *testing.T) {
	root := t.TempDir()
	live := dayPath(root, day)
	mod := time.Date(2025, 9, 27, 20, 3, 0, 0, time.UTC)
	var kept []string
	for _, n := range []int{3, 4} {
		os.Remove(live) // a new copy is a new file, as a re-fetch's rename makes it
		writeDay(t, root, day, n)
		os.Chtimes(live, mod, mod)
		k, err := keepEarlier(context.Background(), root, day, "test")
		if err != nil {
			t.Fatal(err)
		}
		kept = append(kept, k)
	}
	if kept[0] == kept[1] {
		t.Fatalf("both copies kept as %s", kept[0])
	}
	if got := readDay(t, kept[0]); len(got) != 3 {
		t.Errorf("the first copy now holds %d rows", len(got))
	}
}

// A copy interrupted mid-way never sits at the kept name: only whole copies are published there.
func TestAFallbackCopyIsPublishedWhole(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 3)
	linkFile = func(string, string) error { return &os.LinkError{Op: "link", Err: syscall.EXDEV} }
	defer func() { linkFile = os.Link }()
	k, err := keepEarlier(context.Background(), root, day, "test")
	if err != nil {
		t.Fatal(err)
	}
	if sha(t, k) != sha(t, dayPath(root, day)) {
		t.Error("the copy differs")
	}
	left, _ := filepath.Glob(filepath.Join(filepath.Dir(k), ".kept-*"))
	if len(left) != 0 {
		t.Errorf("temporary files left: %v", left)
	}
}

// A run stopped after copying (no link possible) but before publishing finds its copy next time and
// reuses it, whatever the link says now.
func TestARetryReusesAnEarlierCopy(t *testing.T) {
	root := t.TempDir()
	writeDay(t, root, day, 3)
	linkFile = func(string, string) error { return &os.LinkError{Op: "link", Err: syscall.EXDEV} }
	defer func() { linkFile = os.Link }()
	k1, err := keepEarlier(context.Background(), root, day, "test")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := keepEarlier(context.Background(), root, day, "test")
	if err != nil || k2 != k1 {
		t.Fatalf("retry: %q, %v", k2, err)
	}
}

// writeRaw writes body gzipped as the day's live file.
func writeRaw(t *testing.T, root string, d time.Time, body string) string {
	t.Helper()
	p := dayPath(root, d)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	io.WriteString(gz, body)
	gz.Close()
	if err := os.WriteFile(p, b.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// A day file cut by a server exception mid-answer (2026-12-10: row 4,316,995 is
// "__exception__") is damaged: when the answer holds every spot read before the damage, it is
// replaced and the damaged copy kept, its record saying so. It used to stop the re-fetch every
// night, after asking the server for the whole day again.
func TestADamagedDayIsReplacedWhenItsReadableSpotsAreKept(t *testing.T) {
	root := t.TempDir()
	cut := rowsFor(day.Format(time.DateTime), 3) + "\n__exception__\nmtpntmlqidgxyzeb\nCode: 159. DB::Exception: Timeout exceeded\n"
	live := writeRaw(t, root, day, cut)
	before := sha(t, live)
	have, err := fileRows(context.Background(), live)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	if _, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, have); err != nil {
		t.Fatalf("a damaged day was not replaced: %v", err)
	}
	if got := readDay(t, live); len(got) != 12 {
		t.Errorf("live file holds %d rows, want 12", len(got))
	}
	j, _ := filepath.Glob(filepath.Join(root, "history", "2025", "09", "26.*.jsonl.gz.meta.json"))
	if len(j) != 1 {
		t.Fatalf("meta %v", j)
	}
	b, _ := os.ReadFile(j[0])
	var m keptMeta
	json.Unmarshal(b, &m)
	if m.SHA256 != before || !strings.Contains(m.Reason, "damaged") || !strings.Contains(m.Reason, "row 4") {
		t.Errorf("meta %s", b)
	}
}

// Damage does not excuse a lost spot: one read before the damage that the answer lacks keeps
// the file.
func TestADamagedDayStillKeepsItsReadableSpots(t *testing.T) {
	root := t.TempDir()
	rows := strings.Replace(rowsFor(day.Format(time.DateTime), 1), `"id":0`, `"id":77`, 1)
	live := writeRaw(t, root, day, rows+"__exception__\nCode: 159\n")
	before := sha(t, live)
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	_, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 3)
	if err == nil || !strings.Contains(err.Error(), "lacks 1 spots") {
		t.Fatalf("spot 77 was dropped with the damaged copy: %v", err)
	}
	if sha(t, live) != before {
		t.Error("the file changed")
	}
}

// A gzip stream cut short is damage too.
func TestATruncatedDayIsReplaced(t *testing.T) {
	root := t.TempDir()
	live := writeRaw(t, root, day, rowsFor(day.Format(time.DateTime), 3))
	b, _ := os.ReadFile(live)
	if err := os.WriteFile(live, b[:len(b)-12], 0o644); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(&fakeServer{})
	defer ts.Close()
	if _, _, err := newFetcher(ts.URL, 6).fetchDay(context.Background(), root, day, 1); err != nil {
		t.Fatalf("a truncated day was not replaced: %v", err)
	}
	if got := readDay(t, live); len(got) != 12 {
		t.Errorf("live file holds %d rows, want 12", len(got))
	}
}

// A piece that cannot be read is never damage to forgive: that is this run's own answer.
func TestADamagedPieceStillFails(t *testing.T) {
	dir := t.TempDir()
	old := writeRaw(t, dir, day, rowsFor(day.Format(time.DateTime), 1))
	piece := filepath.Join(dir, "piece")
	os.WriteFile(piece, []byte("__exception__\n"), 0o644)
	if _, _, err := lostIDs(context.Background(), old, []string{piece}); err == nil {
		t.Error("an unreadable piece was accepted")
	}
}
