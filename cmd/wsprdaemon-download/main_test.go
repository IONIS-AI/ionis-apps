package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testdata/spots.parquet and noise.parquet: 25 rows each, in WsprDaemon's spots and noise layouts
// (internal/wdlayout), made by clickhouse-local. fixture is the spots one.
func fixture(t *testing.T) []byte { return fixtureFor(t, "spots") }

func fixtureFor(t *testing.T, table string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + table + ".parquet")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// clock is a fake clock: sleeping advances it, and every sleep is recorded.
type clock struct {
	mu    sync.Mutex
	t     time.Time
	slept []time.Duration
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.slept = append(c.slept, d)
	c.t = c.t.Add(d)
	return ctx.Err()
}

func newFetcher(t *testing.T, bases ...string) (*fetcher, *clock) {
	t.Helper()
	c := &clock{t: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	f := &fetcher{
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("redirect refused") }},
		pace:   minPace, now: c.now, sleep: c.sleep,
	}
	for _, b := range bases {
		f.servers = append(f.servers, &server{base: b})
	}
	return f, c
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	for v, want := range map[string]time.Duration{
		"5": time.Minute, "120": 2 * time.Minute, "999999": time.Hour, "99999999999999999999": time.Hour,
		now.Add(10 * time.Minute).Format(http.TimeFormat): 10 * time.Minute,
		now.Add(-time.Hour).Format(http.TimeFormat):       time.Minute,
	} {
		h := http.Header{}
		h.Set("Retry-After", v)
		if got, ok := retryAfter(h, now); !ok || got != want {
			t.Errorf("Retry-After %q: %v %v, want %v", v, got, ok, want)
		}
	}
	for _, v := range []string{"", "soon", "-5"} {
		h := http.Header{}
		h.Set("Retry-After", v)
		if _, ok := retryAfter(h, now); ok {
			t.Errorf("Retry-After %q accepted", v)
		}
	}
}

func TestRequestIsTheUTCDay(t *testing.T) {
	d, _ := time.Parse("2006-01-02", "2024-02-28")
	q := request("spots", d)
	want := "SELECT * FROM wsprdaemon.spots WHERE time >= toDateTime('2024-02-28 00:00:00', 'UTC') AND time < toDateTime('2024-02-29 00:00:00', 'UTC') FORMAT Parquet"
	if q.Get("query") != want || len(q) != 1 {
		t.Fatalf("request %v", q)
	}
	// A time inside the day, or in another zone, still asks for that UTC day.
	in := time.Date(2024, 2, 28, 23, 30, 0, 0, time.FixedZone("x", -7*3600)) // 2024-02-29 06:30 UTC
	if got := request("noise", in).Get("query"); !strings.Contains(got, "wsprdaemon.noise") || !strings.Contains(got, "'2024-02-29 00:00:00'") {
		t.Fatalf("query %s", got)
	}
}

func TestFetchKeepsFileAndRecord(t *testing.T) {
	body := fixture(t)
	var mu sync.Mutex
	var gotQuery, gotUA string
	srv := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotQuery, gotUA = r.URL.Query().Get("query"), r.UserAgent()
		mu.Unlock()
		w.Header().Set("X-ClickHouse-Server-Display-Name", "wdtest")
		w.Write(body)
	})))
	defer srv.Close()
	f, _ := newFetcher(t, srv.URL)
	dest := t.TempDir()
	final := filepath.Join(dest, "spots", "2024-01-01.parquet")
	os.MkdirAll(filepath.Dir(final), 0o755)
	rec, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Rows != 25 || rec.Bytes != int64(len(body)) || rec.ServerName != "wdtest" || rec.Day != "2024-01-01" {
		t.Fatalf("record %+v", rec)
	}
	mu.Lock()
	q, ua := gotQuery, gotUA
	mu.Unlock()
	if !strings.Contains(q, "wsprdaemon.spots") || !strings.Contains(q, "'2024-01-01 00:00:00'") || !strings.HasPrefix(ua, "ionis-wsprdaemon-download/") {
		t.Fatalf("query %q, user agent %q", q, ua)
	}
	got, err := os.ReadFile(final)
	if err != nil || string(got) != string(body) {
		t.Fatalf("file not kept as served: %v", err)
	}
	var side FetchRecord
	b, err := os.ReadFile(final + ".fetch.json")
	if err != nil || json.Unmarshal(b, &side) != nil || side.SHA256 != rec.SHA256 || side.Server == "" {
		t.Fatalf("sidecar %s: %v", b, err)
	}
	if ents, _ := os.ReadDir(filepath.Dir(final)); len(ents) != 2 {
		t.Fatalf("want the file and its record only: %v", ents)
	}
	// and the lake's receipt, in <dest>/receipts, naming the same bytes
	recs, _ := filepath.Glob(filepath.Join(dest, "receipts", "*", "*", "*.wsprdaemon.2024-01-01.parquet.receipt.json"))
	if len(recs) != 1 {
		t.Fatalf("receipts %v", recs)
	}
	rb, _ := os.ReadFile(recs[0])
	if !strings.Contains(string(rb), rec.SHA256) || !strings.Contains(string(rb), `"table": "spots"`) || !strings.Contains(string(rb), `"rows": 25`) {
		t.Fatalf("receipt %s", rb)
	}
}

// Anything but a complete Parquet answer is not kept, the server rests, and the next one is asked.
func TestBadAnswersAreNotKept(t *testing.T) {
	body := fixture(t)
	cases := map[string]http.HandlerFunc{
		"cut short": func(w http.ResponseWriter, r *http.Request) { w.Write(body[:len(body)-40]) },
		"error inside a 200": func(w http.ResponseWriter, r *http.Request) {
			w.Write(body[:200])
			w.Write([]byte("Code: 241. DB::Exception: Memory limit exceeded"))
		},
		"exception header": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-ClickHouse-Exception-Code", "241")
			w.Write(body)
		},
		"short of Content-Length": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "99999")
			w.Write(body)
		},
		"HTTP 500": func(w http.ResponseWriter, r *http.Request) { http.Error(w, "boom", 500) },
		"redirect": func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "https://example.com/", 302) },
		"not ours": func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("<html>maintenance</html>")) },
	}
	for name, h := range cases {
		t.Run(name, func(t *testing.T) {
			bad := httptest.NewServer(counted(h))
			defer bad.Close()
			var calls atomic.Int32
			good := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.Write(body) })))
			defer good.Close()
			f, c := newFetcher(t, bad.URL, good.URL)
			final := filepath.Join(t.TempDir(), "2024-01-01.parquet")
			rec, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final)
			if err != nil || calls.Load() != 1 || rec.Server != "127.0.0.1" {
				t.Fatalf("err %v, good server calls %d, record %+v", err, calls.Load(), rec)
			}
			if !f.servers[0].restUntil.After(c.now()) {
				t.Fatalf("bad server not resting: %v", f.servers[0].restUntil)
			}
		})
	}
}

func TestEveryServerFailingStops(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); http.Error(w, "down", 502) })))
	defer srv.Close()
	f, _ := newFetcher(t, srv.URL, srv.URL, srv.URL)
	final := filepath.Join(t.TempDir(), "2024-01-01.parquet")
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final)
	if !errors.Is(err, errNoServer) || calls.Load() != 3 {
		t.Fatalf("err %v after %d calls, want errNoServer after 3", err, calls.Load())
	}
	if _, err := os.Stat(final); !os.IsNotExist(err) {
		t.Fatal("a file was kept")
	}
	if _, err := os.Stat(final + ".fetch.json"); !os.IsNotExist(err) {
		t.Fatal("a record was kept")
	}
}

// A 429 with Retry-After rests that server for as long as asked (clamped); the request goes to the
// next server, and the resting one is not asked again until its rest is over.
func TestRetryAfterRestsTheServer(t *testing.T) {
	body := fixture(t)
	var limited atomic.Int32
	lim := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		limited.Add(1)
		w.Header().Set("Retry-After", "600")
		http.Error(w, "slow down", http.StatusTooManyRequests)
	})))
	defer lim.Close()
	ok := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(body) })))
	defer ok.Close()
	f, c := newFetcher(t, lim.URL, ok.URL)
	dir := t.TempDir()
	start := c.now()
	if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", filepath.Join(dir, "a.parquet")); err != nil {
		t.Fatal(err)
	}
	if want := start.Add(10 * time.Minute); f.servers[0].restUntil.Before(want) {
		t.Fatalf("rest until %v, want at least %v", f.servers[0].restUntil, want)
	}
	for i := 0; i < 3; i++ {
		if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", filepath.Join(dir, string(rune('b'+i))+".parquet")); err != nil {
			t.Fatal(err)
		}
	}
	if limited.Load() != 1 {
		t.Fatalf("the resting server was asked %d times", limited.Load())
	}
}

// Requests are paced across all servers together: rotating does not multiply the rate.
func TestPaceIsTotalAcrossServers(t *testing.T) {
	body := fixture(t)
	var mu sync.Mutex
	var at []time.Time
	var c *clock
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		at = append(at, c.now())
		mu.Unlock()
		w.Write(body)
	})
	a, b, d := httptest.NewServer(counted(h)), httptest.NewServer(counted(h)), httptest.NewServer(counted(h))
	defer a.Close()
	defer b.Close()
	defer d.Close()
	var f *fetcher
	f, c = newFetcher(t, a.URL, b.URL, d.URL)
	dir := t.TempDir()
	for i := 0; i < 6; i++ {
		p := filepath.Join(dir, string(rune('a'+i))+".parquet")
		if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", p); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for i := 1; i < len(at); i++ {
		if gap := at[i].Sub(at[i-1]); gap < minPace {
			t.Fatalf("requests %d and %d only %v apart", i-1, i, gap)
		}
	}
}

func TestRotation(t *testing.T) {
	f, _ := newFetcher(t, "https://a", "https://b", "https://c")
	var got []string
	for i := 0; i < 4; i++ {
		s, err := f.pick(context.Background(), map[*server]bool{})
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, host(s.base))
	}
	if strings.Join(got, ",") != "a,b,c,a" {
		t.Fatalf("rotation %v", got)
	}
}

func TestAllRestingWaitsForTheFirst(t *testing.T) {
	f, c := newFetcher(t, "https://a", "https://b")
	f.servers[0].restUntil = c.now().Add(30 * time.Minute)
	f.servers[1].restUntil = c.now().Add(5 * time.Minute)
	s, err := f.pick(context.Background(), map[*server]bool{})
	if err != nil || host(s.base) != "b" || len(c.slept) != 1 || c.slept[0] != 5*time.Minute {
		t.Fatalf("picked %v err %v slept %v", s, err, c.slept)
	}
}

func TestPlanSkipsWhatIsOnDiskAndInterleaves(t *testing.T) {
	dest := t.TempDir()
	for _, p := range []string{"spots/2020-03-29.parquet", "noise/2020-06-02.parquet"} {
		os.MkdirAll(filepath.Join(dest, filepath.Dir(p)), 0o755)
		os.WriteFile(filepath.Join(dest, p), fixtureFor(t, filepath.Dir(p)), 0o644)
		writeRecord(filepath.Join(dest, p)+".fetch.json", FetchRecord{Table: filepath.Dir(p), Day: strings.TrimSuffix(filepath.Base(p), ".parquet"), Rows: 25, Bytes: int64(len(fixtureFor(t, filepath.Dir(p))))})
	}
	last, _ := time.Parse("2006-01-02", "2020-06-02")
	todo, have, err := plan(dest, []string{"spots", "noise"}, time.Time{}, last)
	if err != nil {
		t.Fatal(err)
	}
	// spots 2020-03-29..2020-06-02 is 66 days, one on disk; noise 2020-06-01..02 is 2, one on disk.
	if have != 2 || len(todo) != 66 {
		t.Fatalf("have %d, todo %d", have, len(todo))
	}
	// By date, and on one date noise before spots.
	tail := todo[len(todo)-3:]
	if todo[0].date != "2020-03-30" || tail[0].table != "noise" || tail[0].date != "2020-06-01" ||
		tail[1].table != "spots" || tail[1].date != "2020-06-01" || tail[2].date != "2020-06-02" {
		t.Fatalf("order: first %+v, last three %+v", todo[0], tail)
	}
	from, _ := time.Parse("2006-01-02", "2020-06-01")
	todo, _, _ = plan(dest, []string{"spots", "noise"}, from, last)
	// spots 06-01 and 06-02, noise 06-01 (06-02 is on disk)
	if len(todo) != 3 {
		t.Fatalf("from 2020-06-01: %d days", len(todo))
	}
}

// A failure on this machine stops at once: no healthy server is rested, no other server is asked.
func TestLocalFailureStops(t *testing.T) {
	body := fixture(t)
	var calls atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.Write(body) })
	a, b := httptest.NewServer(counted(h)), httptest.NewServer(counted(h))
	defer a.Close()
	defer b.Close()
	f, _ := newFetcher(t, a.URL, b.URL)
	// the file's folder does not exist, so nothing can be written beside it
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", filepath.Join(t.TempDir(), "missing", "x.parquet"))
	var le localError
	if !errors.As(err, &le) || calls.Load() != 1 || !f.servers[0].restUntil.IsZero() {
		t.Fatalf("err %v, calls %d, rest %v", err, calls.Load(), f.servers[0].restUntil)
	}
}

// Rests and the pace survive a stop: a rerun reads them back.
func TestStateSurvivesARerun(t *testing.T) {
	f, c := newFetcher(t, "https://a", "https://b")
	f.servers[0].restUntil = c.now().Add(40 * time.Minute)
	f.lastStart = c.now()
	f.next = 1
	path := filepath.Join(t.TempDir(), ".download-state.json")
	if err := f.saveState(path); err != nil {
		t.Fatal(err)
	}
	g, _ := newFetcher(t, "https://a", "https://b")
	if err := g.loadState(path); err != nil {
		t.Fatal(err)
	}
	if !g.servers[0].restUntil.Equal(f.servers[0].restUntil) || !g.servers[1].restUntil.IsZero() || !g.lastStart.Equal(f.lastStart) || g.next != f.next {
		t.Fatalf("state not kept: %v %v %v", g.servers[0].restUntil, g.servers[1].restUntil, g.lastStart)
	}
	os.WriteFile(path, []byte("{not json"), 0o644)
	if err := g.loadState(path); err == nil {
		t.Fatal("a damaged state file was accepted")
	}
}

func TestOtherSourceFolderIsFound(t *testing.T) {
	dest := t.TempDir()
	for _, d := range []string{"spots", "noise", ".partial"} {
		os.MkdirAll(filepath.Join(dest, d), 0o755)
	}
	both := []string{"spots", "noise"}
	if n, err := otherSource(dest, both); n != "" || err != nil {
		t.Fatalf("%q %v", n, err)
	}
	os.WriteFile(filepath.Join(dest, "spots-notes.txt"), []byte("x"), 0o644) // a file, not a source
	if n, _ := otherSource(dest, both); n != "" {
		t.Fatalf("a plain file counted as a source: %q", n)
	}
	os.MkdirAll(filepath.Join(dest, "spots-minute-0-9"), 0o755)
	if n, _ := otherSource(dest, both); n != "spots-minute-0-9" {
		t.Fatalf("found %q", n)
	}
	if n, err := otherSource(dest, []string{"noise"}); n != "" || err != nil {
		t.Fatalf("noise only, beside a spots extract: %q %v", n, err)
	}
	os.RemoveAll(filepath.Join(dest, "spots-minute-0-9"))
	os.MkdirAll(filepath.Join(dest, "spots", "legacy"), 0o755)
	if n, _ := otherSource(dest, both); n != filepath.Join("spots", "legacy") {
		t.Fatalf("a folder inside spots/: found %q", n)
	}
	if n, err := otherSource(filepath.Join(dest, "none"), both); n != "" || err != nil {
		t.Fatalf("missing dest: %q %v", n, err)
	}
}

// A 429's rest is on disk before the next server is asked, so a run killed mid-failover still
// honours it when restarted.
func TestRestIsSavedBeforeFailover(t *testing.T) {
	body := fixture(t)
	state := filepath.Join(t.TempDir(), "state.json")
	var sawRest atomic.Bool
	lim := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "900")
		http.Error(w, "slow down", http.StatusTooManyRequests)
	})))
	defer lim.Close()
	ok := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := os.ReadFile(state)
		var st restState
		if json.Unmarshal(b, &st) == nil && len(st.RestUntil) == 1 {
			sawRest.Store(true)
		}
		w.Write(body)
	})))
	defer ok.Close()
	f, _ := newFetcher(t, lim.URL, ok.URL)
	f.statePath = state
	if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", filepath.Join(t.TempDir(), "a.parquet")); err != nil {
		t.Fatal(err)
	}
	if !sawRest.Load() {
		t.Fatal("the rest was not on disk when the next server was asked")
	}
}

// An answer in another layout (here noise's, for spots) is not kept, and the run stops: the servers
// are copies of one database, so another would answer the same.
func TestLayoutMismatchStops(t *testing.T) {
	wrong := fixtureFor(t, "noise")
	var calls atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.Write(wrong) })
	a, b := httptest.NewServer(counted(h)), httptest.NewServer(counted(h))
	defer a.Close()
	defer b.Close()
	f, _ := newFetcher(t, a.URL, b.URL)
	final := filepath.Join(t.TempDir(), "2024-01-01.parquet")
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final)
	var lay layoutError
	if !errors.As(err, &lay) || calls.Load() != 1 || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("err %v after %d calls", err, calls.Load())
	}
	if _, err := os.Stat(final); !os.IsNotExist(err) {
		t.Fatal("a file in the wrong layout was kept")
	}
	// The right layout for its own table is kept.
	srv := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(wrong) })))
	defer srv.Close()
	g, _ := newFetcher(t, srv.URL)
	if _, err := g.fetchDay(context.Background(), "noise", "2024-01-01", final); err != nil {
		t.Fatal(err)
	}
}

// A 429 whose body is still arriving when the run is stopped leaves its rest on disk.
func TestRetryAfterKeptOnInterrupt(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	lim := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1200")
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte("slow"))
		w.(http.Flusher).Flush()
		select { // the body is not finished until the test has interrupted the run
		case <-release:
		case <-r.Context().Done():
		}
	})))
	defer lim.Close()
	defer close(release)
	go func() {
		for i := 0; i < 500; i++ {
			var st restState
			if b, err := os.ReadFile(state); err == nil && json.Unmarshal(b, &st) == nil && len(st.RestUntil) > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	f, _ := newFetcher(t, lim.URL)
	f.statePath = state
	_, err := f.fetchDay(ctx, "spots", "2024-01-01", filepath.Join(t.TempDir(), "a.parquet"))
	if err == nil {
		t.Fatal("no error")
	}
	g, _ := newFetcher(t, lim.URL)
	if err := g.loadState(state); err != nil || g.servers[0].restUntil.IsZero() {
		t.Fatalf("rest not kept: %v %v", err, g.servers[0].restUntil)
	}
}

// A file on disk that no longer reads, or is in the wrong layout, stops the plan with its name.
func TestPlanReportsDamagedFiles(t *testing.T) {
	last, _ := time.Parse("2006-01-02", "2020-06-01")
	n := int64(len(fixture(t)))
	good := FetchRecord{Table: "spots", Day: "2020-04-01", Rows: 25, Bytes: n}
	for name, c := range map[string]struct {
		data []byte
		rec  *FetchRecord
	}{
		"cut":               {fixture(t)[:500], &good},
		"wrong layout":      {fixtureFor(t, "noise"), &good},
		"no fetch record":   {fixture(t), nil},
		"record's rows":     {fixture(t), &FetchRecord{Table: "spots", Day: "2020-04-01", Rows: 24, Bytes: n}},
		"record of another": {fixture(t), &FetchRecord{Table: "spots", Day: "2020-04-02", Rows: 25, Bytes: n}},
	} {
		dest := t.TempDir()
		os.MkdirAll(filepath.Join(dest, "spots"), 0o755)
		f := filepath.Join(dest, "spots", "2020-04-01.parquet")
		os.WriteFile(f, c.data, 0o644)
		if c.rec != nil {
			writeRecord(f+".fetch.json", *c.rec)
		}
		if _, _, err := plan(dest, []string{"spots"}, time.Time{}, last); err == nil || !strings.Contains(err.Error(), "2020-04-01.parquet") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPartNames(t *testing.T) {
	for n, want := range map[string]bool{".spots-2024-01-01.part": true, ".noise-2020-06-01.part": true,
		"spots-2024-01-01.part": false, ".other.part": false, "2024-01-01.parquet": false, ".x-spots-2024-01-01.part": false} {
		if partName.MatchString(n) != want {
			t.Errorf("%s: %v", n, !want)
		}
	}
}

// The state folder is made closed, and one opened to others or a link in its place is refused.
func TestStateDir(t *testing.T) {
	base := t.TempDir()
	d := filepath.Join(base, "state")
	if _, err := stateDir(d); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(d); fi.Mode().Perm() != 0o700 {
		t.Fatalf("made mode %o", fi.Mode().Perm())
	}
	if _, err := stateDir(d); err != nil {
		t.Fatalf("second run: %v", err)
	}
	os.Chmod(d, 0o755)
	if _, err := stateDir(d); err == nil {
		t.Fatal("a folder open to others was taken")
	}
	link := filepath.Join(base, "link")
	os.Symlink(d, link)
	if _, err := stateDir(link); err == nil {
		t.Fatal("a link was taken")
	}
}

// Before a request leaves, the saved pace covers the longest connect allowed.
func TestPaceSavedCoversConnect(t *testing.T) {
	saw := make(chan time.Time, 1)
	var f *fetcher
	// The first request (the day's count) is the one checked, so no pace is waited out for real.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		saw <- f.lastStart
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	f = &fetcher{client: srv.Client(), pace: 15 * time.Second, now: func() time.Time { return now }, sleep: sleepCtx}
	f.servers = []*server{{base: srv.URL}}
	f.fetchDay(context.Background(), "spots", "2024-01-01", filepath.Join(t.TempDir(), "2024-01-01.parquet"))
	if got := <-saw; !got.Equal(now.Add(stateSlack + connectBound)) {
		t.Fatalf("saved before sending: %v, want %v", got, now.Add(stateSlack+connectBound))
	}
	if !f.lastStart.Equal(now) {
		t.Fatalf("after: %v, want %v", f.lastStart, now)
	}
}

// A file that appears at the day's path while it is being fetched is never replaced, nor its record.
func TestNeverReplacesAnArchivedDay(t *testing.T) {
	body := fixture(t)
	srv := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(body) })))
	defer srv.Close()
	f, _ := newFetcher(t, srv.URL)
	final := filepath.Join(t.TempDir(), "2024-01-01.parquet")
	os.WriteFile(final, []byte("theirs"), 0o644)
	os.WriteFile(final+".fetch.json", []byte("their record"), 0o644)
	if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final); err == nil {
		t.Fatal("fetched over a file already there")
	}
	if b, _ := os.ReadFile(final); string(b) != "theirs" {
		t.Fatal("the file was replaced")
	}
	if b, _ := os.ReadFile(final + ".fetch.json"); string(b) != "their record" {
		t.Fatal("the record was replaced")
	}
	if m, _ := filepath.Glob(filepath.Join(filepath.Dir(final), ".*.part")); len(m) != 0 {
		t.Fatalf("left %v", m)
	}
}

// Rows timed outside the day asked for are a bad answer: not kept, and the next server is asked.
func TestRowsOutsideTheDayRefused(t *testing.T) {
	body := fixture(t) // timed 2024-01-01
	srv := httptest.NewServer(counted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(body) })))
	defer srv.Close()
	f, _ := newFetcher(t, srv.URL)
	final := filepath.Join(t.TempDir(), "2024-01-02.parquet")
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-02", final)
	if err == nil || !strings.Contains(err.Error(), "timed on 2024-01-01") {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(final); err == nil {
		t.Fatal("kept")
	}
}

// counted answers a day-count request with the fixture's 25 rows, and hands every other request
// to h, so a test of the download sees only download requests.
func counted(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Query().Get("query"), "SELECT count() ") {
			w.Write([]byte("25\n"))
			return
		}
		h.ServeHTTP(w, r)
	})
}

// countServer answers the day count with count and the download with the 25-row fixture, and
// records which request reached it.
func countServer(t *testing.T, count string, log *[]string, mu *sync.Mutex) *httptest.Server {
	body := fixture(t)
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		mu.Lock()
		*log = append(*log, q)
		mu.Unlock()
		if strings.HasPrefix(q, "SELECT count() ") {
			w.Write([]byte(count))
			return
		}
		w.Write(body)
	}))
}

// A file with fewer rows than the server counted just before is not the whole day: not kept,
// and the server rests like any failed answer.
func TestAFileBelowTheCountIsRefused(t *testing.T) {
	var mu sync.Mutex
	var log []string
	srv := countServer(t, "30\n", &log, &mu)
	defer srv.Close()
	f, _ := newFetcher(t, srv.URL)
	final := filepath.Join(t.TempDir(), "2024-01-01.parquet")
	_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final)
	if err == nil || !errors.Is(err, errNoServer) || !strings.Contains(err.Error(), "holds 25 rows; the server counted 30") {
		t.Fatalf("err %v", err)
	}
	if ents, _ := os.ReadDir(filepath.Dir(final)); len(ents) != 0 {
		t.Fatalf("left behind: %v", ents)
	}
	if f.servers[0].restUntil.IsZero() {
		t.Error("the server was not rested")
	}
}

// More rows than counted are spots that arrived between the two requests: the file is kept and
// both numbers are recorded. Equal is recorded the same way.
func TestAFileAboveOrAtTheCountIsKeptAndRecorded(t *testing.T) {
	for count, want := range map[string]int64{"20\n": 20, "25\n": 25} {
		var mu sync.Mutex
		var log []string
		srv := countServer(t, count, &log, &mu)
		f, _ := newFetcher(t, srv.URL)
		final := filepath.Join(t.TempDir(), "2024-01-01.parquet")
		rec, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final)
		srv.Close()
		if err != nil {
			t.Fatalf("count %q: %v", count, err)
		}
		var side FetchRecord
		b, _ := os.ReadFile(final + ".fetch.json")
		if json.Unmarshal(b, &side) != nil || side.Rows != 25 || side.ServerRows == nil || *side.ServerRows != want ||
			rec.ServerRows == nil || *rec.ServerRows != want || side.CountedAt == "" {
			t.Errorf("count %q: record %s", count, b)
		}
	}
}

// The count answer is a number and nothing else; anything else is a failed answer.
func TestACountThatIsNotACountIsRefused(t *testing.T) {
	for _, answer := range []string{"", "\n", "abc\n", "25\n26\n", "-1\n", "25 rows\n", strings.Repeat("9", 70) + "\n"} {
		var mu sync.Mutex
		var log []string
		srv := countServer(t, answer, &log, &mu)
		f, _ := newFetcher(t, srv.URL)
		final := filepath.Join(t.TempDir(), "2024-01-01.parquet")
		_, err := f.fetchDay(context.Background(), "spots", "2024-01-01", final)
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), "counting the day") {
			t.Errorf("count answer %q: %v", answer, err)
		}
		if _, err := os.Stat(final); err == nil {
			t.Errorf("count answer %q: the file was kept", answer)
		}
		mu.Lock()
		n := len(log)
		mu.Unlock()
		if n != 1 {
			t.Errorf("count answer %q: %d requests, want the count alone (no download after a bad count)", answer, n)
		}
	}
}

// The count and the download go to the same server, the count first, the pace between them.
func TestCountThenDownloadSameServerPaced(t *testing.T) {
	var mu sync.Mutex
	var logA, logB []string
	a := countServer(t, "25\n", &logA, &mu)
	b := countServer(t, "25\n", &logB, &mu)
	defer a.Close()
	defer b.Close()
	f, c := newFetcher(t, a.URL, b.URL)
	for i := 0; i < 2; i++ { // the fixture's day, once from each server in rotation
		if _, err := f.fetchDay(context.Background(), "spots", "2024-01-01", filepath.Join(t.TempDir(), "2024-01-01.parquet")); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for name, l := range map[string][]string{"a": logA, "b": logB} {
		if len(l) != 2 || !strings.HasPrefix(l[0], "SELECT count() FROM wsprdaemon.spots") || !strings.HasPrefix(l[1], "SELECT * FROM wsprdaemon.spots") {
			t.Errorf("server %s got %q, want one count then its download", name, l)
		}
		if len(l) == 2 && l[0][len("SELECT count() "):strings.Index(l[0], " FORMAT")] != l[1][len("SELECT * "):strings.Index(l[1], " FORMAT")] {
			t.Errorf("server %s: the count and the download ask about different rows:\n%s\n%s", name, l[0], l[1])
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var paced int
	for _, d := range c.slept {
		if d >= minPace-stateSlack-connectBound {
			paced++
		}
	}
	if paced < 3 {
		t.Errorf("slept %v: want the pace before each of the 3 requests after the first", c.slept)
	}
}
