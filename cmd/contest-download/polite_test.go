package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
)

// Years come only from links the page carries, of the series' own shape; nothing is guessed.
func TestFoldersComeFromTheSitesOwnLinks(t *testing.T) {
	page := []byte(`<a href='2026ph/'>SSB</a><a href='2026cw/'>CW</a><a href="2025ph/">x</a>
		<a href='2026/'>odd</a><a href='2026rtty/'>odd</a><a href='2004ph/'>too old</a><a href='2026ph/'>dup</a>
		<a href='/publiclogs/2024cw/'>absolute path, same folder</a><a href='https://cqww.com/publiclogs/2023ph/'>full URL</a>
		<a href='https://elsewhere.example/publiclogs/2022cw/'>other site</a><a href='/other/2021cw/'>other folder</a>
		<a href='2020cw/x.log'>a file</a><a href='2019cw/?sort=1'>query</a>
		<A class=x HREF = "2018cw/">upper case, spaced</A><a href=2017ph/>unquoted</a>
		<a data-href='2016cw/'>not an href</a><!-- <a href='2015cw/'>commented out</a> -->`)
	got := cqFolders(page, Contest{Modes: []string{"ph", "cw"}, YearMin: 2005, BaseURL: "https://cqww.com/publiclogs/"})
	var subs []string
	for _, f := range got {
		subs = append(subs, f.subdir)
	}
	if strings.Join(subs, ",") != "2017ph,2018cw,2023ph,2024cw,2025ph,2026cw,2026ph" {
		t.Errorf("moded series: %v", subs)
	}
	single := cqFolders([]byte(`<a href='2026/'>a</a><a href='2025cw/'>b</a><a href='2019/'>c</a>`), Contest{YearMin: 2019, BaseURL: "https://ww-digi.com/publiclogs/"})
	if len(single) != 2 || single[0].subdir != "2019" || single[1].subdir != "2026" || single[1].mode != "" {
		t.Errorf("single-mode series: %+v", single)
	}
	if len(cqFolders([]byte("<html>changed</html>"), Contest{BaseURL: "https://cqww.com/publiclogs/"})) != 0 {
		t.Error("a page without year links yielded folders")
	}
}

func TestOnlyTheNewestTwoPublishedYearsAreReadEveryRun(t *testing.T) {
	// A series that skipped 2025: its newest two published years are 2024 and 2026.
	from := oldestRecent([]int{2019, 2020, 2024, 2026})
	if from != 2024 || oldestRecent([]int{2026}) != 2026 || oldestRecent(nil) != 0 {
		t.Fatalf("oldestRecent: %d", from)
	}
	for _, c := range []struct {
		year              int
		manifest, refresh bool
		want              bool
	}{
		{2026, true, false, true},
		{2024, true, false, true},
		{2020, true, false, false},
		{2020, false, false, true}, // never read
		{2019, true, true, true},   // -refresh
	} {
		if got := readListing(c.year, from, c.manifest, c.refresh); got != c.want {
			t.Errorf("%+v: %v", c, got)
		}
	}
}

// Every request through the client is spaced; a redirect is answered, not followed.
func TestEveryRequestIsPaced(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		at = append(at, time.Now())
		mu.Unlock()
		if r.URL.Path == "/a" {
			http.Redirect(w, r, "/b", http.StatusFound)
			return
		}
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	c := srv.Client()
	c.CheckRedirect = sameHostRedirects
	c.Transport = &pacer{next: c.Transport, gap: 50 * time.Millisecond}
	for _, p := range []string{"/a", "/c"} {
		resp, err := c.Get(srv.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	mu.Lock()
	defer mu.Unlock()
	if len(at) != 2 {
		t.Fatalf("%d requests: the redirect was followed", len(at))
	}
	for i := 1; i < len(at); i++ {
		if gap := at[i].Sub(at[i-1]); gap < 45*time.Millisecond {
			t.Errorf("request %d came %v after the one before", i, gap)
		}
	}
}

func TestBeingToldToWait(t *testing.T) {
	now := time.Date(2026, 12, 20, 5, 0, 0, 0, time.UTC)
	resp := func(code int, ra string) *http.Response {
		r := &http.Response{StatusCode: code, Header: http.Header{}, Request: httptest.NewRequest("GET", "https://cqww.com/publiclogs/", nil)}
		if ra != "" {
			r.Header.Set("Retry-After", ra)
		}
		return r
	}
	for _, c := range []struct {
		code int
		ra   string
		want time.Duration // 0: not a wait
	}{
		{429, "", time.Hour},
		{429, "120", 2 * time.Minute},
		{429, "5", time.Minute},
		{429, "86400", time.Hour},
		{429, now.Add(10 * time.Minute).Format(http.TimeFormat), 10 * time.Minute},
		{503, "", 0}, // an outage, not a limit
		{503, "300", 5 * time.Minute},
		{404, "", 0},
		{200, "60", 0},
	} {
		w := askedToWait(resp(c.code, c.ra), now)
		switch {
		case c.want == 0 && w != nil:
			t.Errorf("%d %q: a wait %v", c.code, c.ra, w)
		case c.want != 0 && (w == nil || !w.until.Equal(now.Add(c.want)) || w.host != "cqww.com"):
			t.Errorf("%d %q: %+v, want %v", c.code, c.ra, w, c.want)
		}
	}
}

func TestWaitsSurviveTheRun(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)
	dir := t.TempDir()
	until := time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)
	if err := (waits{"cqww.com": until}).save(dir); err != nil {
		t.Fatal(err)
	}
	w, err := loadWaits(dir)
	if err != nil || !w["cqww.com"].Equal(until) {
		t.Fatalf("%v %v", w, err)
	}
	if fi, _ := os.Stat(filepath.Join(dir, waitsFile)); fi.Mode().Perm() != 0o664 {
		t.Errorf("%s %v: the other account can't read it", waitsFile, fi.Mode().Perm())
	}
	if w, err := loadWaits(t.TempDir()); err != nil || len(w) != 0 {
		t.Fatalf("no file: %v %v", w, err)
	}
}

// The timer and a run by hand hold one lock: the second is refused, not queued.
func TestOneRunAtATime(t *testing.T) {
	dir := t.TempDir()
	unlock, err := lockRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockRun(dir); err == nil {
		t.Fatal("a second run took the lock")
	}
	unlock()
	u, err := lockRun(dir)
	if err != nil {
		t.Fatal("not released:", err)
	}
	u()
}

func TestAFetchedLogIsRecordedAndNeverReplaced(t *testing.T) {
	body := "START-OF-LOG: 3.0\nQSO: 14000 CW 2026-11-28 0000 K1ABC 599 5 W1AW 599 5\nEND-OF-LOG:\n"
	var asked int
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		switch {
		case strings.HasSuffix(r.URL.Path, "gone.log"):
			http.NotFound(w, r)
		case strings.HasSuffix(r.URL.Path, "busy.log"):
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(429)
		default:
			if !strings.Contains(r.UserAgent(), "github.com/IONIS-AI/ionis-apps") {
				t.Errorf("User-Agent %q", r.UserAgent())
			}
			w.Write([]byte(body))
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	at := time.Date(2026, 12, 20, 5, 0, 0, 0, time.UTC)
	now := func() time.Time { return at }

	n, err := fetchLog(context.Background(), srv.Client(), srv.URL+"/2026cw/k1abc.log", filepath.Join(dir, "k1abc.log"), now)
	if err != nil || n != int64(len(body)) {
		t.Fatal(n, err)
	}
	sum := sha256.Sum256([]byte(body))
	tsv, _ := os.ReadFile(filepath.Join(dir, common.ArrivalFile))
	lines := strings.Split(strings.TrimSuffix(string(tsv), "\n"), "\n")
	if len(lines) != 2 || lines[0]+"\n" != common.ArrivalHeader ||
		lines[1] != strings.Join([]string{"k1abc.log", strconv.Itoa(len(body)), hex.EncodeToString(sum[:]), "2026-12-20T05:00:00Z", srv.URL + "/2026cw/k1abc.log", ""}, "\t") {
		t.Fatalf("fetched.tsv:\n%s", tsv)
	}

	os.WriteFile(filepath.Join(dir, "w1aw.log"), []byte("ours"), 0o644)
	if _, err := fetchLog(context.Background(), srv.Client(), srv.URL+"/2026cw/w1aw.log", filepath.Join(dir, "w1aw.log"), now); err == nil {
		t.Error("fetched over a log on disk")
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "w1aw.log")); string(b) != "ours" {
		t.Error("a log on disk was replaced")
	}

	if _, err := fetchLog(context.Background(), srv.Client(), srv.URL+"/2026cw/gone.log", filepath.Join(dir, "gone.log"), now); !errors.Is(err, errNotServed) {
		t.Errorf("404: %v", err)
	}
	var w *waitError
	if _, err := fetchLog(context.Background(), srv.Client(), srv.URL+"/2026cw/busy.log", filepath.Join(dir, "busy.log"), now); !errors.As(err, &w) || !w.until.Equal(at.Add(2*time.Minute)) {
		t.Errorf("429: %v", err)
	}
	for _, f := range []string{"gone.log", "busy.log"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err == nil {
			t.Errorf("%s written", f)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(dir, ".*.tmp")); len(left) != 0 {
		t.Errorf("left %v", left)
	}
	if rec, _ := recorded(dir); len(rec) != 1 || !rec["k1abc.log"] {
		t.Errorf("recorded %v", rec)
	}
}

// Logs held from before arrivals were recorded get a line with their hash, no fetch time, and a
// note saying so; a log already recorded is not recorded again.
func TestHeldLogsAreRecordedWithoutAFetchTime(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a.log"), []byte("aaa"), 0o644)
	os.WriteFile(filepath.Join(dir, "b.log"), []byte("bb"), 0o644)
	os.WriteFile(filepath.Join(dir, "manifest.txt"), []byte("a\nb\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "C.LOG"), []byte("c"), 0o644)
	os.WriteFile(filepath.Join(dir, "download.log"), []byte("d"), 0o644)
	os.WriteFile(filepath.Join(t.TempDir(), "x"), nil, 0o644)
	real := filepath.Join(t.TempDir(), "d.real")
	os.WriteFile(real, []byte("dd"), 0o644)
	os.Symlink(real, filepath.Join(dir, "d.log"))
	common.RecordArrival(dir, common.Arrival{File: "b.log", Bytes: 2, SHA256: strings.Repeat("b", 64), FetchedAt: time.Now(), URL: "u"})
	n, err := recordHeld(dir, time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC))
	if err != nil || n != 3 { // a.log, C.LOG, d.log (a link); not b.log (recorded), not download.log
		t.Fatal(n, err)
	}
	if fi, _ := os.Stat(filepath.Join(dir, common.ArrivalFile)); fi.Mode().Perm() != 0o664 {
		t.Errorf("fetched.tsv %v: the other account can't append", fi.Mode().Perm())
	}
	tsv, _ := os.ReadFile(filepath.Join(dir, common.ArrivalFile))
	if strings.Contains(string(tsv), "download.log") {
		t.Error("download.log recorded")
	}
	sum := sha256.Sum256([]byte("aaa"))
	if !strings.Contains(string(tsv), "a.log\t3\t"+hex.EncodeToString(sum[:])+"\t\t\trecorded 2026-12-16, not at arrival (#78:A)\n") {
		t.Errorf("fetched.tsv:\n%s", tsv)
	}
	if n, _ := recordHeld(dir, time.Now()); n != 0 {
		t.Errorf("recorded again: %d", n)
	}
}

// No redirect is followed, and none puts its Location in an error.
func TestNoRedirectIsFollowed(t *testing.T) {
	via := []*http.Request{httptest.NewRequest("GET", "https://cqww.com/publiclogs/", nil)}
	for _, to := range []string{"https://cqww.com/publiclogs/x/", "https://mirror.example/publiclogs/", "http://cqww.com/publiclogs/"} {
		if err := sameHostRedirects(httptest.NewRequest("GET", to, nil), via); !errors.Is(err, http.ErrUseLastResponse) {
			t.Errorf("%s: %v", to, err)
		}
	}
}

// A log whose arrival line cannot be written is not kept, so the next run fetches and records it.
func TestNoLogWithoutItsArrivalLine(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("log")) }))
	defer srv.Close()
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, common.ArrivalFile), 0o755) // fetched.tsv can't be opened for writing
	if _, err := fetchLog(context.Background(), srv.Client(), srv.URL+"/a.log", filepath.Join(dir, "a.log"), time.Now); err == nil {
		t.Fatal("no error")
	}
	if _, err := os.Stat(filepath.Join(dir, "a.log")); err == nil {
		t.Error("the log was kept without its arrival line")
	}
	if left, _ := filepath.Glob(filepath.Join(dir, ".*.tmp")); len(left) != 0 {
		t.Errorf("left %v", left)
	}
}

// A wait is saved when it is received, not only at the end of a run.
func TestAWaitIsSavedAtOnce(t *testing.T) {
	dir := t.TempDir()
	until := time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)
	waits{}.note(dir, &waitError{host: "cqww.com", until: until, code: 429})
	if w, err := loadWaits(dir); err != nil || !w["cqww.com"].Equal(until) {
		t.Fatal(w, err)
	}
}

// A line cut short is ended before the next is appended, and is not read as a record.
func TestACutShortLineIsNotARecord(t *testing.T) {
	dir := t.TempDir()
	// Cut inside the note: six fields and a whole hash, but no line end.
	os.WriteFile(filepath.Join(dir, common.ArrivalFile), []byte(common.ArrivalHeader+"k1abc.log\t83\t"+strings.Repeat("a", 64)+"\t\tu\trecorded 2026"), 0o664)
	if rec, _ := recorded(dir); rec["k1abc.log"] {
		t.Error("an unterminated line read as a record")
	}
	if err := common.RecordArrival(dir, common.Arrival{File: "w1aw.log", Bytes: 1, SHA256: strings.Repeat("c", 64), FetchedAt: time.Now(), URL: "u"}); err != nil {
		t.Fatal(err)
	}
	rec, _ := recorded(dir)
	if rec["k1abc.log"] || !rec["w1aw.log"] {
		t.Errorf("%v", rec)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, common.ArrivalFile)); strings.Contains(string(b), "k1abc") {
		t.Errorf("the fragment was kept:\n%s", b)
	}
}

// A 404 is not asked again until the folder's listing is read again.
func TestA404IsRememberedUntilTheListingIsReadAgain(t *testing.T) {
	dir := t.TempDir()
	noteNotServed(dir, "gone.log")
	if fi, _ := os.Stat(filepath.Join(dir, notServedFile)); fi.Mode().Perm() != 0o664 {
		t.Errorf("not-served.txt %v", fi.Mode().Perm())
	}
	if k, _ := notServedNames(dir, false); !k["gone.log"] {
		t.Error("forgotten while the listing is unchanged")
	}
	if k, _ := notServedNames(dir, true); len(k) != 0 {
		t.Error("kept after the listing was read again")
	}
	if k, _ := notServedNames(dir, false); len(k) != 0 {
		t.Error("not forgotten for good")
	}
}

// A folder made by any account is group-writable and setgid, whatever the umask.
func TestFoldersAreMadeShared(t *testing.T) {
	old := syscall.Umask(0o022)
	defer syscall.Umask(old)
	p := filepath.Join(t.TempDir(), "cq-ww", "2026cw")
	if err := mkdirShared(p); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{p, filepath.Dir(p)} {
		fi, _ := os.Stat(d)
		if fi.Mode().Perm() != 0o775 || fi.Mode()&os.ModeSetgid == 0 {
			t.Errorf("%s: %v", d, fi.Mode())
		}
	}
	if err := mkdirShared(p); err != nil {
		t.Error("again:", err)
	}
}

// The pacing wait is not counted against the server's time to answer.
func TestThePaceIsNotTheTimeout(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) }))
	defer srv.Close()
	c := srv.Client()
	c.Transport = &pacer{next: c.Transport, gap: 150 * time.Millisecond, timeout: 100 * time.Millisecond}
	for i := 0; i < 2; i++ {
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		io.ReadAll(resp.Body)
		resp.Body.Close()
	}
}

func TestAnUnreadableSeriesIsAnError(t *testing.T) {
	dest := t.TempDir()
	os.MkdirAll(filepath.Join(dest, "cq-ww", "2026cw"), 0o755)
	os.Chmod(filepath.Join(dest, "cq-ww"), 0o000)
	defer os.Chmod(filepath.Join(dest, "cq-ww"), 0o755)
	if os.Geteuid() == 0 {
		t.Skip("root reads anything")
	}
	if _, err := logFolders(dest); err == nil {
		t.Error("an unreadable series skipped")
	}
}

// The gap runs from the end of an answer: a slow answer doesn't shorten the wait after it.
func TestTheGapRunsFromTheAnswer(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		at = append(at, time.Now())
		first := len(at) == 1
		mu.Unlock()
		if first {
			time.Sleep(80 * time.Millisecond) // slower than the gap
		}
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	c := srv.Client()
	c.Transport = &pacer{next: c.Transport, gap: 60 * time.Millisecond}
	for i := 0; i < 2; i++ {
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		io.ReadAll(resp.Body)
		resp.Body.Close()
	}
	mu.Lock()
	defer mu.Unlock()
	if gap := at[1].Sub(at[0]); gap < 135*time.Millisecond {
		t.Errorf("second request %v after the first: the slow answer ate the gap", gap)
	}
}

func TestTheOldArchivesParentIsRefused(t *testing.T) {
	root := t.TempDir()
	if checkArchive(root) != nil {
		t.Error("a plain archive refused")
	}
	os.Mkdir(filepath.Join(root, "_v2"), 0o755)
	if checkArchive(root) == nil {
		t.Error("the parent of _v2 accepted")
	}
}

func TestAListingIsSharedWhateverTheUmask(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)
	p := filepath.Join(t.TempDir(), "manifest.txt")
	if err := writeManifest(p, []logEntry{{Callsign: "k1abc"}}); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(p); fi.Mode().Perm() != 0o664 {
		t.Errorf("manifest.txt %v", fi.Mode().Perm())
	}
}
