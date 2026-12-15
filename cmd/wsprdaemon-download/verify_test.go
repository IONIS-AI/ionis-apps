package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMonthCountsThatAreNotMonthCountsAreRefused(t *testing.T) {
	from := time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC)
	to := from.AddDate(0, 1, 0)
	if got, err := parseMonthCounts([]byte("2024-05-01\t10\n2024-05-31\t0\n"), from, to); err != nil || got["2024-05-01"] != 10 || len(got) != 2 {
		t.Fatalf("a good answer: %v %v", got, err)
	}
	for name, a := range map[string]string{
		"another month": "2024-06-01\t10\n",
		"not a count":   "2024-05-01\tten\n",
		"negative":      "2024-05-01\t-1\n",
		"twice":         "2024-05-01\t1\n2024-05-01\t2\n",
		"three fields":  "2024-05-01\t1\t2\n",
		"an exception":  "2024-05-01\t1\nCode: 241. DB::Exception\n",
	} {
		if _, err := parseMonthCounts([]byte(a), from, to); err == nil {
			t.Errorf("%s: accepted %q", name, a)
		}
	}
}

func TestCompareReportsEveryKindOfDifference(t *testing.T) {
	files := map[string]int64{"2024-05-01": 10, "2024-05-02": 10, "2024-05-03": 10, "2024-05-04": 7, "2024-05-06": 0}
	server := map[string]int64{"2024-05-01": 10, "2024-05-02": 12, "2024-05-03": 9, "2024-05-05": 4}
	var w bytes.Buffer
	st := compare(&w, "spots", files, server)
	if st.Equal != 2 || st.More != 1 || st.MoreRows != 2 || st.Fewer != 1 || st.FewerRows != 1 ||
		st.OnlyFile != 1 || st.OnlyServer != 1 || st.OnlyServerRows != 4 {
		t.Errorf("stats %+v", st)
	}
	for _, want := range []string{"2024-05-02: file 10, server 12 (+2)", "2024-05-03: file 10, server 9 (-1)",
		"2024-05-04: file 7, server none", "2024-05-05: no file, server 4"} {
		if !strings.Contains(w.String(), want) {
			t.Errorf("report lacks %q:\n%s", want, w.String())
		}
	}
	if strings.Contains(w.String(), "2024-05-01") || strings.Contains(w.String(), "2024-05-06") {
		t.Errorf("an equal day was reported:\n%s", w.String())
	}
}

// One request per month, bounded by the first and last day fetched, rotated and paced; nothing on
// disk changes.
func TestVerifyAsksOncePerMonthAndChangesNothing(t *testing.T) {
	dest := t.TempDir()
	dir := filepath.Join(dest, "spots")
	os.MkdirAll(dir, 0o755)
	for d, rows := range map[string]int64{"2024-04-29": 5, "2024-04-30": 5, "2024-05-01": 5, "2024-05-02": 5} {
		writeRecord(filepath.Join(dir, d+".parquet.fetch.json"), FetchRecord{File: d + ".parquet", Table: "spots", Day: d, Rows: rows})
	}
	before, _ := os.ReadDir(dir)
	var mu sync.Mutex
	var asked []string
	re := regexp.MustCompile(`time >= toDateTime\('([^']+)', 'UTC'\) AND time < toDateTime\('([^']+)', 'UTC'\)`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		m := re.FindStringSubmatch(q)
		mu.Lock()
		asked = append(asked, m[1]+".."+m[2])
		mu.Unlock()
		if strings.HasPrefix(m[1], "2024-04") {
			w.Write([]byte("2024-04-29\t5\n2024-04-30\t6\n"))
		} else {
			w.Write([]byte("2024-05-01\t5\n2024-05-02\t5\n"))
		}
	}))
	defer srv.Close()
	f, c := newFetcher(t, srv.URL)
	var out bytes.Buffer
	if err := f.verify(context.Background(), &out, dest, []string{"spots"}); err != nil {
		t.Fatal(err)
	}
	want := []string{"2024-04-29 00:00:00..2024-05-01 00:00:00", "2024-05-01 00:00:00..2024-05-03 00:00:00"}
	if strings.Join(asked, "|") != strings.Join(want, "|") {
		t.Errorf("asked %v, want %v", asked, want)
	}
	if !strings.Contains(out.String(), "2024-04-30: file 5, server 6 (+1)") || !strings.Contains(out.String(), "4 days compared, 3 equal; server more on 1 days (+1 rows)") {
		t.Errorf("report:\n%s", out.String())
	}
	if len(c.slept) == 0 {
		t.Error("the second request was not paced")
	}
	after, _ := os.ReadDir(dir)
	if len(after) != len(before) {
		t.Errorf("verify changed the folder: %d entries, was %d", len(after), len(before))
	}
}
