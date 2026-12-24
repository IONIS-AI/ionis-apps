// The opening inventory (IONIS Data Spec LAKE.md, IONIS-LAKE-0011, -0020, -0021): lake-sync -opening.
//
// Run once, when the lake opens. It lists every file in the spools it is given, with its size, SHA-256
// and modification time, and decides what each one is:
//
//	raw          a fetch: copied into raw/ as a revision, with a receipt made from the collector's
//	             own record of it (fetched.tsv, .fetch.json, history/*.meta.json) where there is one
//	record       one of those records; what it says goes into the receipt, and it is not copied
//	receipt      a receipt the collectors wrote since 4.31.0: that fetch is the hourly sync's, not ours
//	state        history we made that survives nowhere else (IONIS-LAKE-0020): copied to state/
//	operational  a log, script, lock or ETag file: listed, not copied
//	unmapped     a spool the lake does not take yet: listed, not copied
//	link, other  not a regular file: listed, never followed
//
// A fetch whose time was recorded is the revision rev=<that time>, its receipt's fetched_at_precision
// saying how fine the record was. One never recorded is rev=opening-<date>-<sha256[:12]>: as we held
// it when the lake opened. Identical bytes of one file are one revision, dated by the earliest record;
// the other copies are listed with duplicate_of. Every copy is read back past the cache and checked, as
// the hourly sync's are, and nothing in the lake is replaced.
//
// The inventory (inventory.parquet, inventory-summary.md, SHA256SUMS last) is written to
// manifests/opening-<date>/ only when every file was listed and every copy made: it certifies what
// the lake opened with, and is made once per lake. Any problem in listing the files means nothing is
// copied; the inventory then goes to -out, as it does with -dry-run, for the problems to be fixed.
package main

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/IONIS-AI/ionis-apps/internal/receipt"
)

// entry is one file in a spool, and what the inventory made of it.
type entry struct {
	spool, rel, abs string
	kind            string
	mode            fs.FileMode
	bytes           int64
	sha             string
	mtime           time.Time

	// raw and state only
	source   string
	part     map[string]any
	partDir  string // the partition as the lake's folder path
	name     string // the file's name in the lake
	gz       bool   // stored gzipped by us: the fetch is the content
	meta     bool   // solar history: the fetch's record is the .meta.json beside it
	coll     string // the collector that writes receipts for it (as receipts name it), if one does
	keptMeta string // wspr.live: the .meta.json of a kept copy
	era      bool   // its record is one KeepFetch wrote with a receipt (it has received_at)
	cBytes   int64  // the fetch's size and SHA-256 (the content, for gz)
	cSHA     string
	status   string // ok or quarantined
	reason   string
	stateOf  string // state: the state set's name

	// from the collector's record, if any
	fetched   *time.Time
	precision string
	origin    receipt.Origin
	upstream  receipt.Upstream
	collector string
	rows      *int64

	rev, target, dupOf, result string
}

// Row is one line of inventory.parquet.
type Row struct {
	Spool        string `parquet:"spool"`
	Path         string `parquet:"path"`
	Kind         string `parquet:"kind"`
	Bytes        int64  `parquet:"bytes"`
	SHA256       string `parquet:"sha256"`
	Mtime        string `parquet:"mtime"`
	Source       string `parquet:"source"`
	ContentBytes int64  `parquet:"content_bytes"`
	ContentSHA   string `parquet:"content_sha256"`
	Rev          string `parquet:"rev"`
	Precision    string `parquet:"fetched_at_precision"`
	Status       string `parquet:"status"`
	LakeTarget   string `parquet:"lake_target"`
	DuplicateOf  string `parquet:"duplicate_of"`
	Result       string `parquet:"result"`
}

// fetchRec is a collector's record of one fetch, keyed by source, partition, name and SHA-256.
type fetchRec struct {
	at        time.Time
	precision string
	origin    receipt.Origin
	upstream  receipt.Upstream
	collector string
	rows      *int64
}

type roots struct {
	live, data, wd, solar string
	states                map[string]string // -state: folder -> state set name
	lake                  string            // where a receipted fetch no spool file holds may already be
	attach                []string          // -attach: documents written into the manifest beside the inventory
	exclude               map[string]bool   // -exclude: exact folders left out by the owner's choice, never opened
}

var (
	dayFile    = regexp.MustCompile(`^(\d{4})/(\d{2})/(\d{2})\.jsonl\.gz$`)
	keptDay    = regexp.MustCompile(`^history/(\d{4})/(\d{2})/(\d{2})\.\d{8}T\d{6}Z\.[0-9a-f]{12}\.jsonl\.gz\.kept$`)
	monthFile  = regexp.MustCompile(`^(?:history/)?(wsprspots-(\d{4})-(\d{2})\.csv\.gz)(?:\.\d{8}T\d{6}Z\.[0-9a-f]{12}\.kept)?$`)
	wdFile     = regexp.MustCompile(`^(spots|noise)/((\d{4})-(\d{2})-(\d{2})\.parquet)$`)
	wdKept     = regexp.MustCompile(`^history/(spots|noise)/((\d{4})-(\d{2})-(\d{2}))\.\d{8}T\d{6}Z\.[0-9a-f]{12}\.parquet\.kept$`)
	extractDay = regexp.MustCompile(`^wsprdaemon-extract/spots-minute-0-9/((\d{4})-(\d{2})-(\d{2})\.parquet)$`)
	refetchDay = regexp.MustCompile(`^wspr-live-(refetch|quarantine)-(\d{4}-\d{2}-\d{2})/(?:[a-z]+/)?(\d{4})/(\d{2})/(\d{2})\.jsonl\.gz$`)
	stampGz    = regexp.MustCompile(`^(history|live-history|dscovr-rtsw)/(\d{4})/(\d{2})/(\d{2})/(\d{6})-(?:\d+-)?([A-Za-z0-9][A-Za-z0-9._-]*?)(?:-\d+)?\.gz$`)
	asServed   = regexp.MustCompile(`^(?:dscovr/[a-z0-9]+|goes-xrs/goes\d+)/\d{4}/\d{2}/([A-Za-z0-9][A-Za-z0-9._-]*\.nc(?:\.gz)?)(?:\.\d{8}T\d{6}Z\.[0-9a-f]{12}\.kept)?$`)
	operFile   = regexp.MustCompile(`(\.log|\.sh|\.days|\.lock|\.etag|\.partial|\.tmp)$|(^|/)\.[^/]*lock$|(^|/)\.partial-`)
	falseZeros = regexp.MustCompile(`^(?:dscovr-rtsw/)?history/false-zeros-[^/]+/[^/]+$`)
	wdExtract  = regexp.MustCompile(`^spots-minute-0-9/((\d{4})-(\d{2})-(\d{2})\.parquet)$`)
	wsprnetTSV = regexp.MustCompile(`^wsprspots-(\d{4})-(\d{2})\.csv\.gz$`)
)

// classify decides what one file is, from where it is.
func classify(e *entry, r roots) {
	under := func(root string) (string, bool) {
		if root == "" {
			return "", false
		}
		rel, err := filepath.Rel(root, e.abs)
		if err != nil || rel == ".." || strings.HasPrefix(rel, "../") {
			return "", false
		}
		return filepath.ToSlash(rel), true
	}
	e.kind, e.status = "unmapped", "ok"
	if !e.mode.IsRegular() {
		e.kind = "other"
		if e.mode&fs.ModeSymlink != 0 {
			e.kind = "link"
		}
		return
	}
	n := func(s string) int { v, _ := strconv.Atoi(s); return v }
	ymd := func(y, m, d string) (map[string]any, string) {
		return map[string]any{"year": n(y), "month": n(m), "day": n(d)}, fmt.Sprintf("year=%s/month=%s/day=%s", y, m, d)
	}
	isReceipt := func(rel string) bool { return strings.HasPrefix(rel, "receipts/") }
	isRecord := func(rel string) bool {
		b := filepath.Base(rel)
		return b == "fetched.tsv" || b == "README.md" || strings.HasSuffix(b, ".meta.json") ||
			strings.HasSuffix(b, ".fetch.json") || strings.HasSuffix(b, ".fetch.json.kept") || strings.HasSuffix(b, ".provenance.json")
	}
	raw := func(source string, part map[string]any, partDir, name string) {
		e.kind, e.source, e.part, e.partDir, e.name = "raw", source, part, partDir, name
		e.coll = map[string]string{"wspr.live": "wspr-live-download", "wsprnet": "wspr-download", "wsprdaemon": "wsprdaemon-download"}[source]
	}
	extract := func(m []string) { // scripts/wsprdaemon-backfill.sh's minutes 0-9, from WsprDaemon's server
		p, d := ymd(m[2], m[3], m[4])
		p["table"] = "spots_minute_0_9"
		raw("wsprdaemon", p, "table=spots_minute_0_9/"+d, m[1])
		e.coll = ""
		e.origin = receipt.Origin{URL: "https://wsprdaemon.org",
			Query: "SELECT * FROM wsprdaemon.spots WHERE toMinute(time) < 10 (one UTC day, FORMAT Parquet)"}
		e.collector = "scripts/wsprdaemon-backfill.sh"
	}
	for dir, set := range r.states {
		if rel, ok := under(dir); ok {
			e.kind, e.stateOf, e.name = "state", set, rel
			return
		}
	}
	switch {
	case func() bool { _, ok := under(r.live); return ok }():
		rel, _ := under(r.live)
		if m := dayFile.FindStringSubmatch(rel); m != nil {
			p, d := ymd(m[1], m[2], m[3])
			raw("wspr.live", p, d, m[3]+".jsonl.gz")
		} else if m := keptDay.FindStringSubmatch(rel); m != nil {
			p, d := ymd(m[1], m[2], m[3])
			raw("wspr.live", p, d, m[3]+".jsonl.gz")
			e.keptMeta = strings.TrimSuffix(e.abs, ".kept") + ".meta.json"
		} else if isReceipt(rel) {
			e.kind = "receipt"
		} else if isRecord(rel) {
			e.kind = "record"
		} else if operFile.MatchString(rel) {
			e.kind = "operational"
		}
	case func() bool { _, ok := under(r.wd); return ok }():
		rel, _ := under(r.wd)
		if m := wdFile.FindStringSubmatch(rel); m != nil {
			p, d := ymd(m[3], m[4], m[5])
			p["table"] = m[1]
			raw("wsprdaemon", p, "table="+m[1]+"/"+d, m[2])
		} else if m := wdExtract.FindStringSubmatch(rel); m != nil {
			extract(m)
		} else if m := wdKept.FindStringSubmatch(rel); m != nil {
			p, d := ymd(m[3], m[4], m[5])
			p["table"] = m[1]
			raw("wsprdaemon", p, "table="+m[1]+"/"+d, m[2]+".parquet")
		} else if isReceipt(rel) {
			e.kind = "receipt"
		} else if isRecord(rel) {
			e.kind = "record"
		} else if operFile.MatchString(rel) {
			e.kind = "operational"
		}
	case func() bool { _, ok := under(r.solar); return ok }():
		rel, _ := under(r.solar)
		if falseZeros.MatchString(rel) {
			// solar.dscovr's rows as they were before dscovr-ingest -null-false-zeros restored their NULLs: ours, not refetchable
			e.kind, e.stateOf, e.name = "state", "dscovr_false_zeros", filepath.Base(filepath.Dir(rel))+"/"+filepath.Base(rel)
		} else if isReceipt(rel) {
			e.kind = "receipt"
		} else if isRecord(rel) {
			e.kind = "record"
		} else if operFile.MatchString(rel) {
			e.kind = "operational"
		} else if rel == "live_conditions.json" {
			e.kind = "derived" // solar-live-update's, computed here from the feeds it keeps in live-history/
		} else if !strings.Contains(rel, "/") && safeName.MatchString(rel) {
			raw("solar", map[string]any{"file": rel}, "file="+rel, rel)
		} else if m := stampGz.FindStringSubmatch(rel); m != nil {
			raw("solar", map[string]any{"file": m[6]}, "file="+m[6], m[6])
			e.gz, e.meta = true, m[1] == "history"
			// history/ is KeepFetch's, for several programs: its record says whether it had a receipt (era).
			// live-history/ holds copies of solar-download's files, not fetches of its own.
			e.coll = map[string]string{"dscovr-rtsw": "dscovr-ingest"}[m[1]]
			if !e.meta { // history's time is in its .meta.json; these have only the name's
				t, err := time.Parse("20060102150405", m[2]+m[3]+m[4]+m[5])
				if err == nil {
					e.fetched, e.precision = &t, "second"
					e.collector = map[string]string{"live-history": "solar-live-update", "dscovr-rtsw": "dscovr-ingest"}[m[1]]
				}
			}
		} else if m := asServed.FindStringSubmatch(rel); m != nil {
			raw("solar", map[string]any{"file": m[1]}, "file="+m[1], m[1])
			e.coll = "goes-xrs-download"
			if strings.HasPrefix(rel, "dscovr/") {
				e.coll = "dscovr-archive-download"
			}
		} else if isReceipt(rel) {
			e.kind = "receipt"
		} else if isRecord(rel) {
			e.kind = "record"
		} else if operFile.MatchString(rel) {
			e.kind = "operational"
		}
	case func() bool { _, ok := under(r.data); return ok }():
		rel, _ := under(r.data)
		if m := monthFile.FindStringSubmatch(rel); m != nil {
			raw("wsprnet", map[string]any{"year": n(m[2]), "month": n(m[3])}, fmt.Sprintf("year=%s/month=%s", m[2], m[3]), m[1])
		} else if m := refetchDay.FindStringSubmatch(rel); m != nil {
			p, d := ymd(m[3], m[4], m[5])
			raw("wspr.live", p, d, m[5]+".jsonl.gz")
			e.coll = "" // a one-off refetch's folder, not the collector's spool
			if m[1] == "quarantine" {
				e.status, e.reason = "quarantined", "set aside in wspr-live-quarantine-"+m[2]+" when it was refetched"
			}
		} else if m := extractDay.FindStringSubmatch(rel); m != nil {
			extract(m)
		} else if strings.HasPrefix(rel, "wspr-bronze-export-") && strings.Count(rel, "/") == 1 {
			e.kind, e.stateOf, e.name = "state", "wspr_bronze_export", filepath.Base(rel)
		} else if isReceipt(rel) {
			e.kind = "receipt"
		} else if isRecord(rel) || strings.HasSuffix(rel, ".etag") {
			e.kind = "record" // a WSPRnet month's ETag goes into its receipt
		} else if operFile.MatchString(rel) {
			e.kind = "operational"
		}
	}
	if e.kind == "raw" && e.source == "wsprnet" && e.origin.URL == "" {
		e.origin.URL = "https://wsprnet.org/archive/" + e.name
	}
}

// hashEntry reads e once: its own size and SHA-256, and for a gzip we made, the content's too.
func hashEntry(e *entry) error {
	f, err := os.Open(e.abs)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if !e.gz {
		n, err := io.Copy(h, f)
		e.bytes, e.sha = n, hex.EncodeToString(h.Sum(nil))
		e.cBytes, e.cSHA = e.bytes, e.sha
		return err
	}
	pr, pw := io.Pipe()
	type res struct {
		n   int64
		sum string
		err error
	}
	done := make(chan res, 1)
	go func() {
		zr, err := gzip.NewReader(pr)
		if err != nil {
			pr.CloseWithError(err)
			done <- res{err: err}
			return
		}
		ch := sha256.New()
		n, err := io.Copy(ch, zr)
		if err == nil {
			_, err = io.Copy(io.Discard, pr) // anything after the gzip stream is still hashed above
		}
		pr.CloseWithError(err)
		done <- res{n, hex.EncodeToString(ch.Sum(nil)), err}
	}()
	n, err := io.Copy(io.MultiWriter(h, pw), f)
	pw.CloseWithError(err)
	c := <-done
	e.bytes, e.sha, e.cBytes, e.cSHA = n, hex.EncodeToString(h.Sum(nil)), c.n, c.sum
	if err == nil {
		err = c.err
	}
	return err
}

func recKey(source, partDir, name, sha string) string {
	return source + "|" + partDir + "|" + name + "|" + sha
}

// parseTime reads a record's fetch time and how fine it is.
func parseTime(s string) (time.Time, string, bool) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, "", false
	}
	p := "second"
	if i := strings.IndexByte(s, '.'); i >= 0 {
		digits := 0
		for _, c := range s[i+1:] {
			if c < '0' || c > '9' {
				break
			}
			digits++
		}
		p = "millisecond"
		if digits > 3 {
			p = "microsecond"
		}
	}
	return t.UTC(), p, true
}

// records indexes the collectors' records of fetches: what each says about which bytes, and when.
func records(es []*entry, r roots) (map[string]fetchRec, []string) {
	idx := map[string]fetchRec{}
	var problems []string
	add := func(k string, f fetchRec) {
		if old, ok := idx[k]; !ok || f.at.Before(old.at) {
			idx[k] = f // the earliest record of the same bytes dates them
		}
	}
	for _, e := range es {
		if e.kind != "record" {
			continue
		}
		b := filepath.Base(e.abs)
		dir := filepath.Dir(e.abs)
		switch {
		case b == "fetched.tsv":
			f, err := os.Open(e.abs)
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", e.abs, err))
				continue
			}
			sc := bufio.NewScanner(f)
			sc.Buffer(make([]byte, 64*1024), 16<<20)
			for sc.Scan() {
				c := strings.Split(sc.Text(), "\t")
				if len(c) < 5 || c[0] == "file" {
					continue
				}
				t, p, ok := parseTime(c[3])
				if !ok {
					continue
				}
				fr := fetchRec{at: t, precision: p, origin: receipt.Origin{URL: c[4]}}
				if m := wsprnetTSV.FindStringSubmatch(c[0]); m != nil {
					add(recKey("wsprnet", "year="+m[1]+"/month="+m[2], c[0], c[2]), fr)
				} else if strings.HasSuffix(c[0], ".jsonl.gz") { // wspr.live: <dir> is YYYY/MM
					m := filepath.Base(dir)
					y := filepath.Base(filepath.Dir(dir))
					d := strings.TrimSuffix(c[0], ".jsonl.gz")
					add(recKey("wspr.live", "year="+y+"/month="+m+"/day="+d, c[0], c[2]), fr)
				} else {
					add(recKey("solar", "file="+c[0], c[0], c[2]), fr)
				}
			}
			if err := sc.Err(); err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", e.abs, err))
			}
			f.Close()
		case strings.HasSuffix(b, ".fetch.json") || strings.HasSuffix(b, ".fetch.json.kept"):
			var rec struct {
				File, Table, Day, Server, Query, SHA256, Downloader string
				ServerDisplayName                                   string `json:"server_display_name"`
				FetchedAt                                           string `json:"fetched_at"`
				Rows                                                *int64
			}
			if !readJSON(e.abs, &rec, &problems) {
				continue
			}
			t, p, ok := parseTime(rec.FetchedAt)
			if !ok || len(rec.Day) != 10 {
				continue
			}
			add(recKey("wsprdaemon", "table="+rec.Table+"/year="+rec.Day[:4]+"/month="+rec.Day[5:7]+"/day="+rec.Day[8:], rec.File, rec.SHA256),
				fetchRec{at: t, precision: p, origin: receipt.Origin{URL: "https://" + rec.Server, Query: rec.Query, Server: rec.ServerDisplayName},
					collector: rec.Downloader, rows: rec.Rows})
		}
	}
	return idx, problems
}

func readJSON(path string, v any, problems *[]string) bool {
	b, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(b, v)
	}
	if err != nil {
		*problems = append(*problems, fmt.Sprintf("%s: %v", path, err))
		return false
	}
	return true
}

// solarMeta reads the .meta.json beside a solar history entry.
func solarMeta(e *entry, problems *[]string) {
	var rec struct {
		File, URL, ETag, Collector, SHA256 string
		FetchedAt                          string `json:"fetched_at"`
		ReceivedAt                         string `json:"received_at"`
		LastModified                       string `json:"last_modified"`
	}
	meta := strings.TrimSuffix(e.abs, ".gz") + ".meta.json"
	fi, err := os.Lstat(meta)
	if err != nil {
		return
	}
	if !fi.Mode().IsRegular() {
		*problems = append(*problems, meta+": not a regular file: not read")
		return
	}
	if !readJSON(meta, &rec, problems) {
		return
	}
	if rec.SHA256 != e.cSHA {
		e.result = "refused: its record names other bytes"
		*problems = append(*problems, fmt.Sprintf("%s: its .meta.json names sha256 %s, the file holds %s", e.abs, rec.SHA256, e.cSHA))
		return
	}
	e.era = rec.ReceivedAt != ""
	at := rec.ReceivedAt
	if at == "" {
		at = rec.FetchedAt
	}
	if t, p, ok := parseTime(at); ok {
		e.fetched, e.precision = &t, p
	}
	e.origin = receipt.Origin{URL: rec.URL}
	e.upstream = receipt.Upstream{ETag: receipt.Optional(rec.ETag), LastModified: receipt.Optional(rec.LastModified)}
	e.collector = rec.Collector
	if e.collector == "" {
		e.collector = "solar-download"
	}
}

// receiptedAs is a fetch a collector's receipt names: the hourly sync's to copy.
type receiptedAs struct {
	target, rev, precision string
	bytes                  int64
}

// keptMeta reads a wspr.live kept copy's record: a copy kept damaged is quarantined, never certified ok.
func keptMeta(e *entry, problems *[]string) {
	fi, err := os.Lstat(e.keptMeta)
	if err != nil {
		return
	}
	var rec struct {
		SHA256  string `json:"sha256"`
		Rows    *int64 `json:"rows"`
		RowsErr string `json:"rows_error"`
	}
	if !fi.Mode().IsRegular() {
		*problems = append(*problems, e.keptMeta+": not a regular file: not read")
		return
	}
	if !readJSON(e.keptMeta, &rec, problems) {
		return
	}
	if rec.SHA256 != e.cSHA {
		e.result = "refused: its record names other bytes"
		*problems = append(*problems, fmt.Sprintf("%s: its .meta.json names sha256 %s, the file holds %s", e.abs, rec.SHA256, e.cSHA))
		return
	}
	if rec.Rows != nil && e.rows == nil {
		e.rows = rec.Rows
	}
	if rec.RowsErr != "" {
		e.status, e.reason = "quarantined", "kept damaged: "+rec.RowsErr
	}
}

// collectorName is the program a receipt's collector names: "ionis-goes-xrs-download/1.0 (+…)" and
// "wspr-download/4.31.0 (ionis-apps)" are goes-xrs-download and wspr-download.
func collectorName(c string) string {
	c, _, _ = strings.Cut(c, " ")
	c, _, _ = strings.Cut(c, "/")
	return strings.TrimPrefix(c, "ionis-")
}

// spoolReceipts indexes the receipts the collectors wrote, checked as the hourly sync checks them; a
// receipt it would refuse is a problem, not a fetch left to it. since is when each source's receipts begin.
func spoolReceipts(es []*entry, rt roots, problems *[]string) (map[string]receiptedAs, map[string]time.Time, map[string]bool) {
	idx, since, revs := map[string]receiptedAs{}, map[string]time.Time{}, map[string]bool{}
	for _, s := range sources(rt.live, rt.data, rt.solar) {
		dir := filepath.Join(s.spool, "receipts") + string(filepath.Separator)
		for _, e := range es {
			if e.kind != "receipt" || !strings.HasPrefix(e.abs, dir) || !strings.HasSuffix(e.abs, ".receipt.json") ||
				!strings.Contains(filepath.Base(e.abs), "."+s.name+".") {
				continue
			}
			var r receipt.Receipt
			if !readJSON(e.abs, &r, problems) {
				continue
			}
			bad := r.ReceiptVersion != receipt.Version || r.Source != s.name || !revFolder.MatchString(r.Rev) || len(r.Files) == 0
			pd, err := s.part(r.Partition)
			for _, f := range r.Files {
				bad = bad || !safeName.MatchString(f.Name) || f.Name == "_receipt.json" || len(f.SHA256) != 64
			}
			if bad || err != nil {
				*problems = append(*problems, e.abs+": a receipt the hourly sync would refuse")
				continue
			}
			t, _ := time.Parse(receipt.RevLayout, r.Rev)
			if c := collectorName(r.Collector); c != "" {
				if old, ok := since[c]; !ok || t.Before(old) {
					since[c] = t
				}
			}
			for _, f := range r.Files {
				k := recKey(r.Source, pd, f.Name, f.SHA256)
				revs[k+"|"+r.Rev] = true
				if old, ok := idx[k]; !ok || r.Rev < old.rev { // the earliest receipt of the same bytes dates them
					idx[k] = receiptedAs{"raw/" + r.Source + "/" + pd + "/rev=" + r.Rev + "/" + f.Name, r.Rev, r.FetchedAtPrecision, f.Bytes}
				}
			}
		}
	}
	return idx, since, revs
}

// walk lists every file under each spool. An unreadable folder is a problem: the inventory would
// not be complete.
// excluded counts the folders walk left out (-exclude); the summary records only the count.
var excluded int

func walk(spools map[string]string, exclude map[string]bool) ([]*entry, []string) {
	excluded = 0
	var es []*entry
	var problems []string
	names := make([]string, 0, len(spools))
	for n := range spools {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		root := spools[n]
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", p, err))
				return nil
			}
			if d.IsDir() {
				if exclude[p] { // left out by the owner's choice: never read, nothing under it listed
					excluded++
					return filepath.SkipDir
				}
				return nil
			}
			fi, err := os.Lstat(p)
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", p, err))
				return nil
			}
			rel, _ := filepath.Rel(root, p)
			es = append(es, &entry{spool: n, rel: filepath.ToSlash(rel), abs: p, mode: fi.Mode(), mtime: fi.ModTime().UTC(), bytes: fi.Size()})
			return nil
		})
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", root, err))
		}
	}
	return es, problems
}

// inventory lists, classifies, hashes and dates every file; then decides each raw file's revision.
func inventory(spools map[string]string, r roots, date string, workers int) ([]*entry, []string) {
	es, problems := walk(spools, r.exclude)
	for _, e := range es {
		classify(e, r)
	}
	jobs := make(chan *entry)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for e := range jobs {
				if err := hashEntry(e); err != nil {
					mu.Lock()
					problems = append(problems, fmt.Sprintf("%s: %v", e.abs, err))
					mu.Unlock()
					e.result = "unreadable: " + err.Error()
				}
			}
		}()
	}
	for _, e := range es {
		if e.mode.IsRegular() {
			jobs <- e
		}
	}
	close(jobs)
	wg.Wait()

	idx, p := records(es, r)
	problems = append(problems, p...)
	rcpts, since, revs := spoolReceipts(es, r, &problems)
	etags := map[string]string{}
	for _, e := range es {
		if e.kind == "record" && strings.HasSuffix(e.abs, ".etag") {
			if b, err := os.ReadFile(e.abs); err == nil {
				etags[strings.TrimSuffix(e.abs, ".etag")] = strings.TrimSpace(string(b))
			}
		}
	}
	for _, e := range es {
		if e.kind != "raw" || e.cSHA == "" {
			continue
		}
		if e.meta {
			solarMeta(e, &problems)
		}
		if e.keptMeta != "" {
			keptMeta(e, &problems)
		}
		if f, ok := idx[recKey(e.source, e.partDir, e.name, e.cSHA)]; ok && e.fetched == nil {
			t := f.at
			e.fetched, e.precision, e.origin, e.collector = &t, f.precision, f.origin, f.collector
			if f.rows != nil {
				e.rows = f.rows
			}
		} else if e.source == "wsprdaemon" && !ok {
			// a day's .fetch.json beside it names other bytes: the file or its record is wrong
			if fi, err := os.Lstat(e.abs + ".fetch.json"); err == nil && fi.Mode().IsRegular() {
				e.result = "refused: its .fetch.json names other bytes"
				problems = append(problems, e.abs+": its .fetch.json names other bytes")
			}
		}
		if et, ok := etags[e.abs]; ok {
			e.upstream.ETag = receipt.Optional(et)
		}
	}

	// One revision per distinct fetch: identical bytes of one file are dated by the earliest record.
	groups := map[string][]*entry{}
	for _, e := range es {
		if e.kind == "raw" && e.cSHA != "" {
			k := recKey(e.source, e.partDir, e.name, e.cSHA)
			groups[k] = append(groups[k], e)
		}
	}
	targets := map[string]*entry{}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		g := groups[k]
		sort.SliceStable(g, func(i, j int) bool {
			a, b := g[i], g[j]
			if (a.fetched != nil) != (b.fetched != nil) {
				return a.fetched != nil
			}
			if a.fetched != nil && !a.fetched.Equal(*b.fetched) {
				return a.fetched.Before(*b.fetched)
			}
			if (a.status == "ok") != (b.status == "ok") {
				return a.status == "ok"
			}
			return a.abs < b.abs
		})
		c := g[0]
		for _, m := range g { // each record written with a receipt must have its own, not another fetch's of the same bytes
			if m.era && m.fetched != nil && !revs[k+"|"+m.fetched.UTC().Format(receipt.RevLayout)] {
				m.result = "refused: recorded with a receipt that is missing"
				problems = append(problems, m.abs+": its record is from a collector that wrote a receipt, and there is none: the collector retries it")
			}
		}
		if sy, ok := rcpts[k]; ok {
			c.result, c.target, c.rev, c.precision = "receipted: the hourly sync copies it", sy.target, sy.rev, sy.precision
			if sy.bytes != c.cBytes { // the hourly sync would find no file holding what it names
				c.result = "refused: its receipt names another size"
				problems = append(problems, fmt.Sprintf("%s: its receipt says %d bytes, the file holds %d", c.abs, sy.bytes, c.cBytes))
			}
		} else if st, ok := since[c.coll]; ok && c.coll != "" && c.fetched != nil && !c.fetched.Before(st) {
			// fetched since this collector began writing receipts, yet without one: the collector
			// retries it, and a revision the inventory made would conflict with the one it writes
			c.result = "refused: fetched after receipts began, but no receipt"
			problems = append(problems, c.abs+": fetched "+c.fetched.Format(time.RFC3339)+", after its collector's receipts began, with no receipt")
		} else if c.result != "" {
			// refused already (a record that names other bytes)
		} else {
			if c.fetched != nil {
				c.rev = c.fetched.UTC().Format(receipt.RevLayout)
			} else {
				c.rev, c.precision = "opening-"+date+"-"+c.cSHA[:12], "unknown"
			}
			c.target = "raw/" + c.source + "/" + c.partDir + "/rev=" + c.rev + "/" + c.name
			if o, ok := targets[c.target]; ok { // two different fetches recorded at the same second
				o.result, c.result = "refused: another fetch has the same revision", "refused: another fetch has the same revision"
				problems = append(problems, fmt.Sprintf("%s and %s: both %s", o.abs, c.abs, c.target))
			} else {
				targets[c.target] = c
			}
		}
		for _, d := range g[1:] {
			if strings.HasPrefix(d.result, "refused") {
				continue
			}
			d.rev, d.precision, d.target, d.dupOf, d.result = c.rev, c.precision, c.target, c.spool+"/"+c.rel, "duplicate"
		}
	}
	// A receipt whose bytes no file in the spools holds must already be in the lake: otherwise the
	// hourly sync can never copy it, and the opening would certify a fetch nobody has.
	rkeys := make([]string, 0, len(rcpts))
	for k := range rcpts {
		rkeys = append(rkeys, k)
	}
	sort.Strings(rkeys)
	for _, k := range rkeys {
		if _, ok := groups[k]; ok {
			continue
		}
		dir := filepath.Dir(filepath.Join(r.lake, filepath.FromSlash(rcpts[k].target)))
		if _, err := os.Lstat(filepath.Join(dir, "_receipt.json")); r.lake == "" || err != nil {
			problems = append(problems, fmt.Sprintf("%s: a receipt names bytes no spool file holds, and the lake doesn't have them", rcpts[k].target))
		}
	}
	stateAt := map[string]*entry{}
	for _, e := range es {
		switch {
		case e.kind == "state":
			e.target = "state/" + e.stateOf + "/version=1/" + e.name
			if o, ok := stateAt[e.target]; ok && o.sha != e.sha {
				o.result, e.result = "refused: other bytes for the same state file", "refused: other bytes for the same state file"
				problems = append(problems, fmt.Sprintf("%s and %s: both %s", o.abs, e.abs, e.target))
			} else if ok {
				e.dupOf, e.result = o.spool+"/"+o.rel, "duplicate"
			} else {
				stateAt[e.target] = e
			}
		case e.target == "" && e.kind != "raw":
			e.target = "none (" + map[string]string{"unmapped": "not yet mapped", "record": "a record: in the receipt",
				"receipt": "a receipt: the hourly sync's", "operational": "operational", "link": "a link, not followed",
				"other": "not a regular file", "derived": "made here from kept fetches"}[e.kind] + ")"
		}
	}
	return es, problems
}

// receiptOf is the receipt the lake's copy of e gets.
func receiptOf(e *entry) ([]byte, error) {
	r := receipt.Receipt{ReceiptVersion: receipt.Version, Source: e.source, Partition: e.part, Rev: e.rev,
		FetchedAtPrecision: e.precision, FileMtime: e.mtime.Format(time.RFC3339), Origin: e.origin, Upstream: e.upstream,
		Collector: e.collector, Status: e.status,
		Files: []receipt.File{{Name: e.name, Bytes: e.cBytes, SHA256: e.cSHA, Rows: e.rows, RowsBasis: "unknown"}}}
	if e.rows != nil {
		r.Files[0].RowsBasis = "counted"
	}
	if r.Collector == "" {
		r.Collector = "unknown"
	}
	if e.fetched != nil {
		s := e.fetched.UTC().Format(receipt.TimeLayout)
		r.FetchedAt = &s
	}
	why := "opening inventory: " + e.spool + "/" + e.rel
	if e.reason != "" {
		why += "; " + e.reason
	}
	r.Reason = why
	b, err := json.MarshalIndent(r, "", "  ")
	return append(b, '\n'), err
}

// copyAll copies every raw revision and state file the inventory decided on.
func copyAll(lake string, es []*entry) []string {
	var problems []string
	alts := map[string][]candidate{} // every copy of the same bytes, in case one changed since it was hashed
	for _, e := range es {
		if e.target != "" && strings.HasPrefix(e.target, "raw/") && (e.result == "" || e.result == "duplicate") {
			alts[e.target] = append(alts[e.target], candidate{path: e.abs, gz: e.gz})
		}
	}
	for _, e := range es {
		if e.result != "" || (e.kind != "raw" && e.kind != "state") {
			continue
		}
		f := receipt.File{Name: e.name, Bytes: e.cBytes, SHA256: e.cSHA}
		dst := filepath.Join(lake, filepath.FromSlash(e.target))
		root := filepath.Join(lake, strings.SplitN(e.target, "/", 2)[0])
		err := mkdirUnder(root, filepath.Dir(dst))
		if err == nil {
			err = errors.New("no copy of it holds the bytes it was hashed with: it changed during the inventory")
			for _, c := range append([]candidate{{path: e.abs, gz: e.gz}}, alts[e.target]...) {
				if matches(c, f) {
					err = copyVerified(c, f, dst)
					break
				}
			}
		}
		if err == nil && e.kind == "raw" {
			var b []byte
			if b, err = receiptOf(e); err == nil {
				rc := filepath.Join(filepath.Dir(dst), "_receipt.json")
				if old, rerr := os.ReadFile(rc); rerr == nil {
					if string(old) != string(b) {
						err = fmt.Errorf("%s is in the lake with another receipt", filepath.Dir(dst))
					}
				} else {
					err = writeReceipt(b, rc)
				}
			}
		}
		if err != nil {
			e.result = "failed: " + err.Error()
			problems = append(problems, fmt.Sprintf("%s: %v", e.abs, err))
		} else {
			e.result = "in the lake"
		}
	}
	return problems
}

func rows(es []*entry) []Row {
	out := make([]Row, 0, len(es))
	for _, e := range es {
		r := Row{Spool: e.spool, Path: e.rel, Kind: e.kind, Bytes: e.bytes, SHA256: e.sha, Mtime: e.mtime.Format(time.RFC3339),
			Source: e.source, Rev: e.rev, Precision: e.precision, LakeTarget: e.target, DuplicateOf: e.dupOf, Result: e.result}
		if e.kind == "raw" || e.kind == "state" {
			r.ContentBytes, r.ContentSHA, r.Status = e.cBytes, e.cSHA, e.status
		}
		out = append(out, r)
	}
	return out
}

func summary(es []*entry, date string, problems []string) string {
	type tot struct{ files, bytes int64 }
	by := map[string]map[string]*tot{}
	res := map[string]map[string]int64{}
	var spools []string
	for _, e := range es {
		if by[e.spool] == nil {
			by[e.spool], res[e.spool] = map[string]*tot{}, map[string]int64{}
			spools = append(spools, e.spool)
		}
		t := by[e.spool][e.kind]
		if t == nil {
			t = &tot{}
			by[e.spool][e.kind] = t
		}
		t.files++
		t.bytes += e.bytes
		if e.kind == "raw" || e.kind == "state" {
			r := e.result
			if i := strings.IndexByte(r, ':'); i > 0 {
				r = r[:i]
			}
			if r == "" {
				r = "not copied (dry run)"
			}
			res[e.spool][r]++
		}
	}
	sort.Strings(spools)
	var b strings.Builder
	fmt.Fprintf(&b, "# Opening inventory %s\n\nOne row per file in `inventory.parquet`. IONIS Data Spec LAKE.md, IONIS-LAKE-0021.\n\n", date)
	if excluded > 0 {
		fmt.Fprintf(&b, "%d folder(s) excluded by the owner's choice: not opened, not listed.\n\n", excluded)
	}
	for _, s := range spools {
		fmt.Fprintf(&b, "## %s\n\n| Kind | Files | Bytes |\n|---|---:|---:|\n", s)
		kinds := make([]string, 0)
		for k := range by[s] {
			kinds = append(kinds, k)
		}
		sort.Strings(kinds)
		for _, k := range kinds {
			fmt.Fprintf(&b, "| %s | %d | %d |\n", k, by[s][k].files, by[s][k].bytes)
		}
		if len(res[s]) > 0 {
			b.WriteString("\n| Raw and state files | Count |\n|---|---:|\n")
			rs := make([]string, 0)
			for k := range res[s] {
				rs = append(rs, k)
			}
			sort.Strings(rs)
			for _, k := range rs {
				fmt.Fprintf(&b, "| %s | %d |\n", k, res[s][k])
			}
		}
		b.WriteString("\n")
	}
	if len(problems) > 0 {
		fmt.Fprintf(&b, "## Problems (%d)\n\n", len(problems))
		for _, p := range problems {
			fmt.Fprintf(&b, "- %s\n", p)
		}
	}
	return b.String()
}

// writeManifest writes the inventory into dir: the Parquet, the summary, and SHA256SUMS last, so a
// folder with SHA256SUMS is complete. publish never replaces a file.
func writeManifest(dir string, es []*entry, sum string, attached map[string][]byte) error {
	tmp, err := os.CreateTemp("", "inventory-*.parquet")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	tmp.Close()
	if err := parquet.WriteFile(tmp.Name(), rows(es)); err != nil {
		return err
	}
	pq, err := os.ReadFile(tmp.Name())
	if err != nil {
		return err
	}
	files := []struct {
		name string
		b    []byte
	}{{"inventory.parquet", pq}, {"inventory-summary.md", []byte(sum)}}
	names := make([]string, 0, len(attached))
	for n := range attached {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		files = append(files, struct {
			name string
			b    []byte
		}{n, attached[n]})
	}
	var sums strings.Builder
	for _, f := range files {
		h := sha256.Sum256(f.b)
		fmt.Fprintf(&sums, "%s  %s\n", hex.EncodeToString(h[:]), f.name)
	}
	files = append(files, struct {
		name string
		b    []byte
	}{"SHA256SUMS", []byte(sums.String())})
	for _, f := range files {
		if err := writeReceipt(f.b, filepath.Join(dir, f.name)); err != nil {
			return err
		}
	}
	return nil
}

// opening is lake-sync -opening: the whole run.
func opening(lake, date, out string, spools map[string]string, r roots, workers int, dry bool) error {
	if !regexp.MustCompile(`^\d{8}$`).MatchString(date) {
		return fmt.Errorf("-opening %q: the inventory's date, YYYYMMDD", date)
	}
	manDir := filepath.Join(lake, "manifests", "opening-"+date)
	if !dry {
		ds, err := os.ReadDir(filepath.Join(lake, "manifests"))
		if err != nil {
			return fmt.Errorf("manifests: %w: can't tell whether the opening inventory was made", err)
		}
		for _, d := range ds {
			if !strings.HasPrefix(d.Name(), "opening-") {
				continue
			}
			p := filepath.Join(lake, "manifests", d.Name(), "SHA256SUMS")
			if _, err := os.Lstat(p); err == nil {
				return fmt.Errorf("%s is written already: the opening inventory is made once", filepath.Dir(p))
			} else if !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("%s: %w: can't tell whether the opening inventory was made", p, err)
			}
		}
	}
	r.lake = lake
	attached := map[string][]byte{} // read first: a document that can't be read stops the run before anything is copied
	for _, p := range r.attach {
		n := filepath.Base(p)
		if !safeName.MatchString(n) || n == "inventory.parquet" || n == "inventory-summary.md" || n == "SHA256SUMS" || attached[n] != nil {
			return fmt.Errorf("-attach %s: a name of its own is needed", p)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return fmt.Errorf("-attach: %w", err)
		}
		attached[n] = b
	}
	es, problems := inventory(spools, r, date, workers)
	log.Printf("%d files listed, %d problems", len(es), len(problems))
	if !dry && len(problems) == 0 { // nothing is copied from an inventory that is already not right
		problems = copyAll(lake, es)
	}
	sum := summary(es, date, problems)
	if dry || len(problems) > 0 {
		if out == "" {
			out = "."
		}
		if err := os.MkdirAll(out, 0o755); err != nil {
			return err
		}
		if err := parquet.WriteFile(filepath.Join(out, "inventory.parquet"), rows(es)); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(out, "inventory-summary.md"), []byte(sum), 0o644); err != nil {
			return err
		}
		for _, p := range problems {
			log.Print(p)
		}
		if len(problems) > 0 {
			return fmt.Errorf("%d problems: the inventory is in %s and is not certified; nothing is written to manifests/", len(problems), out)
		}
		return nil
	}
	if err := mkdirUnder(filepath.Join(lake, "manifests"), manDir); err != nil {
		return err
	}
	return writeManifest(manDir, es, sum, attached)
}
