package main

import (
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// The four inputs of the reload, in the merge rule's order of precedence (IONIS Data Spec,
// wspr.bronze derived_from.merge). rank is that order: where an id is in more than one input, the
// row comes from the lowest rank.
const (
	srcArchive = "archive"
	srcRefetch = "wspr.live refetch"
	srcDaily   = "wspr.live daily"
	srcExport  = "bronze 2026-05 export"
)

var ranks = map[string]uint8{srcArchive: 1, srcRefetch: 2, srcDaily: 3, srcExport: 4}

// input is one kept file the reload reads.
type input struct {
	Path   string
	Source string
	Day    string // YYYY-MM-DD for a wspr.live day file, "" otherwise
	Size   int64
	MTime  int64  // modification time, ns
	Month  string // YYYY-MM: the month it was planned for
}

func (in input) Rank() uint8 { return ranks[in.Source] }

// Key identifies the input in the staging and meta tables: its source, path, size and
// modification time, and the month it was planned for. The source is in it because it decides
// the row's rank: the same file staged as a daily file and later listed as a refetch is a
// different input. The month is, because the export is read against its -export-month.
// A file replaced at the same path (wspr-live-download writes a grown day to the same name) is a
// different input, so a staged copy of the old one is never taken for it: the old key is no
// longer in the plan, and staging refuses the target (runStage).
func (in input) Key() uint64 {
	h := fnv.New64a()
	fmt.Fprintf(h, "%s\x00%s\x00%d\x00%d\x00%s", in.Source, in.Path, in.Size, in.MTime, in.Month)
	return h.Sum64()
}

type layout struct {
	ArchiveDir, DailyDir string
	// RefetchDirs are refetch folders, newest first. A day comes from the newest folder that has it;
	// an older copy of the same day is kept on disk and is not an input (a refetch replaces it).
	RefetchDirs         []string
	SkipDaily           map[string]bool // wspr.live days whose daily file is not an input
	Export, ExportMonth string
}

var (
	monthRe   = regexp.MustCompile(`^[0-9]{4}-(0[1-9]|1[0-2])$`)
	archiveRe = regexp.MustCompile(`^wsprspots-([0-9]{4}-[0-9]{2})\.csv\.gz$`)
	dayRe     = regexp.MustCompile(`^([0-3][0-9])\.jsonl\.gz$`)
)

// plan lists the inputs of one month (YYYY-MM). A wspr.live day file is named YYYY/MM/DD.jsonl.gz;
// nothing else in those folders is read.
func (l layout) plan(month string) ([]input, error) {
	if !monthRe.MatchString(month) {
		return nil, fmt.Errorf("month %q is not YYYY-MM", month)
	}
	var ins []input
	if l.ArchiveDir != "" {
		p := filepath.Join(l.ArchiveDir, "wsprspots-"+month+".csv.gz")
		if fi, err := os.Stat(p); err == nil {
			ins = append(ins, input{Path: p, Source: srcArchive, Size: fi.Size(), MTime: fi.ModTime().UnixNano()})
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	have := map[string]bool{}
	for _, dir := range l.RefetchDirs {
		days, err := dayFiles(dir, month)
		if err != nil {
			return nil, err
		}
		for _, in := range days {
			if have[in.Day] {
				continue // a newer refetch of this day replaces it
			}
			have[in.Day] = true
			in.Source = srcRefetch
			ins = append(ins, in)
		}
	}
	// Every day -skip-daily names in this month needs its refetch, whether or not the daily
	// file is still there: a cut file already moved aside would otherwise leave the day empty.
	for d := range l.SkipDaily {
		if strings.HasPrefix(d, month+"-") && !have[d] {
			return nil, fmt.Errorf("daily %s is skipped (-skip-daily) but no refetch folder has that day", d)
		}
	}
	if l.DailyDir != "" {
		days, err := dayFiles(l.DailyDir, month)
		if err != nil {
			return nil, err
		}
		for _, in := range days {
			if l.SkipDaily[in.Day] {
				// A daily file is skipped only because a refetch replaces it. With no refetch of
				// the day selected (a refetch folder left off, say), skipping it would drop every
				// spot only it holds.
				if !have[in.Day] {
					return nil, fmt.Errorf("daily %s is skipped (-skip-daily) but no refetch folder has that day", in.Day)
				}
				continue
			}
			in.Source = srcDaily
			ins = append(ins, in)
		}
	}
	if l.Export != "" && month == l.ExportMonth {
		fi, err := os.Stat(l.Export)
		if err != nil {
			return nil, err
		}
		ins = append(ins, input{Path: l.Export, Source: srcExport, Size: fi.Size(), MTime: fi.ModTime().UnixNano()})
	}
	for i := range ins {
		ins[i].Month = month
	}
	return ins, nil
}

// validate checks the layout once, before any month is planned. A folder that is named must
// exist: a mistyped or unmounted -refetch-dir would otherwise read as a source with no files,
// and the reload would pass its checks without that source. A month folder inside a root may be
// absent; the root may not.
//
// Each refetch folder must have its manifest beside it, <folder>.days: one YYYY-MM-DD per line,
// the days that fetch was asked for. Every listed day must have its file and every file must be
// listed, so a reload never runs on a batch still being fetched, nor reads a day nobody asked for.
func (l layout) validate() error {
	for d := range l.SkipDaily {
		if !manifestDayRe.MatchString(d) {
			return fmt.Errorf("-skip-daily %q is not YYYY-MM-DD", d)
		}
	}
	// The export is the one the spec names, bronze's own 2026-05 rows: the merge labels its
	// rows "bronze 2026-05 export", so any other month would carry a false source.
	if l.Export != "" && l.ExportMonth != "2026-05" {
		return fmt.Errorf("-export-month %q: the only export the reload takes is bronze's 2026-05", l.ExportMonth)
	}
	roots := append([]string{l.ArchiveDir, l.DailyDir}, l.RefetchDirs...)
	for _, r := range roots {
		if r == "" {
			continue
		}
		fi, err := os.Stat(r)
		if err != nil {
			return fmt.Errorf("source folder: %w", err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("source folder %s is not a folder", r)
		}
	}
	if l.Export != "" {
		if _, err := os.Stat(l.Export); err != nil {
			return fmt.Errorf("export: %w", err)
		}
	}
	for _, dir := range l.RefetchDirs {
		if err := checkManifest(dir); err != nil {
			return err
		}
	}
	return nil
}

var manifestDayRe = regexp.MustCompile(`^([0-9]{4})-(0[1-9]|1[0-2])-([0-3][0-9])$`)

func checkManifest(dir string) error {
	man := strings.TrimRight(dir, string(filepath.Separator)) + ".days"
	b, err := os.ReadFile(man)
	if err != nil {
		return fmt.Errorf("refetch folder %s has no manifest: %w", dir, err)
	}
	listed := map[string]bool{}
	for n, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		m := manifestDayRe.FindStringSubmatch(line)
		if m == nil {
			return fmt.Errorf("%s line %d: %q is not YYYY-MM-DD", man, n+1, line)
		}
		listed[filepath.Join(m[1], m[2], m[3]+".jsonl.gz")] = true
	}
	if len(listed) == 0 {
		return fmt.Errorf("%s lists no days", man)
	}
	var missing []string
	for rel := range listed {
		// Lstat at every level, as planning reads directory entries: a symlinked day, month or
		// year is not followed there, so it is not a file here either.
		yd, err1 := os.Lstat(filepath.Join(dir, filepath.Dir(filepath.Dir(rel))))
		md, err2 := os.Lstat(filepath.Join(dir, filepath.Dir(rel)))
		fi, err := os.Lstat(filepath.Join(dir, rel))
		if err == nil && (err1 != nil || err2 != nil || !yd.IsDir() || !md.IsDir()) {
			err = fmt.Errorf("not a plain folder")
		}
		if err != nil || !fi.Mode().IsRegular() {
			missing = append(missing, rel)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("refetch folder %s: %d of the %d days in %s have no file yet (first: %s); wait for the fetch to finish",
			dir, len(missing), len(listed), filepath.Base(man), missing[0])
	}
	months, err := monthDirs(dir)
	if err != nil {
		return err
	}
	for _, m := range months {
		ents, err := os.ReadDir(filepath.Join(dir, m[:4], m[5:]))
		if err != nil {
			return err
		}
		for _, e := range ents {
			if !dayRe.MatchString(e.Name()) {
				continue
			}
			rel := filepath.Join(m[:4], m[5:], e.Name())
			if !listed[rel] {
				return fmt.Errorf("refetch folder %s holds %s, which %s does not list", dir, rel, filepath.Base(man))
			}
		}
	}
	return nil
}

func dayFiles(root, month string) ([]input, error) {
	dir := filepath.Join(root, month[:4], month[5:])
	// The year and month must be plain folders, as monthDirs and the manifest check require:
	// a symlinked one is not followed here either, so nothing the manifest never saw is read.
	for _, d := range []string{filepath.Dir(dir), dir} {
		fi, err := os.Lstat(d)
		if os.IsNotExist(err) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if !fi.IsDir() {
			return nil, fmt.Errorf("%s is not a plain folder (a symlink is not followed)", d)
		}
	}
	ents, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ins []input
	for _, e := range ents {
		m := dayRe.FindStringSubmatch(e.Name())
		if m == nil || !e.Type().IsRegular() {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			return nil, err
		}
		ins = append(ins, input{Path: filepath.Join(dir, e.Name()), Day: month + "-" + m[1], Size: fi.Size(), MTime: fi.ModTime().UnixNano()})
	}
	return ins, nil
}

// months returns every month any input holds, in order.
func (l layout) months() ([]string, error) {
	set := map[string]bool{}
	if l.ArchiveDir != "" {
		ents, err := os.ReadDir(l.ArchiveDir)
		if err != nil {
			return nil, err
		}
		for _, e := range ents {
			if m := archiveRe.FindStringSubmatch(e.Name()); m != nil && monthRe.MatchString(m[1]) {
				set[m[1]] = true
			}
		}
	}
	for _, root := range append(append([]string{}, l.RefetchDirs...), l.DailyDir) {
		if root == "" {
			continue
		}
		ms, err := monthDirs(root)
		if err != nil {
			return nil, err
		}
		for _, m := range ms {
			set[m] = true
		}
	}
	if l.Export != "" {
		set[l.ExportMonth] = true
	}
	var out []string
	for m := range set {
		out = append(out, m)
	}
	sort.Strings(out)
	return out, nil
}

func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func parseList(s string) map[string]bool {
	set := map[string]bool{}
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			set[v] = true
		}
	}
	return set
}

var yearRe = regexp.MustCompile(`^[0-9]{4}$`)

// monthDirs lists the YYYY/MM folders under a root as YYYY-MM, reading the folders themselves:
// a root is a path, never a pattern (a folder named refetch[2] is that folder). Read errors are
// returned, never taken as "no months".
func monthDirs(root string) ([]string, error) {
	years, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, y := range years {
		if !y.IsDir() || !yearRe.MatchString(y.Name()) {
			continue
		}
		mons, err := os.ReadDir(filepath.Join(root, y.Name()))
		if err != nil {
			return nil, err
		}
		for _, m := range mons {
			if ym := y.Name() + "-" + m.Name(); m.IsDir() && monthRe.MatchString(ym) {
				out = append(out, ym)
			}
		}
	}
	sort.Strings(out)
	return out, nil
}
