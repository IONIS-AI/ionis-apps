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
}

func (in input) Rank() uint8 { return ranks[in.Source] }

// Key identifies the file in the staging and meta tables.
func (in input) Key() uint64 {
	h := fnv.New64a()
	h.Write([]byte(in.Path))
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
			ins = append(ins, input{Path: p, Source: srcArchive, Size: fi.Size()})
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
	if l.DailyDir != "" {
		days, err := dayFiles(l.DailyDir, month)
		if err != nil {
			return nil, err
		}
		for _, in := range days {
			if l.SkipDaily[in.Day] {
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
		ins = append(ins, input{Path: l.Export, Source: srcExport, Size: fi.Size()})
	}
	return ins, nil
}

func dayFiles(root, month string) ([]input, error) {
	dir := filepath.Join(root, month[:4], month[5:])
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
		ins = append(ins, input{Path: filepath.Join(dir, e.Name()), Day: month + "-" + m[1], Size: fi.Size()})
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
		years, _ := filepath.Glob(filepath.Join(root, "[0-9][0-9][0-9][0-9]", "[0-1][0-9]"))
		for _, y := range years {
			m := filepath.Base(filepath.Dir(y)) + "-" + filepath.Base(y)
			if monthRe.MatchString(m) {
				set[m] = true
			}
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
