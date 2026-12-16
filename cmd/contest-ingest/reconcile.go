package main

// -reconcile (#78:C10, E3): one table per contest, year and mode, of the site's listing as last
// read (manifest.txt), the logs on disk, and the logs loaded (the load log), with what falls
// between them. Report only; it reads no site and changes nothing. KI7MT checks it by hand before
// contest signatures are built.

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type reconRow struct {
	Contest, Folder                     string
	Listed, OnDisk, Loaded              int
	NotDownloaded, NotLoaded, NotListed int
	NoArrival                           int // on disk without a fetched.tsv line
	notDownloaded, notLoaded, notListed []string
}

// reconcileTree builds one row per <contest>/<folder> under root. loaded holds the load log's
// file paths, relative to root.
func reconcileTree(root string, loaded map[string]bool) ([]reconRow, error) {
	dirs, err := filepath.Glob(filepath.Join(root, "*", "*"))
	if err != nil {
		return nil, err
	}
	var rows []reconRow
	for _, d := range dirs {
		fi, err := os.Stat(d)
		if err != nil || !fi.IsDir() {
			continue
		}
		rel, _ := filepath.Rel(root, d)
		contest, folder := filepath.Split(rel)
		r := reconRow{Contest: strings.TrimSuffix(contest, string(filepath.Separator)), Folder: folder}
		listed, err := listedCalls(filepath.Join(d, "manifest.txt"))
		if err != nil {
			return nil, err
		}
		arrived, err := arrivedFiles(filepath.Join(d, "fetched.tsv"))
		if err != nil {
			return nil, err
		}
		ents, err := os.ReadDir(d)
		if err != nil {
			return nil, err
		}
		disk := map[string]bool{}
		for _, e := range ents {
			n := e.Name()
			if !e.Type().IsRegular() || !strings.HasSuffix(strings.ToLower(n), ".log") || strings.EqualFold(n, "download.log") {
				continue
			}
			disk[n] = true
			r.OnDisk++
			if loaded[filepath.ToSlash(filepath.Join(rel, n))] {
				r.Loaded++
			} else {
				r.notLoaded = append(r.notLoaded, n)
			}
			if !listed[strings.ToLower(strings.TrimSuffix(n, filepath.Ext(n)))] {
				r.notListed = append(r.notListed, n)
			}
			if !arrived[n] {
				r.NoArrival++
			}
		}
		r.Listed = len(listed)
		for call := range listed {
			if !disk[call+".log"] {
				r.notDownloaded = append(r.notDownloaded, call+".log")
			}
		}
		for _, s := range [][]string{r.notDownloaded, r.notLoaded, r.notListed} {
			sort.Strings(s)
		}
		r.NotDownloaded, r.NotLoaded, r.NotListed = len(r.notDownloaded), len(r.notLoaded), len(r.notListed)
		rows = append(rows, r)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Contest != rows[j].Contest {
			return rows[i].Contest < rows[j].Contest
		}
		return rows[i].Folder < rows[j].Folder
	})
	return rows, nil
}

// listedCalls reads a manifest: one callsign per line (CQ), or callsign<TAB>query (ARRL).
func listedCalls(path string) (map[string]bool, error) {
	out := map[string]bool{}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		call, _, _ := strings.Cut(strings.TrimSpace(sc.Text()), "\t")
		if call != "" {
			out[strings.ToLower(call)] = true
		}
	}
	return out, sc.Err()
}

func arrivedFiles(path string) (map[string]bool, error) {
	out := map[string]bool{}
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	for i, ln := range strings.Split(string(b), "\n") {
		if i > 0 && ln != "" {
			name, _, _ := strings.Cut(ln, "\t")
			out[name] = true
		}
	}
	return out, nil
}

// printReconcile writes the table, the totals, and up to `names` names of each gap per folder.
func printReconcile(w io.Writer, rows []reconRow, names int) {
	fmt.Fprintf(w, "%-12s %-8s %8s %8s %8s %8s %8s %8s %8s\n", "contest", "folder", "listed", "on_disk", "loaded", "not_dl", "not_ld", "unlisted", "no_rec")
	var t reconRow
	for _, r := range rows {
		mark := ""
		if r.NotDownloaded+r.NotLoaded+r.NotListed > 0 {
			mark = "  <"
		}
		fmt.Fprintf(w, "%-12s %-8s %8d %8d %8d %8d %8d %8d %8d%s\n", r.Contest, r.Folder, r.Listed, r.OnDisk, r.Loaded, r.NotDownloaded, r.NotLoaded, r.NotListed, r.NoArrival, mark)
		t.Listed += r.Listed
		t.OnDisk += r.OnDisk
		t.Loaded += r.Loaded
		t.NotDownloaded += r.NotDownloaded
		t.NotLoaded += r.NotLoaded
		t.NotListed += r.NotListed
		t.NoArrival += r.NoArrival
	}
	fmt.Fprintf(w, "%-12s %-8s %8d %8d %8d %8d %8d %8d %8d\n", "total", "", t.Listed, t.OnDisk, t.Loaded, t.NotDownloaded, t.NotLoaded, t.NotListed, t.NoArrival)
	fmt.Fprintln(w, "\nnot_dl: listed by the site, not on disk · not_ld: on disk, not in the load log · unlisted: on disk, not in the listing · no_rec: no fetched.tsv line")
	for _, r := range rows {
		for _, g := range []struct {
			what  string
			names []string
		}{{"not downloaded", r.notDownloaded}, {"not loaded", r.notLoaded}, {"not listed", r.notListed}} {
			if len(g.names) == 0 {
				continue
			}
			show := g.names
			more := ""
			if len(show) > names {
				show, more = show[:names], fmt.Sprintf(" … and %d more", len(g.names)-names)
			}
			fmt.Fprintf(w, "%s/%s %s: %s%s\n", r.Contest, r.Folder, g.what, strings.Join(show, " "), more)
		}
	}
}
