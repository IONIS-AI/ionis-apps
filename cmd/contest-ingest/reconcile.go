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
	"path"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"github.com/IONIS-AI/ionis-apps/internal/common"
)

// checkArchive refuses an archive root that is the old archive's parent (it holds _v2). The
// first-generation download there stops years early: counted against the load log it reports a
// third of the corpus missing, and loaded from, every log is keyed "_v2/..." and loaded again
// (fleet-ops STORAGE-DICTIONARY, 2026-09-22).
func checkArchive(root string) error {
	if fi, err := os.Stat(filepath.Join(root, "_v2")); err == nil && fi.IsDir() {
		return fmt.Errorf("%s holds _v2: it is the old archive's parent; use -src %s", root, filepath.Join(root, "_v2"))
	}
	return nil
}

// ingestLockPath is the load lock for one target table: in /tmp, as wsprdaemon-download's is, so
// a loader needs no write access to the archive it reads. Keyed by the table name alone, not the
// address: the one ClickHouse host answers on more than one address, and two loaders reaching it
// by different ones must still take the same lock. Two servers with a table of the same name
// merely wait on each other.
func ingestLockPath(table string) string {
	key := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '-' {
			return r
		}
		return '_'
	}, table)
	// /tmp itself, not os.TempDir(): TMPDIR differs between accounts and would split the lock.
	return filepath.Join("/tmp", "contest-ingest-"+key+".lock")
}

// lockIngest takes the load lock at p, without waiting.
func lockIngest(p string) (func(), error) {
	f, err := common.OpenLock(p)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("another contest-ingest run holds %s", p)
	}
	return func() { f.Close() }, nil
}

type reconRow struct {
	Contest, Folder                     string
	NoListing                           bool // no manifest.txt: listing unknown, not empty
	Listed, OnDisk, Loaded              int
	NotDownloaded, NotLoaded, NotListed int
	LoadedGone                          int // in the load log, no longer on disk
	NoArrival                           int // on disk without a fetched.tsv line
	notDownloaded, notLoaded, notListed []string
	loadedGone                          []string
}

// reconcileTree builds one row per <contest>/<folder> found on disk or in the load log, for one
// contest or (contest "") all. loaded holds the load log's file paths, relative to root. An
// unreadable root or folder is an error, never an empty row.
func reconcileTree(root, contest string, loaded map[string]bool) ([]reconRow, error) {
	if fi, err := os.Stat(root); err != nil {
		return nil, err
	} else if !fi.IsDir() {
		return nil, fmt.Errorf("%s is not a directory", root)
	}
	if err := checkArchive(root); err != nil {
		return nil, err
	}
	rows := map[string]*reconRow{}
	get := func(contest, folder string) *reconRow {
		k := contest + "/" + folder
		if rows[k] == nil {
			rows[k] = &reconRow{Contest: contest, Folder: folder}
		}
		return rows[k]
	}
	series, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	onDisk := map[string]bool{} // contest/folder/file, as the load log writes it
	for _, s := range series {
		if !s.IsDir() || strings.HasPrefix(s.Name(), ".") || strings.HasPrefix(s.Name(), "_") || contest != "" && s.Name() != contest {
			continue
		}
		folders, err := os.ReadDir(filepath.Join(root, s.Name()))
		if err != nil {
			return nil, err
		}
		for _, f := range folders {
			if !f.IsDir() {
				continue
			}
			r := get(s.Name(), f.Name())
			if err := reconcileFolder(filepath.Join(root, s.Name(), f.Name()), r, loaded, onDisk); err != nil {
				return nil, err
			}
		}
	}
	// Loaded logs no longer on disk, folders included.
	for p := range loaded {
		if onDisk[p] || contest != "" && !strings.HasPrefix(p, contest+"/") {
			continue
		}
		dir, file := path.Split(p)
		contest, folder := path.Split(strings.TrimSuffix(dir, "/"))
		k := strings.TrimSuffix(contest, "/") + "/" + folder
		fresh := rows[k] == nil
		r := get(strings.TrimSuffix(contest, "/"), folder)
		if fresh {
			r.NoListing = true // the folder itself is gone, its listing with it
		}
		r.loadedGone = append(r.loadedGone, file)
	}
	var out []reconRow
	for _, r := range rows {
		sort.Strings(r.loadedGone)
		r.LoadedGone = len(r.loadedGone)
		r.Loaded += r.LoadedGone
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Contest != out[j].Contest {
			return out[i].Contest < out[j].Contest
		}
		return out[i].Folder < out[j].Folder
	})
	return out, nil
}

func reconcileFolder(d string, r *reconRow, loaded, onDisk map[string]bool) error {
	listed, err := listedCalls(filepath.Join(d, "manifest.txt"))
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(d, "manifest.txt")); os.IsNotExist(err) {
		r.NoListing = true
	}
	arrived, err := arrivedFiles(filepath.Join(d, "fetched.tsv"))
	if err != nil {
		return err
	}
	ents, err := os.ReadDir(d)
	if err != nil {
		return err
	}
	disk := map[string]bool{} // lower-case call
	for _, e := range ents {
		n := e.Name()
		if !strings.HasSuffix(strings.ToLower(n), ".log") || strings.EqualFold(n, "download.log") {
			continue
		}
		// What the loader takes: a regular file, or a link to one (discoverFiles follows it).
		if fi, err := os.Stat(filepath.Join(d, n)); err != nil || !fi.Mode().IsRegular() {
			continue
		}
		call := strings.ToLower(strings.TrimSuffix(n, filepath.Ext(n)))
		disk[call] = true
		r.OnDisk++
		rel := r.Contest + "/" + r.Folder + "/" + n
		onDisk[rel] = true
		if loaded[rel] {
			r.Loaded++
		} else {
			r.notLoaded = append(r.notLoaded, n)
		}
		if !r.NoListing && !listed[call] {
			r.notListed = append(r.notListed, n)
		}
		if !arrived[n] {
			r.NoArrival++
		}
	}
	r.Listed = len(listed)
	for call := range listed {
		if !disk[call] {
			r.notDownloaded = append(r.notDownloaded, call+".log")
		}
	}
	for _, s := range [][]string{r.notDownloaded, r.notLoaded, r.notListed} {
		sort.Strings(s)
	}
	r.NotDownloaded, r.NotLoaded, r.NotListed = len(r.notDownloaded), len(r.notLoaded), len(r.notListed)
	return nil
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
	lines := strings.Split(string(b), "\n")
	for i, ln := range lines[:len(lines)-1] { // the last is unterminated, or empty
		f := strings.Split(ln, "\t")
		// A whole line only (six fields, a 64-digit hash), as contest-download reads it.
		if i > 0 && len(f) == 6 && f[0] != "" && len(f[2]) == 64 && strings.Trim(f[2], "0123456789abcdef") == "" {
			out[f[0]] = true
		}
	}
	return out, nil
}

// printReconcile writes the table, the totals, and up to `names` names of each gap per folder.
func printReconcile(w io.Writer, rows []reconRow, names int) {
	names = max(names, 0)
	fmt.Fprintf(w, "%-12s %-8s %8s %8s %8s %8s %8s %8s %8s %8s\n", "contest", "folder", "listed", "on_disk", "loaded", "not_dl", "not_ld", "unlisted", "ld_gone", "no_rec")
	var t reconRow
	for _, r := range rows {
		mark := ""
		if r.NotDownloaded+r.NotLoaded+r.NotListed+r.LoadedGone > 0 || r.NoListing {
			mark = "  <"
		}
		listed, notDL, unlisted := fmt.Sprint(r.Listed), fmt.Sprint(r.NotDownloaded), fmt.Sprint(r.NotListed)
		if r.NoListing {
			listed, notDL, unlisted, mark = "?", "?", "?", "  < no listing saved"
		}
		fmt.Fprintf(w, "%-12s %-8s %8s %8d %8d %8s %8d %8s %8d %8d%s\n", r.Contest, r.Folder, listed, r.OnDisk, r.Loaded, notDL, r.NotLoaded, unlisted, r.LoadedGone, r.NoArrival, mark)
		t.Listed += r.Listed
		t.OnDisk += r.OnDisk
		t.Loaded += r.Loaded
		t.NotDownloaded += r.NotDownloaded
		t.NotLoaded += r.NotLoaded
		t.NotListed += r.NotListed
		t.LoadedGone += r.LoadedGone
		t.NoArrival += r.NoArrival
	}
	fmt.Fprintf(w, "%-12s %-8s %8d %8d %8d %8d %8d %8d %8d %8d\n", "total", "", t.Listed, t.OnDisk, t.Loaded, t.NotDownloaded, t.NotLoaded, t.NotListed, t.LoadedGone, t.NoArrival)
	fmt.Fprintln(w, "\n?: no listing saved for that folder, so what the site lists is unknown (not counted in the totals)")
	fmt.Fprintln(w, "not_dl: listed by the site, not on disk · not_ld: on disk, not in the load log · unlisted: on disk, not in the listing · ld_gone: in the load log, not on disk · no_rec: no fetched.tsv line")
	for _, r := range rows {
		for _, g := range []struct {
			what  string
			names []string
		}{{"not downloaded", r.notDownloaded}, {"not loaded", r.notLoaded}, {"not listed", r.notListed}, {"loaded, gone from disk", r.loadedGone}} {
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
