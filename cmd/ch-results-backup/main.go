// ch-results-backup - a daily Parquet copy of the ClickHouse tables that no archive rebuilds
//
// zfs-backup leaves data-pool/clickhouse out on purpose: its spot tables rebuild from the archives on
// backed-up datasets. Results do not. The VOACAP comparisons behind Step K (2026-02-09) and Step I
// (2026-02-11) lived only in validation.* tables, were found empty in September, and could not be
// recovered from anywhere. This copies the result and live-only databases (validation, training, pota,
// messages, dxpedition, akb, data_mgmt; about 0.6 GB) to Parquet under IONIS_RESULTS_BACKUP_DIR, which is
// on a dataset zfs-backup sends to TrueNAS.
//
// Per table it writes <db>/<table>.parquet (zstd), <db>/<table>.sql (SHOW CREATE TABLE) and an entry in
// manifest.json: rows, the newest active part's modification time, the file's SHA-256. A table whose rows
// and newest part are unchanged since the last run is not written again, so an unchanged 567 MB table is
// not resent to TrueNAS every day. Files are written beside their final name and renamed into place.
//
// ClickHouse is read over its HTTP interface on the loopback address only: the job runs on the machine
// ClickHouse runs on, and plain HTTP to anything else is refused (HTTPS-only, loopback the one exception).
//
// Build: CGO_ENABLED=0 go build -ldflags="-s -w" -o build/ch-results-backup ./cmd/ch-results-backup

package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/IONIS-AI/ionis-apps/internal/common"
)

var Version = "dev"

// The databases no archive rebuilds. pota.spots is here because POTA's feed has no history.
const defaultDatabases = "validation,training,pota,messages,dxpedition,akb,data_mgmt"

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

type entry struct {
	Rows         uint64 `json:"rows"`
	PartsUpdated string `json:"parts_updated"`
	File         string `json:"file"`
	SHA256       string `json:"sha256"`
	Bytes        int64  `json:"bytes"`
	Exported     string `json:"exported"`
}

type manifest struct {
	Version string           `json:"version"`
	Updated string           `json:"updated"`
	Tables  map[string]entry `json:"tables"`
}

type client struct {
	base string
	http *http.Client
}

// loopbackURL refuses anything but http(s) to a loopback address.
func loopbackURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("-ch-http %q: not an http(s) URL", raw)
	}
	if u.Scheme == "http" {
		host := u.Hostname()
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return "", fmt.Errorf("-ch-http %q: plain HTTP is allowed to a loopback address only", raw)
		}
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func (c *client) query(ctx context.Context, q string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/", strings.NewReader(q))
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		resp.Body.Close()
		return nil, fmt.Errorf("ClickHouse HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return resp.Body, nil
}

func (c *client) text(ctx context.Context, q string) (string, error) {
	body, err := c.query(ctx, q)
	if err != nil {
		return "", err
	}
	defer body.Close()
	b, err := io.ReadAll(io.LimitReader(body, 16<<20))
	return string(b), err
}

type table struct {
	db, name     string
	rows         uint64
	partsUpdated string
}

// tables lists the MergeTree-family tables of the databases, with rows and newest active part time.
func (c *client) tables(ctx context.Context, databases []string) ([]table, error) {
	quoted := make([]string, len(databases))
	for i, d := range databases {
		quoted[i] = "'" + d + "'"
	}
	q := fmt.Sprintf(`SELECT t.database, t.name, ifNull(p.rows, 0), ifNull(toString(p.updated), '')
FROM system.tables t
LEFT JOIN (SELECT database, table, sum(rows) rows, max(modification_time) updated
           FROM system.parts WHERE active GROUP BY database, table) p
  ON p.database = t.database AND p.table = t.name
WHERE t.database IN (%s) AND t.engine LIKE '%%MergeTree'
ORDER BY t.database, t.name FORMAT TSV`, strings.Join(quoted, ","))
	out, err := c.text(ctx, q)
	if err != nil {
		return nil, err
	}
	var list []table
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		f := strings.Split(scanner.Text(), "\t")
		if len(f) != 4 || !identifier.MatchString(f[0]) || !identifier.MatchString(f[1]) {
			return nil, fmt.Errorf("unexpected table row %q", scanner.Text())
		}
		rows, err := strconv.ParseUint(f[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("rows for %s.%s: %w", f[0], f[1], err)
		}
		list = append(list, table{db: f[0], name: f[1], rows: rows, partsUpdated: f[3]})
	}
	return list, scanner.Err()
}

// writeAtomic streams r into path through a temporary file beside it, returning size and SHA-256.
func writeAtomic(path string, r io.Reader) (int64, string, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return 0, "", err
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), r)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp.Name(), 0o640)
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	return n, hex.EncodeToString(h.Sum(nil)), err
}

func loadManifest(path string) manifest {
	m := manifest{Tables: map[string]entry{}}
	if b, err := os.ReadFile(path); err == nil {
		if json.Unmarshal(b, &m) != nil || m.Tables == nil {
			m = manifest{Tables: map[string]entry{}}
		}
	}
	return m
}

func run(ctx context.Context, c *client, dest string, databases []string, now func() time.Time) error {
	for _, d := range databases {
		if !identifier.MatchString(d) {
			return fmt.Errorf("database %q is not a plain name", d)
		}
	}
	if err := os.MkdirAll(dest, 0o750); err != nil {
		return err
	}
	manifestPath := filepath.Join(dest, "manifest.json")
	m := loadManifest(manifestPath)
	list, err := c.tables(ctx, databases)
	if err != nil {
		return fmt.Errorf("listing tables: %w", err)
	}
	seen := map[string]bool{}
	var written, kept int
	for _, t := range list {
		key := t.db + "." + t.name
		seen[key] = true
		file := filepath.Join(t.db, t.name+".parquet")
		path := filepath.Join(dest, file)
		if old, ok := m.Tables[key]; ok && old.Rows == t.rows && old.PartsUpdated == t.partsUpdated {
			if _, err := os.Stat(path); err == nil {
				kept++
				continue
			}
		}
		if err := os.MkdirAll(filepath.Join(dest, t.db), 0o750); err != nil {
			return err
		}
		create, err := c.text(ctx, fmt.Sprintf("SHOW CREATE TABLE `%s`.`%s` FORMAT TSVRaw", t.db, t.name))
		if err != nil {
			return fmt.Errorf("%s: schema: %w", key, err)
		}
		if _, _, err := writeAtomic(filepath.Join(dest, t.db, t.name+".sql"), strings.NewReader(create)); err != nil {
			return fmt.Errorf("%s: schema file: %w", key, err)
		}
		body, err := c.query(ctx, fmt.Sprintf(
			"SELECT * FROM `%s`.`%s` FORMAT Parquet SETTINGS output_format_parquet_compression_method='zstd'", t.db, t.name))
		if err != nil {
			return fmt.Errorf("%s: export: %w", key, err)
		}
		n, sum, err := writeAtomic(path, body)
		body.Close()
		if err != nil {
			return fmt.Errorf("%s: write: %w", key, err)
		}
		m.Tables[key] = entry{Rows: t.rows, PartsUpdated: t.partsUpdated, File: file, SHA256: sum, Bytes: n,
			Exported: now().UTC().Format(time.RFC3339)}
		written++
		log.Printf("  %s: %d rows, %d bytes", key, t.rows, n)
	}
	// A table that no longer exists keeps its last copy, and the manifest says so rather than forgetting it.
	var gone []string
	for key := range m.Tables {
		if !seen[key] {
			gone = append(gone, key)
		}
	}
	sort.Strings(gone)
	for _, key := range gone {
		log.Printf("  %s: no longer in ClickHouse; its last copy is kept", key)
	}
	m.Version = Version
	m.Updated = now().UTC().Format(time.RFC3339)
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	if _, _, err := writeAtomic(manifestPath, strings.NewReader(string(b)+"\n")); err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	log.Printf("Done: %d tables written, %d unchanged", written, kept)
	return nil
}

func main() {
	destFlag := flag.String("dest", "", "Directory for the Parquet copies (default $IONIS_RESULTS_BACKUP_DIR)")
	chHTTP := flag.String("ch-http", "http://127.0.0.1:8123", "ClickHouse HTTP interface (loopback only for plain HTTP)")
	dbs := flag.String("databases", defaultDatabases, "Comma-separated databases to copy")
	flag.Parse()

	log.Printf("ch-results-backup v%s", Version)
	dest, err := common.ResolvePath(*destFlag, "IONIS_RESULTS_BACKUP_DIR", "dest", "results backup directory")
	if err != nil {
		log.Fatal(err)
	}
	base, err := loopbackURL(*chHTTP)
	if err != nil {
		log.Fatal(err)
	}
	var databases []string
	for _, d := range strings.Split(*dbs, ",") {
		if d = strings.TrimSpace(d); d != "" {
			databases = append(databases, d)
		}
	}
	if len(databases) == 0 {
		log.Fatal(errors.New("no databases given"))
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	c := &client{base: base, http: &http.Client{Timeout: 30 * time.Minute}}
	if err := run(ctx, c, dest, databases, time.Now); err != nil {
		log.Fatal(err)
	}
}
