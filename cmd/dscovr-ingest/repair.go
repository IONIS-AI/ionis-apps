package main

// -null-false-zeros: a one-off correction of solar.dscovr rows written by dscovr-ingest 4.3.2 and
// earlier (#78:C6).
//
// The feed sends null for a value it did not measure. Up to 4.3.2 each null was stored as 0, in a
// column that could not hold NULL; 4.4.0 (1ac9470, installed 2026-09-24 05:24:57 UTC) stores NULL.
// Rows written before that install still carry the 0s. A solar wind speed, density or temperature
// of 0 is not a reading, and neither is a total field Bt of 0, so this restores NULL where the feed
// sent null: field by field for the plasma values (each null became its own 0), and for the field
// components only where Bt is 0 too (a single component of 0 with Bt above 0 is a real reading).
//
// Before anything is re-inserted, the affected rows as they stand are written to
// <raw-dir>/history/false-zeros-<run>/dscovr.parquet with a meta.json (rows, SHA-256): those rows
// predate the raw layer, so the file is their only other copy. The run refuses to insert unless the
// file reads back as exactly those rows and is durable. The corrected rows are inserted with a
// later updated_at, the table's
// ReplacingMergeTree version, so nothing is deleted or updated in place.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/parquet-go/parquet-go"
)

// fixedAt is the 4.4.0 install on the host: rows written before it may carry a null stored as 0;
// rows written since store NULL, and are never touched.
var fixedAt = time.Date(2026, 9, 24, 5, 24, 57, 0, time.UTC)

// zeroRow is one solar.dscovr row as stored, and the backup file's row shape.
type zeroRow struct {
	Date        time.Time `parquet:"date,timestamp(millisecond)"`
	Time        time.Time `parquet:"time,timestamp(millisecond)"`
	BzGSM       *float32  `parquet:"bz_gsm,optional"`
	Bt          *float32  `parquet:"bt,optional"`
	BxGSM       *float32  `parquet:"bx_gsm,optional"`
	ByGSM       *float32  `parquet:"by_gsm,optional"`
	Speed       *float32  `parquet:"speed,optional"`
	Density     *float32  `parquet:"density,optional"`
	Temperature *float32  `parquet:"temperature,optional"`
	SourceFile  string    `parquet:"source_file"`
	UpdatedAt   time.Time `parquet:"updated_at,timestamp(millisecond)"`
}

// nulled counts, per column, the values a correction turns from 0 into NULL.
type nulled map[string]int

func isZero(p *float32) bool { return p != nil && *p == 0 }

// falseZero reports whether r holds a value that can only be a null stored as 0.
func falseZero(r zeroRow) bool {
	return isZero(r.Speed) || isZero(r.Density) || isZero(r.Temperature) || isZero(r.Bt)
}

// correct returns r with each false zero set to NULL, and adds what it changed to n.
func correct(r zeroRow, n nulled) zeroRow {
	clear := func(p **float32, col string) {
		if isZero(*p) {
			*p = nil
			n[col]++
		}
	}
	clear(&r.Speed, "speed")
	clear(&r.Density, "density")
	clear(&r.Temperature, "temperature")
	if isZero(r.Bt) {
		clear(&r.Bt, "bt")
		// The components go only when all three are 0 as well: a vector with any component
		// measured was measured, and a 0 beside it is a reading.
		if isZero(r.BxGSM) && isZero(r.ByGSM) && isZero(r.BzGSM) {
			clear(&r.BxGSM, "bx_gsm")
			clear(&r.ByGSM, "by_gsm")
			clear(&r.BzGSM, "bz_gsm")
		}
	}
	return r
}

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

const ruleSQL = "(speed = 0 OR density = 0 OR temperature = 0 OR bt = 0)"

// afterFinal keeps a filter on a non-key column (updated_at, the values) from being moved ahead
// of FINAL, where it could hide a newer version and leave an older one standing.
const afterFinal = "SETTINGS optimize_move_to_prewhere_if_final = 0"

// selectAffected is the candidate query; {db} and {cutoff} are bound as parameters.
const selectAffected = "SELECT date, time, bz_gsm, bt, bx_gsm, by_gsm, speed, density, temperature, CAST(source_file, 'String') AS source_file, updated_at " +
	"FROM {db:Identifier}.dscovr FINAL WHERE updated_at < {cutoff:DateTime('UTC')} AND " + ruleSQL + " ORDER BY time " + afterFinal

// params binds the database and the times every query names.
func params(db string, run time.Time) []proto.Parameter {
	return ch.Parameters(map[string]any{"db": db, "cutoff": fixedAt.Format(time.DateTime), "run": run.Format(time.DateTime)})
}

// readAffected returns the rows the correction applies to, as they are now.
func readAffected(ctx context.Context, conn *ch.Client, db string) ([]zeroRow, error) {
	var (
		cDate                                       proto.ColDate32
		cTime                                       proto.ColDateTime
		cBz, cBt, cBx, cBy, cSpeed, cDensity, cTemp = nf(), nf(), nf(), nf(), nf(), nf(), nf()
		cSource                                     proto.ColStr
		cUpd                                        proto.ColDateTime
		rows                                        []zeroRow
	)
	at := func(c *proto.ColNullable[float32], i int) *float32 {
		v := c.Row(i)
		if !v.Set {
			return nil
		}
		x := v.Value
		return &x
	}
	err := conn.Do(ctx, ch.Query{
		Body:       selectAffected,
		Parameters: params(db, fixedAt),
		Result: proto.Results{
			{Name: "date", Data: &cDate}, {Name: "time", Data: &cTime},
			{Name: "bz_gsm", Data: cBz}, {Name: "bt", Data: cBt}, {Name: "bx_gsm", Data: cBx}, {Name: "by_gsm", Data: cBy},
			{Name: "speed", Data: cSpeed}, {Name: "density", Data: cDensity}, {Name: "temperature", Data: cTemp},
			{Name: "source_file", Data: &cSource}, {Name: "updated_at", Data: &cUpd},
		},
		OnResult: func(ctx context.Context, b proto.Block) error {
			for i := 0; i < cTime.Rows(); i++ {
				rows = append(rows, zeroRow{
					Date: cDate.Row(i).UTC(), Time: cTime.Row(i).UTC(),
					BzGSM: at(cBz, i), Bt: at(cBt, i), BxGSM: at(cBx, i), ByGSM: at(cBy, i),
					Speed: at(cSpeed, i), Density: at(cDensity, i), Temperature: at(cTemp, i),
					SourceFile: cSource.Row(i), UpdatedAt: cUpd.Row(i).UTC(),
				})
			}
			return nil
		},
	})
	return rows, err
}

func nf() *proto.ColNullable[float32] { return proto.NewColNullable[float32](new(proto.ColFloat32)) }

// backupMeta is the .meta.json written beside the backup.
type backupMeta struct {
	File      string    `json:"file"`
	Table     string    `json:"table"`
	Rows      int       `json:"rows"`
	Bytes     int64     `json:"bytes"`
	SHA256    string    `json:"sha256"`
	Query     string    `json:"query"`
	Cutoff    time.Time `json:"cutoff"`
	WrittenAt time.Time `json:"written_at"`
	Nulled    nulled    `json:"nulled"`
	Reason    string    `json:"reason"`
}

// writeBackup writes rows and their meta to dir/history/<name>/{dscovr.parquet,meta.json}. Both
// are written and synced in a staging folder beside it, read back (refused unless the file holds
// exactly rows), and published together by renaming the folder; an existing backup of that name
// is never replaced. Every directory entry on the way is synced before it returns, since the
// caller re-inserts only after a durable backup.
func writeBackup(dir, name string, rows []zeroRow, meta backupMeta) (string, error) {
	// The raw folder is provisioned by the package; it is not made here.
	if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
		return "", fmt.Errorf("the raw folder %s is not there: %v", dir, err)
	}
	hist := filepath.Join(dir, "history")
	if err := os.Mkdir(hist, 0o775); err != nil && !errors.Is(err, os.ErrExist) { // as the raw folders: ionis-data writes there
		return "", err
	}
	final := filepath.Join(hist, name)
	if _, err := os.Lstat(final); !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("%s is there already (%v): not replaced", final, err)
	}
	stage, err := os.MkdirTemp(hist, "."+name+"-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(stage) // gone once renamed; what is left of a failed run otherwise
	pq := filepath.Join(stage, "dscovr.parquet")
	if err := writeSynced(pq, func(f *os.File) error {
		w := parquet.NewGenericWriter[zeroRow](f)
		if _, err := w.Write(rows); err != nil {
			return err
		}
		return w.Close()
	}); err != nil {
		return "", err
	}
	back, sum, size, err := readBackup(pq)
	if err != nil {
		return "", fmt.Errorf("reading the backup back: %w", err)
	}
	if err := sameRows(back, rows); err != nil {
		return "", fmt.Errorf("the backup does not hold the rows to be replaced: %w", err)
	}
	meta.File, meta.Rows, meta.Bytes, meta.SHA256 = "dscovr.parquet", len(back), size, sum
	b, _ := json.MarshalIndent(meta, "", "  ")
	if err := writeSynced(filepath.Join(stage, "meta.json"), func(f *os.File) error {
		_, err := f.Write(append(b, '\n'))
		return err
	}); err != nil {
		return "", err
	}
	if err := syncDir(stage); err != nil {
		return "", err
	}
	if err := os.Rename(stage, final); err != nil {
		return "", err
	}
	if err := os.Chmod(final, 0o555); err != nil {
		return "", err
	}
	for _, d := range []string{hist, dir, filepath.Dir(dir)} {
		if err := syncDir(d); err != nil {
			return "", err
		}
	}
	return filepath.Join(final, "dscovr.parquet"), nil
}

// writeSynced creates path, has fill write it, syncs and closes it, and makes it read-only.
func writeSynced(path string, fill func(*os.File) error) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	werr := fill(f)
	if werr == nil {
		werr = f.Sync()
	}
	if err := f.Close(); werr == nil {
		werr = err
	}
	if werr == nil {
		werr = os.Chmod(path, 0o444)
	}
	return werr
}

// lockDir takes an exclusive, non-blocking flock on the folder itself (no lock file to leave).
func lockDir(dir string) (func(), error) {
	d, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		d.Close()
		return nil, fmt.Errorf("another run holds %s (%v)", dir, err)
	}
	return func() { d.Close() }, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// readBackup reads every row of a backup file, with the file's SHA-256 and size.
func readBackup(path string) ([]zeroRow, string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return nil, "", 0, err
	}
	rows, err := parquet.ReadFile[zeroRow](path)
	if err != nil {
		return nil, "", 0, err
	}
	return rows, hex.EncodeToString(h.Sum(nil)), size, nil
}

// eqf compares two stored values bit for bit, so a NaN or a -0 read back equals itself.
func eqf(a, b *float32) bool {
	return (a == nil) == (b == nil) && (a == nil || math.Float32bits(*a) == math.Float32bits(*b))
}

// sameRows reports the first difference between two row lists, or nil.
func sameRows(got, want []zeroRow) error {
	if len(got) != len(want) {
		return fmt.Errorf("%d rows, want %d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if !g.Date.Equal(w.Date) || !g.Time.Equal(w.Time) || g.SourceFile != w.SourceFile || !g.UpdatedAt.Equal(w.UpdatedAt) ||
			!eqf(g.BzGSM, w.BzGSM) || !eqf(g.Bt, w.Bt) || !eqf(g.BxGSM, w.BxGSM) || !eqf(g.ByGSM, w.ByGSM) ||
			!eqf(g.Speed, w.Speed) || !eqf(g.Density, w.Density) || !eqf(g.Temperature, w.Temperature) {
			return fmt.Errorf("row %d (%s) differs", i, w.Time.Format(time.DateTime))
		}
	}
	return nil
}

// counts are the figures checked before and after: every row written before the fix, those of
// them the rule still matches, and the NULLs per column among them.
type counts struct {
	Rows, Matching                                       uint64
	Speed, Density, Temperature, Bt, BxGSM, ByGSM, BzGSM uint64
	Run                                                  uint64 // rows carrying this run's updated_at
}

func readCounts(ctx context.Context, conn *ch.Client, db string, run time.Time) (counts, error) {
	var c counts
	cols := []*uint64{&c.Rows, &c.Matching, &c.Speed, &c.Density, &c.Temperature, &c.Bt, &c.BxGSM, &c.ByGSM, &c.BzGSM, &c.Run}
	data := make([]proto.ColUInt64, len(cols))
	res := make(proto.Results, len(cols))
	for i := range cols {
		res[i] = proto.ResultColumn{Name: fmt.Sprintf("c%d", i), Data: &data[i]}
	}
	// The totals are bounded by time, not updated_at: the corrected rows carry a later updated_at,
	// and the live feed's ~24-hour window never reaches minutes before the fix. Every candidate is
	// inside that bound (a minute is written after it is measured; nullFalseZeros checks it). The
	// candidates themselves are counted by the selection's own predicate.
	q := fmt.Sprintf("SELECT count() AS c0, assumeNotNull((SELECT count() FROM {db:Identifier}.dscovr FINAL WHERE updated_at < {cutoff:DateTime('UTC')} AND %[1]s)) AS c1, "+
		"countIf(speed IS NULL) AS c2, countIf(density IS NULL) AS c3, countIf(temperature IS NULL) AS c4, "+
		"countIf(bt IS NULL) AS c5, countIf(bx_gsm IS NULL) AS c6, countIf(by_gsm IS NULL) AS c7, countIf(bz_gsm IS NULL) AS c8, "+
		"countIf(updated_at = {run:DateTime('UTC')}) AS c9 "+
		"FROM {db:Identifier}.dscovr FINAL WHERE time < {cutoff:DateTime('UTC')} %[2]s", ruleSQL, afterFinal)
	err := conn.Do(ctx, ch.Query{Body: q, Parameters: params(db, run), Result: res})
	if err == nil {
		for i, p := range cols {
			if data[i].Rows() != 1 {
				return c, errors.New("counts: not one row")
			}
			*p = data[i].Row(0)
		}
	}
	return c, err
}

// expectAfter is what the counts must be once the corrected rows are in.
func expectAfter(before counts, n nulled, rows int) counts {
	a := before
	a.Matching = 0
	a.Run += uint64(rows)
	a.Speed += uint64(n["speed"])
	a.Density += uint64(n["density"])
	a.Temperature += uint64(n["temperature"])
	a.Bt += uint64(n["bt"])
	a.BxGSM += uint64(n["bx_gsm"])
	a.ByGSM += uint64(n["by_gsm"])
	a.BzGSM += uint64(n["bz_gsm"])
	return a
}

func nullFalseZeros(ctx context.Context, conn *ch.Client, db, rawDir string, apply bool, now time.Time) error {
	if !identifier.MatchString(db) {
		return fmt.Errorf("-db %q is not a database name", db)
	}
	run := now.UTC().Truncate(time.Second)
	if apply {
		// One applying run at a time, held from the first read to the last check: two would back
		// up the same rows and the older could re-insert a stale snapshot over the newer.
		unlock, err := lockDir(rawDir)
		if err != nil {
			return err
		}
		defer unlock()
	}
	before, err := readCounts(ctx, conn, db, run)
	if err != nil {
		return err
	}
	rows, err := readAffected(ctx, conn, db)
	if err != nil {
		return err
	}
	if uint64(len(rows)) != before.Matching {
		return fmt.Errorf("read %d rows, counted %d: the table changed under the run", len(rows), before.Matching)
	}
	n := nulled{}
	fixed := make([]zeroRow, len(rows))
	for i, r := range rows {
		if !falseZero(r) {
			return fmt.Errorf("row %s does not match the rule", r.Time.Format(time.DateTime))
		}
		fixed[i] = correct(r, n)
		if !r.Time.Before(fixedAt) {
			return fmt.Errorf("row %s was measured after the fix it predates", r.Time.Format(time.DateTime))
		}
		if !r.UpdatedAt.Before(run) {
			return fmt.Errorf("row %s was written at %s, not before this run", r.Time.Format(time.DateTime), r.UpdatedAt)
		}
	}
	log.Printf("%s.dscovr: %d minutes before %s; %d rows written before it hold a null stored as 0; to NULL: %v",
		db, before.Rows, fixedAt.Format(time.DateTime), len(rows), map[string]int(n))
	if len(rows) == 0 || !apply {
		if !apply {
			log.Printf("Dry run: nothing written. -apply corrects them.")
		}
		return nil
	}
	name := "false-zeros-" + now.UTC().Format("20060102T150405Z")
	path, err := writeBackup(rawDir, name, rows, backupMeta{
		Table: db + ".dscovr", Query: selectAffected, Cutoff: fixedAt, WrittenAt: now.UTC(), Nulled: n,
		Reason: "dscovr-ingest 4.3.2 and earlier stored the feed's null as 0 (fixed in 4.4.0, 1ac9470); these rows as they were before the NULLs were restored (#78:C6)",
	})
	if err != nil {
		return fmt.Errorf("backup not complete, nothing re-inserted: %w", err)
	}
	log.Printf("Backup: %s (%d rows, read back and equal)", path, len(rows))

	if err := insertRows(ctx, conn, db, fixed, run); err != nil {
		return fmt.Errorf("insert: %w (the backup %s is kept)", err, path)
	}
	after, err := readCounts(ctx, conn, db, run)
	if err != nil {
		return err
	}
	if want := expectAfter(before, n, len(fixed)); after != want {
		return fmt.Errorf("after the insert: %+v, want %+v", after, want)
	}
	log.Printf("Done: %d rows re-inserted; minutes before the fix %d (unchanged), matching the rule 0, NULLs %+v",
		len(fixed), after.Rows, after)
	return nil
}

// insertRows writes rows as they are, key (date, time) and source_file unchanged, with updated_at
// set to now, so each replaces the row it corrects.
func insertRows(ctx context.Context, conn *ch.Client, db string, rows []zeroRow, run time.Time) error {
	b := NewDscovrBatch()
	upd := new(proto.ColDateTime)
	for _, r := range rows {
		b.Date.Append(r.Date)
		b.Time.Append(r.Time)
		b.BzGSM.Append(nullable(r.BzGSM))
		b.Bt.Append(nullable(r.Bt))
		b.BxGSM.Append(nullable(r.BxGSM))
		b.ByGSM.Append(nullable(r.ByGSM))
		b.Speed.Append(nullable(r.Speed))
		b.Density.Append(nullable(r.Density))
		b.Temperature.Append(nullable(r.Temperature))
		b.SourceFile.Append(r.SourceFile)
		upd.Append(run)
	}
	return conn.Do(ctx, ch.Query{
		Body:       "INSERT INTO {db:Identifier}.dscovr (date, time, bz_gsm, bt, bx_gsm, by_gsm, speed, density, temperature, source_file, updated_at) VALUES",
		Parameters: params(db, run),
		Input:      append(b.Input(), proto.InputColumn{Name: "updated_at", Data: upd}),
	})
}
