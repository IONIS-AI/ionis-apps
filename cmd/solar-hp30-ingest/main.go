// solar-hp30-ingest loads GFZ's Hp30/ap30 series into solar.hp30_bronze
// (KI7MT/ki7mt-ai-lab-devel#78, B6). The file has Kp's format with 30-minute intervals:
//
//	YYYY MM DD hh.h hh._m  days  days_m  Hp30  ap30  D
//	1985 01 01 00.5 00.75 19359.02083 19359.03125  3.333   18 0
//
// Hp30 is open-ended (not capped at 9 like Kp); -1.000 and -1 mean no value and are NULL. D is
// reserved by GFZ and currently always 0, so revisions show only in solar.hp30_versions
// (solar-versions). The parser is Kp's (internal/solarparse), and the load is the same: every data
// line a row, staged, counted against the file, EXCHANGE TABLES.
//
// CC BY 4.0, Geomagnetic Observatory Niemegk, GFZ; citations in solar-hp30-download.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/IONIS-AI/ionis-apps/internal/chparam"
	"github.com/IONIS-AI/ionis-apps/internal/common"
	"github.com/IONIS-AI/ionis-apps/internal/solarparse"
	"github.com/IONIS-AI/ionis-apps/internal/stagedload"
)

var Version = "dev"

// The parser is shared with solar-versions (internal/solarparse), so bronze and the versions
// tables read every line the same way.
type row = solarparse.GFZRow

var parseFile = solarparse.ParseGFZFile

func insert(ctx context.Context, conn *ch.Client, table, source string, rows []row) error {
	cT := proto.NewColNullable[time.Time](new(proto.ColDateTime64).WithPrecision(proto.PrecisionSecond).WithLocation(time.UTC))
	cH := proto.NewColNullable[float32](new(proto.ColFloat32))
	cD := proto.NewColNullable[float64](new(proto.ColFloat64))
	cDM := proto.NewColNullable[float64](new(proto.ColFloat64))
	cK := proto.NewColNullable[float32](new(proto.ColFloat32))
	cA := proto.NewColNullable[uint16](new(proto.ColUInt16))
	cF := proto.NewColNullable[uint8](new(proto.ColUInt8))
	var cL proto.ColUInt32
	var cR, cE proto.ColStr
	cS := new(proto.ColStr).LowCardinality()
	for _, r := range rows {
		if r.ParseErr != "" {
			cT.Append(proto.Null[time.Time]())
			cH.Append(proto.Null[float32]())
			cD.Append(proto.Null[float64]())
			cDM.Append(proto.Null[float64]())
		} else {
			cT.Append(proto.NewNullable(r.T))
			cH.Append(proto.NewNullable(r.HourMid))
			cD.Append(proto.NewNullable(r.Days))
			cDM.Append(proto.NewNullable(r.DaysMid))
		}
		cK.Append(opt(r.Value))
		cA.Append(opt(r.Ap))
		cF.Append(opt(r.Definitive))
		cL.Append(r.LineNo)
		cR.Append(r.Raw)
		cE.Append(r.ParseErr)
		cS.Append(source)
	}
	return conn.Do(ctx, ch.Query{
		Body: fmt.Sprintf("INSERT INTO %s (observed_at, hour_mid, days, days_mid, hp30, ap30, definitive, line_no, raw_line, parse_error, source_file) VALUES", table),
		Input: proto.Input{
			{Name: "observed_at", Data: cT}, {Name: "hour_mid", Data: cH},
			{Name: "days", Data: cD}, {Name: "days_mid", Data: cDM},
			{Name: "hp30", Data: cK}, {Name: "ap30", Data: cA}, {Name: "definitive", Data: cF},
			{Name: "line_no", Data: &cL}, {Name: "raw_line", Data: &cR},
			{Name: "parse_error", Data: &cE}, {Name: "source_file", Data: cS},
		},
	})
}

func opt[T any](p *T) proto.Nullable[T] {
	if p == nil {
		return proto.Null[T]()
	}
	return proto.NewNullable(*p)
}

func main() {
	var (
		src   = flag.String("src", "", "Directory holding gfz_hp30_ap30_complete_series.txt (default: $IONIS_SOLAR_DATA_DIR)")
		file  = flag.String("file", "gfz_hp30_ap30_complete_series.txt", "Archive filename")
		host  = flag.String("host", "", "ClickHouse host:port (default: $IONIS_CH_HOST)")
		table = flag.String("table", "solar.hp30_bronze", "Destination table (a <table>_staging is used for the load)")
		dry   = flag.Bool("dry-run", false, "Parse and report, insert nothing")
	)
	flag.Parse()
	dir, err := common.ResolvePath(*src, "IONIS_SOLAR_DATA_DIR", "src", "solar raw data directory")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	chHost, err := common.ResolvePath(*host, "IONIS_CH_HOST", "host", "ClickHouse endpoint")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	path := filepath.Join(dir, *file)
	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open %s: %v\n  run solar-hp30-download first\n", path, err)
		os.Exit(1)
	}
	defer f.Close()
	if _, _, err := chparam.SplitTable(*table); err != nil {
		fmt.Fprintf(os.Stderr, "-table: %v\n", err)
		os.Exit(2)
	}
	fmt.Printf("solar-hp30-ingest v%s\n  %s -> %s\n", Version, path, *table)

	rows, err := parseFile(f)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	unread, noHp := 0, 0
	for _, r := range rows {
		if r.ParseErr != "" {
			unread++
		} else if r.Value == nil {
			noHp++
		}
	}
	fmt.Printf("  %d data lines read, %d with no Hp30 value (-1, kept as NULL), %d unreadable (kept with parse_error)\n", len(rows), noHp, unread)
	if *dry {
		fmt.Println("  DRY RUN - nothing written")
		return
	}
	ctx := context.Background()
	conn, err := ch.Dial(ctx, ch.Options{Address: chHost, Compression: ch.CompressionLZ4})
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial %s: %v\n", chHost, err)
		os.Exit(1)
	}
	defer conn.Close()
	live, err := stagedload.Replace(ctx, conn, *table, len(rows), func(staging string) error {
		return insert(ctx, conn, staging, filepath.Base(path), rows)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "  "+err.Error())
		os.Exit(1)
	}
	fmt.Printf("  %s now holds %d rows = %d data lines in %s\n", *table, live, len(rows), filepath.Base(path))
}
