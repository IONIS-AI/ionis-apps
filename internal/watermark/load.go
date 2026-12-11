package watermark

import (
	"context"
	"fmt"
	"os"
	"sort"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
)

// Load is one file's reconciliation record: every row read from the file
// was either loaded or rejected for a counted reason, so RowsRead == RowsLoaded + sum(Rejects).
type Load struct {
	FilePath   string
	FileSize   uint64
	RowsRead   uint64
	RowsLoaded uint64
	Rejects    map[string]uint64
	ElapsedMs  uint32
	// SkippedRows, when set, also fills the log's skipped_rows column: contest.ingest_log counts
	// the lines loaded as parse-failed there. Only a log with that column takes it, so either every
	// load in one call sets it or none does.
	SkippedRows *uint64
}

// Balanced reports whether rows read equals rows loaded plus rejects.
func (l Load) Balanced() bool {
	var rejected uint64
	for _, n := range l.Rejects {
		rejected += n
	}
	return l.RowsRead == l.RowsLoaded+rejected
}

// InsertLoads records files in a load log (<db>.ingest_log or a reload's own log) with rows_read and
// rejects alongside row_count (= rows loaded). It refuses an unbalanced record: that is a loader bug,
// and recording it would hide the rows it lost.
func InsertLoads(ctx context.Context, conn *ch.Client, table string, loads []Load) error {
	if len(loads) == 0 {
		return nil
	}
	hostname, _ := os.Hostname()
	colPath := new(proto.ColStr)
	colSize := new(proto.ColUInt64)
	colRead := new(proto.ColUInt64)
	colRows := new(proto.ColUInt64)
	colRejects := proto.NewMap[string, uint64](new(proto.ColStr), new(proto.ColUInt64))
	colElapsed := new(proto.ColUInt32)
	colHost := new(proto.ColStr).LowCardinality()
	colSkipped := new(proto.ColUInt64)
	withSkipped := loads[0].SkippedRows != nil
	for _, l := range loads {
		if !l.Balanced() {
			return fmt.Errorf("%s: %d rows read, %d loaded, rejects %v do not add up", l.FilePath, l.RowsRead, l.RowsLoaded, l.Rejects)
		}
		if (l.SkippedRows != nil) != withSkipped {
			return fmt.Errorf("%s: skipped_rows set on some loads in one call and not others", l.FilePath)
		}
		if withSkipped {
			colSkipped.Append(*l.SkippedRows)
		}
		colPath.Append(l.FilePath)
		colSize.Append(l.FileSize)
		colRead.Append(l.RowsRead)
		colRows.Append(l.RowsLoaded)
		rej := map[string]uint64{}
		keys := make([]string, 0, len(l.Rejects))
		for k := range l.Rejects {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			rej[k] = l.Rejects[k]
		}
		colRejects.Append(rej)
		colElapsed.Append(l.ElapsedMs)
		colHost.Append(hostname)
	}
	input := proto.Input{
		{Name: "file_path", Data: colPath},
		{Name: "file_size", Data: colSize},
		{Name: "rows_read", Data: colRead},
		{Name: "row_count", Data: colRows},
		{Name: "rejects", Data: colRejects},
		{Name: "elapsed_ms", Data: colElapsed},
		{Name: "hostname", Data: colHost},
	}
	cols := "file_path, file_size, rows_read, row_count, rejects, elapsed_ms, hostname"
	if withSkipped {
		input = append(input, proto.InputColumn{Name: "skipped_rows", Data: colSkipped})
		cols += ", skipped_rows"
	}
	return conn.Do(ctx, ch.Query{
		Body:  fmt.Sprintf("INSERT INTO %s (%s) VALUES", table, cols),
		Input: input,
	})
}
