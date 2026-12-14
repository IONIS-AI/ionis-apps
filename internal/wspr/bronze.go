package wspr

// bronze.go — wspr.bronze's shape and the rules every writer of it shares.
//
// wspr-reload builds the table from the kept inputs and wspr-live-ingest adds each day's spots. Both
// write through Convert (row.go), read wspr.live lines through ParseLive (live.go), check the target
// against BronzeColumns before writing, and keep one copy of an id that one input holds twice by
// CopyOrder, so a row cannot differ by which program wrote it (IONIS Data Spec, wspr.bronze
// derived_from.merge).

import (
	"context"
	"fmt"
	"strings"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
)

// Column is one column of a table: its name and ClickHouse type.
type Column struct{ Name, Type string }

// BronzeColumns is wspr.bronze's shape, in order (IONIS Data Spec 4.3.0 onward): frequency in Hz,
// frequency_precision, source, a signed code and a whole version. A writer refuses a target that
// differs: a code column of UInt8, say, would store -1 as 255.
var BronzeColumns = []Column{
	{"id", "UInt64"}, {"timestamp", "DateTime"}, {"reporter", "FixedString(16)"}, {"reporter_grid", "FixedString(8)"},
	{"snr", "Int8"}, {"frequency", "UInt64"}, {"frequency_precision", "LowCardinality(String)"},
	{"callsign", "FixedString(16)"}, {"grid", "FixedString(8)"}, {"power", "Int8"}, {"drift", "Int8"},
	{"distance", "UInt32"}, {"azimuth", "UInt16"}, {"band", "Int32"}, {"mode", "FixedString(8)"},
	{"version", "String"}, {"code", "Int8"}, {"column_count", "UInt8"}, {"source", "LowCardinality(String)"},
}

// RowHash is the last tie-break between copies of one id inside one input: the lowest hash of the
// row's values. It is evaluated by ClickHouse over columns typed as Convert's Row is stored
// (FixedString callsigns and locators, String version, Int8 code), so every writer gets the same
// hash for the same copy.
const RowHash = "cityHash64(timestamp, reporter, reporter_grid, snr, frequency, callsign, grid, power, drift, distance, azimuth, band, version, code)"

// CopyOrder ranks the copies of one id inside one input; the first is kept: the earliest
// timestamp, then a non-zero distance, then the lowest RowHash (spec SOURCE-18).
const CopyOrder = "timestamp, distance = 0, " + RowHash

// ColumnTypes reads a table's columns in order. table is db.table.
func ColumnTypes(ctx context.Context, conn *ch.Client, table string) ([]Column, error) {
	db, tb, ok := strings.Cut(table, ".")
	if !ok {
		return nil, fmt.Errorf("%q is not db.table", table)
	}
	var name, typ proto.ColStr
	var out []Column
	err := conn.Do(ctx, ch.Query{
		Body:       "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {tb:String} ORDER BY position",
		Parameters: ch.Parameters(map[string]any{"db": db, "tb": tb}),
		Result:     proto.Results{{Name: "name", Data: &name}, {Name: "type", Data: &typ}},
		OnResult: func(context.Context, proto.Block) error {
			for i := 0; i < name.Rows(); i++ {
				out = append(out, Column{name.Row(i), typ.Row(i)})
			}
			name.Reset()
			typ.Reset()
			return nil
		}})
	if err == nil && len(out) == 0 {
		err = fmt.Errorf("%s has no columns", table)
	}
	return out, err
}

// PlainMergeTree refuses a table whose engine is not MergeTree: a Replacing or Collapsing engine
// would drop rows that share a sort key, distinct spots among them.
func PlainMergeTree(ctx context.Context, conn *ch.Client, table string) error {
	db, tb, ok := strings.Cut(table, ".")
	if !ok {
		return fmt.Errorf("%q is not db.table", table)
	}
	var eng proto.ColStr
	err := conn.Do(ctx, ch.Query{
		Body:       "SELECT engine FROM system.tables WHERE database = {db:String} AND name = {tb:String}",
		Parameters: ch.Parameters(map[string]any{"db": db, "tb": tb}),
		Result:     proto.Results{{Name: "engine", Data: &eng}}})
	if err != nil {
		return err
	}
	if eng.Rows() != 1 || eng.Row(0) != "MergeTree" {
		return fmt.Errorf("%s is not a plain MergeTree table", table)
	}
	return nil
}

// SameShape compares a table's columns with the shape it must have.
func SameShape(table string, cols, want []Column) error {
	if len(cols) != len(want) {
		return fmt.Errorf("%s has %d columns, the required shape has %d", table, len(cols), len(want))
	}
	for i, c := range cols {
		if c != want[i] {
			return fmt.Errorf("%s column %d is %s %s; the required shape has %s %s", table, i+1, c.Name, c.Type, want[i].Name, want[i].Type)
		}
	}
	return nil
}
