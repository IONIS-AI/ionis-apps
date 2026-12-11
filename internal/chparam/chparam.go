// Package chparam holds the query helpers the loaders share: an escaped String parameter, a
// check on a table's column layout, and the rule for a table name taken from a flag.
package chparam

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/ClickHouse/ch-go"
	"github.com/ClickHouse/ch-go/proto"
)

// String is a String query parameter, quoted and escaped. ch-go (v0.69) sends a parameter's
// value as given, and the server reads it twice: first as a quoted literal, then the result as
// an escaped text field, where a raw tab or newline ends the value. So it is escaped for the
// second reading, then quoted for the first. One layer alone breaks on a tab or newline, and
// reads a backslash before a newline wrongly.
func String(key, v string) proto.Parameter {
	inner := strings.NewReplacer(`\`, `\\`, "\n", `\n`, "\t", `\t`, "\r", `\r`, "\x00", `\0`, "\b", `\b`, "\f", `\f`).Replace(v)
	outer := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(inner)
	return proto.Parameter{Key: key, Value: "'" + outer + "'"}
}

// Identifier is what a database or table name from a flag may be; it is written into SQL text.
var Identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// SplitTable checks a "db.table" name and returns its parts.
func SplitTable(fqn string) (db, table string, err error) {
	parts := strings.Split(fqn, ".")
	if len(parts) != 2 || !Identifier.MatchString(parts[0]) || !Identifier.MatchString(parts[1]) {
		return "", "", fmt.Errorf("%q is not db.table (lower-case letters, digits, _)", fqn)
	}
	return parts[0], parts[1], nil
}

// RequireColumns refuses a table whose named columns are missing or of another type.
func RequireColumns(ctx context.Context, conn *ch.Client, db, table string, want map[string]string) error {
	var name, typ proto.ColStr
	err := conn.Do(ctx, ch.Query{
		Body:       "SELECT name, type FROM system.columns WHERE database = {d:String} AND table = {t:String}",
		Parameters: []proto.Parameter{String("d", db), String("t", table)},
		Result:     proto.Results{{Name: "name", Data: &name}, {Name: "type", Data: &typ}},
	})
	if err != nil {
		return fmt.Errorf("reading %s.%s's columns: %w", db, table, err)
	}
	have := map[string]string{}
	for i := 0; i < name.Rows(); i++ {
		have[name.Row(i)] = typ.Row(i)
	}
	for c, t := range want {
		if have[c] != t {
			return fmt.Errorf("%s.%s: column %s must be %s (it is %q); apply ionis-core's ddl first", db, table, c, t, have[c])
		}
	}
	return nil
}

// Count is SELECT count() with a WHERE clause written by the caller (parameters only for values).
func Count(ctx context.Context, conn *ch.Client, fqn, where string, params ...proto.Parameter) (uint64, error) {
	var n proto.ColUInt64
	body := "SELECT count() FROM " + fqn
	if where != "" {
		body += " WHERE " + where
	}
	if err := conn.Do(ctx, ch.Query{Body: body, Parameters: params, Result: proto.Results{{Name: "count()", Data: &n}}}); err != nil {
		return 0, err
	}
	if n.Rows() != 1 {
		return 0, fmt.Errorf("count of %s: %d result rows", fqn, n.Rows())
	}
	return n.Row(0), nil
}
