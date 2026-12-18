package wdlayout

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/parquet-go/parquet-go"
)

// rowKey is a row's digest: SHA-256, cut to 128 bits, of every value but the skipped columns'.
type rowKey [16]byte

// eachRow hands the digest of every row of a Parquet file to fn, leaving out the named columns, and
// counts the rows. A named column the file lacks is an error: the comparison would not be the one
// asked for.
func eachRow(path string, skip []string, fn func(rowKey)) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return 0, err
	}
	pf, err := parquet.OpenFile(f, fi.Size())
	if err != nil {
		return 0, err
	}
	// Values are hashed by column name, in name order, and as what they hold rather than how they
	// are stored: the same spot in a file whose columns come in another order, or whose azimuth is
	// stored as Int16 instead of Float32 (both are WsprDaemon's), hashes the same.
	left := map[int]bool{}
	for _, name := range skip {
		leaf, ok := pf.Schema().Lookup(name)
		if !ok {
			return 0, fmt.Errorf("%w: no %s column", ErrLayout, name)
		}
		left[leaf.ColumnIndex] = true
	}
	names := map[int]string{}
	var order []int // column indexes, by name
	for _, path := range pf.Schema().Columns() {
		leaf, _ := pf.Schema().Lookup(path...)
		if !left[leaf.ColumnIndex] {
			names[leaf.ColumnIndex] = strings.Join(path, ".")
			order = append(order, leaf.ColumnIndex)
		}
	}
	sort.Slice(order, func(i, j int) bool { return names[order[i]] < names[order[j]] })
	unsigned := map[int]bool{}
	for _, c := range order {
		leaf, _ := pf.Schema().Lookup(strings.Split(names[c], ".")...)
		if lt := leaf.Node.Type().LogicalType(); lt != nil && lt.Integer != nil && !lt.Integer.IsSigned {
			unsigned[c] = true
		}
	}
	vals := make([][]byte, len(order))
	pos := map[int]int{}
	for i, c := range order {
		pos[c] = i
	}
	var n int64
	buf := make([]parquet.Row, 1024)
	var b []byte
	for _, rg := range pf.RowGroups() {
		rows := rg.Rows()
		for {
			k, err := rows.ReadRows(buf)
			for _, row := range buf[:k] {
				for i := range vals {
					vals[i] = nil
				}
				for _, v := range row {
					if i, ok := pos[v.Column()]; ok {
						vals[i] = canonical(v, unsigned[v.Column()])
					}
				}
				h := sha256.New()
				for i, c := range order {
					// Name and value, each length-prefixed: two different rows never hash the same.
					b = binary.BigEndian.AppendUint32(b[:0], uint32(len(names[c])))
					b = append(b, names[c]...)
					b = binary.BigEndian.AppendUint32(b, uint32(len(vals[i])))
					b = append(b, vals[i]...)
					h.Write(b)
				}
				var key rowKey
				copy(key[:], h.Sum(nil))
				fn(key)
				n++
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				rows.Close()
				return n, err
			}
		}
		if err := rows.Close(); err != nil {
			return n, err
		}
	}
	return n, nil
}

// MissingRows counts the rows of old that new does not hold, each row compared whole except for the
// skipped columns, as multisets: a row old holds twice must be in new twice. WsprDaemon rows have no
// id, so the row itself is what identifies a spot.
func MissingRows(old, new string, skip ...string) (int64, error) {
	have := map[rowKey]int32{}
	if _, err := eachRow(old, skip, func(k rowKey) { have[k]++ }); err != nil {
		return 0, fmt.Errorf("%s: %w", old, err)
	}
	if _, err := eachRow(new, skip, func(k rowKey) {
		if c, ok := have[k]; ok {
			if c == 1 {
				delete(have, k)
			} else {
				have[k] = c - 1
			}
		}
	}); err != nil {
		return 0, fmt.Errorf("%s: %w", new, err)
	}
	var missing int64
	for _, c := range have {
		missing += int64(c)
	}
	return missing, nil
}

// canonical is a value as what it holds: a number as its decimal (a whole float as an integer, so an
// Int16 azimuth and a Float32 one holding the same value agree), text as its bytes, a null as "\x00".
func canonical(v parquet.Value, unsigned bool) []byte {
	if v.IsNull() {
		return []byte{0}
	}
	switch v.Kind() {
	case parquet.Boolean:
		return strconv.AppendBool([]byte{'b'}, v.Boolean())
	case parquet.Int32:
		if unsigned {
			return strconv.AppendUint([]byte{'n'}, uint64(uint32(v.Int32())), 10)
		}
		return strconv.AppendInt([]byte{'n'}, int64(v.Int32()), 10)
	case parquet.Int64:
		if unsigned {
			return strconv.AppendUint([]byte{'n'}, uint64(v.Int64()), 10)
		}
		return strconv.AppendInt([]byte{'n'}, v.Int64(), 10)
	case parquet.Float, parquet.Double:
		f := v.Double()
		if v.Kind() == parquet.Float {
			f = float64(v.Float())
		}
		if f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			return strconv.AppendInt([]byte{'n'}, int64(f), 10)
		}
		return strconv.AppendFloat([]byte{'n'}, f, 'g', -1, 64)
	default:
		return append([]byte{'s'}, v.AppendBytes(nil)...)
	}
}
