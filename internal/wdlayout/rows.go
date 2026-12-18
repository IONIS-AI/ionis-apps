package wdlayout

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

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
	left := map[int]bool{}
	for _, name := range skip {
		leaf, ok := pf.Schema().Lookup(name)
		if !ok {
			return 0, fmt.Errorf("%w: no %s column", ErrLayout, name)
		}
		left[leaf.ColumnIndex] = true
	}
	var n int64
	buf := make([]parquet.Row, 1024)
	var b []byte
	for _, rg := range pf.RowGroups() {
		rows := rg.Rows()
		for {
			k, err := rows.ReadRows(buf)
			for _, row := range buf[:k] {
				h := sha256.New()
				for _, v := range row {
					if left[v.Column()] {
						continue
					}
					// Column, null or not, kind and the value's bytes, each length-prefixed: two
					// different rows never hash the same input.
					b = binary.BigEndian.AppendUint32(b[:0], uint32(v.Column()))
					if v.IsNull() {
						b = append(b, 0)
					} else {
						b = append(b, 1, byte(v.Kind()))
						val := v.AppendBytes(nil)
						b = binary.BigEndian.AppendUint32(b, uint32(len(val)))
						b = append(b, val...)
					}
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
