// Package parquetmeta reads what a loader needs from a Parquet file's footer: the row count and the
// top-level column names. It reads only the footer (Thrift compact protocol), so it is a count made
// independently of whatever later reads the rows, and it needs no Parquet library.
package parquetmeta

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// Meta is a file's row count and its top-level column names, in file order.
type Meta struct {
	Rows    int64
	Columns []string
}

const maxFooter = 64 << 20

// Read reads the footer of the Parquet file at path.
func Read(path string) (Meta, error) {
	f, err := os.Open(path)
	if err != nil {
		return Meta{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return Meta{}, err
	}
	size := fi.Size()
	if size < 12 {
		return Meta{}, errors.New("too short to be Parquet")
	}
	head, tail := make([]byte, 4), make([]byte, 8)
	if _, err := f.ReadAt(head, 0); err != nil {
		return Meta{}, err
	}
	if _, err := f.ReadAt(tail, size-8); err != nil {
		return Meta{}, err
	}
	if string(head) != "PAR1" || string(tail[4:]) != "PAR1" {
		return Meta{}, errors.New("not Parquet (no PAR1 at both ends: cut short?)")
	}
	n := int64(binary.LittleEndian.Uint32(tail[:4]))
	if n <= 0 || n > maxFooter || n > size-12 {
		return Meta{}, fmt.Errorf("footer length %d does not fit the file", n)
	}
	buf := make([]byte, n)
	if _, err := f.ReadAt(buf, size-8-n); err != nil {
		return Meta{}, err
	}
	return parseFooter(buf)
}

// parseFooter reads FileMetaData: field 2 is the schema (list of SchemaElement), field 3 num_rows.
func parseFooter(b []byte) (Meta, error) {
	r := &reader{b: b}
	var m Meta
	var schema []element
	gotRows := false
	err := r.structFields(func(id int16, typ byte) error {
		switch {
		case id == 2 && typ == tList:
			et, size, err := r.listHeader()
			if err != nil {
				return err
			}
			if et != tStruct {
				return errors.New("schema is not a list of structs")
			}
			for i := 0; i < size; i++ {
				e, err := r.element()
				if err != nil {
					return err
				}
				schema = append(schema, e)
			}
			return nil
		case id == 3 && typ == tI64:
			v, err := r.varint()
			m.Rows, gotRows = zigzag(v), true
			return err
		}
		return r.skip(typ)
	})
	if err != nil {
		return Meta{}, fmt.Errorf("footer: %w", err)
	}
	if !gotRows || len(schema) == 0 {
		return Meta{}, errors.New("footer has no row count or no schema")
	}
	// schema[0] is the root; its children are the top-level columns. A nested column's own
	// children follow it, depth first, and are skipped.
	var walk func(i int) (int, error)
	walk = func(i int) (int, error) {
		if i >= len(schema) {
			return i, errors.New("schema ends early")
		}
		next := i + 1
		for c := 0; c < int(schema[i].children); c++ {
			var err error
			if next, err = walk(next); err != nil {
				return next, err
			}
		}
		return next, nil
	}
	next := 1
	for c := 0; c < int(schema[0].children); c++ {
		if next >= len(schema) {
			return Meta{}, errors.New("schema ends early")
		}
		m.Columns = append(m.Columns, schema[next].name)
		var err error
		if next, err = walk(next); err != nil {
			return Meta{}, err
		}
	}
	if next != len(schema) {
		return Meta{}, fmt.Errorf("schema has %d elements, the tree uses %d", len(schema), next)
	}
	return m, nil
}

type element struct {
	name     string
	children int32
}

// Thrift compact protocol types.
const (
	tStop   = 0
	tTrue   = 1
	tFalse  = 2
	tByte   = 3
	tI16    = 4
	tI32    = 5
	tI64    = 6
	tDouble = 7
	tBinary = 8
	tList   = 9
	tSet    = 10
	tMap    = 11
	tStruct = 12
)

type reader struct {
	b     []byte
	i     int
	depth int
}

func (r *reader) byte() (byte, error) {
	if r.i >= len(r.b) {
		return 0, io.ErrUnexpectedEOF
	}
	c := r.b[r.i]
	r.i++
	return c, nil
}

func (r *reader) varint() (uint64, error) {
	var v uint64
	for shift := uint(0); shift < 64; shift += 7 {
		c, err := r.byte()
		if err != nil {
			return 0, err
		}
		v |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return v, nil
		}
	}
	return 0, errors.New("varint too long")
}

func zigzag(v uint64) int64 { return int64(v>>1) ^ -int64(v&1) }

func (r *reader) binary() ([]byte, error) {
	n, err := r.varint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)-r.i) {
		return nil, io.ErrUnexpectedEOF
	}
	s := r.b[r.i : r.i+int(n)]
	r.i += int(n)
	return s, nil
}

func (r *reader) listHeader() (byte, int, error) {
	c, err := r.byte()
	if err != nil {
		return 0, 0, err
	}
	size := int(c >> 4)
	if size == 15 {
		n, err := r.varint()
		if err != nil {
			return 0, 0, err
		}
		if n > uint64(len(r.b)) { // every element takes at least a byte
			return 0, 0, errors.New("list longer than the footer")
		}
		size = int(n)
	}
	return c & 0x0f, size, nil
}

// structFields calls fn for each field of a struct until its stop byte.
func (r *reader) structFields(fn func(id int16, typ byte) error) error {
	r.depth++
	defer func() { r.depth-- }()
	if r.depth > 64 {
		return errors.New("nested too deep")
	}
	var last int16
	for {
		c, err := r.byte()
		if err != nil {
			return err
		}
		typ := c & 0x0f
		if typ == tStop {
			return nil
		}
		id := last + int16(c>>4)
		if c>>4 == 0 {
			v, err := r.varint()
			if err != nil {
				return err
			}
			id = int16(zigzag(v))
		}
		last = id
		if err := fn(id, typ); err != nil {
			return err
		}
	}
}

func (r *reader) element() (element, error) {
	var e element
	err := r.structFields(func(id int16, typ byte) error {
		switch {
		case id == 4 && typ == tBinary:
			s, err := r.binary()
			e.name = string(s)
			return err
		case id == 5 && typ == tI32:
			v, err := r.varint()
			e.children = int32(zigzag(v))
			if e.children < 0 {
				return errors.New("negative num_children")
			}
			return err
		}
		return r.skip(typ)
	})
	return e, err
}

// skip passes over a value of the given type. Every nesting (struct, list, set, map) counts
// against the depth limit, so a malformed footer is an error, never a stack overflow.
func (r *reader) skip(typ byte) error {
	if typ == tList || typ == tSet || typ == tMap {
		r.depth++
		defer func() { r.depth-- }()
		if r.depth > 64 {
			return errors.New("nested too deep")
		}
	}
	switch typ {
	case tTrue, tFalse:
		return nil // a field's boolean is in its header
	case tByte:
		_, err := r.byte()
		return err
	case tI16, tI32, tI64:
		_, err := r.varint()
		return err
	case tDouble:
		if len(r.b)-r.i < 8 {
			return io.ErrUnexpectedEOF
		}
		r.i += 8
		return nil
	case tBinary:
		_, err := r.binary()
		return err
	case tList, tSet:
		et, size, err := r.listHeader()
		if err != nil {
			return err
		}
		for i := 0; i < size; i++ {
			if et == tTrue || et == tFalse { // in a list, each boolean is a byte
				if _, err := r.byte(); err != nil {
					return err
				}
				continue
			}
			if err := r.skip(et); err != nil {
				return err
			}
		}
		return nil
	case tMap:
		n, err := r.varint()
		if err != nil || n == 0 {
			return err
		}
		if n > uint64(len(r.b)) {
			return errors.New("map longer than the footer")
		}
		kv, err := r.byte()
		if err != nil {
			return err
		}
		for i := uint64(0); i < n; i++ {
			if err := r.skip(kv >> 4); err != nil {
				return err
			}
			if err := r.skip(kv & 0x0f); err != nil {
				return err
			}
		}
		return nil
	case tStruct:
		return r.structFields(func(_ int16, t byte) error { return r.skip(t) })
	}
	return fmt.Errorf("unknown Thrift type %d", typ)
}
