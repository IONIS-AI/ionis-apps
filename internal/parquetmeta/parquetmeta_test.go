package parquetmeta

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// testdata/sample.parquet: 1234 rows; columns a, b, nested (a tuple of two), flag. Made by
// clickhouse-local, a writer independent of this reader.
func TestRead(t *testing.T) {
	m, err := Read("testdata/sample.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if m.Rows != 1234 {
		t.Errorf("rows %d, want 1234", m.Rows)
	}
	if want := []string{"a", "b", "nested", "flag"}; !reflect.DeepEqual(m.Columns, want) {
		t.Errorf("columns %v, want %v (a nested column's children are not top-level columns)", m.Columns, want)
	}
}

// A footer nested far deeper than any real one (lists inside lists) is an error, not a stack
// overflow: every container counts against the depth limit, not only structs.
func TestDeepNesting(t *testing.T) {
	var b []byte
	b = append(b, 0x19) // field 1, type list
	for i := 0; i < 100000; i++ {
		b = append(b, 0x19) // a list of one element, itself a list
	}
	b = append(b, 0x10, 0x00) // innermost: an empty list of bytes; then stop
	if _, err := parseFooter(b); err == nil || !strings.Contains(err.Error(), "nested too deep") {
		t.Fatalf("a 100,000-deep footer: %v, want the depth limit to stop it", err)
	}
}

func TestReadRefusesDamage(t *testing.T) {
	good, err := os.ReadFile("testdata/sample.parquet")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cases := map[string][]byte{
		"cut short":       good[:len(good)/2],
		"empty":           {},
		"footer too long": append(append([]byte{}, good[:len(good)-8]...), 0xff, 0xff, 0xff, 0x7f, 'P', 'A', 'R', '1'),
		"not parquet":     []byte("PAR1 this is plain text and not a footer PAR1"),
	}
	for name, b := range cases {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if m, err := Read(p); err == nil {
			t.Errorf("%s: read as %+v, want an error", name, m)
		}
	}
	// Every truncation of the footer itself must be an error, never a panic or a short schema.
	n := len(good)
	for cut := 1; cut < 200 && cut < n-12; cut++ {
		b := append([]byte{}, good...)
		copy(b[n-8-cut:], make([]byte, cut)) // zero the footer's last bytes
		p := filepath.Join(dir, "zeroed")
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if m, err := Read(p); err == nil && (m.Rows != 1234 || len(m.Columns) != 4) {
			t.Errorf("zeroing %d footer bytes read as %+v without an error", cut, m)
		}
	}
}
