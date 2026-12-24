package main

import (
	"errors"
	"io"
	"os"
	"syscall"
	"unsafe"
)

// openUncached opens path for reading past the page cache where the filesystem allows it, so the
// lake's copy is checked as the server holds it, not as this host remembers writing it. A
// filesystem that refuses O_DIRECT (tmpfs) is read the ordinary way.
func openUncached(path string) (io.ReadCloser, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if errors.Is(err, syscall.EINVAL) {
		return os.Open(path) // O_DIRECT not supported here; any other error is the lake's, and reported
	}
	if err != nil {
		return nil, err
	}
	return &alignedReader{f: f, buf: aligned(1 << 20)}, nil
}

// alignedReader reads f through one buffer aligned to 4096 bytes, as O_DIRECT asks of some
// filesystems (XFS), and hands it out in whatever sizes the caller reads.
type alignedReader struct {
	f        *os.File
	buf      []byte
	pos, end int
}

func (r *alignedReader) Read(p []byte) (int, error) {
	if r.pos == r.end {
		n, err := r.f.Read(r.buf)
		if n == 0 {
			if err == nil {
				err = io.EOF
			}
			return 0, err
		}
		r.pos, r.end = 0, n
	}
	n := copy(p, r.buf[r.pos:r.end])
	r.pos += n
	return n, nil
}

func (r *alignedReader) Close() error { return r.f.Close() }

func aligned(size int) []byte {
	const a = 4096
	b := make([]byte, size+a)
	off := 0
	if rem := int(uintptr(unsafe.Pointer(&b[0])) & (a - 1)); rem != 0 {
		off = a - rem
	}
	return b[off : off+size]
}
