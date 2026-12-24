//go:build !linux

package main

import (
	"io"
	"os"
)

// openUncached is an ordinary open where O_DIRECT is not available.
func openUncached(path string) (io.ReadCloser, error) { return os.Open(path) }
