//go:build linux

package main

import "golang.org/x/sys/unix"

// renameNoReplace renames src to dst unless dst exists, atomically: renameat2(RENAME_NOREPLACE),
// which needs no hard-link support from the filesystem.
func renameNoReplace(src, dst string) error {
	return unix.Renameat2(unix.AT_FDCWD, src, unix.AT_FDCWD, dst, unix.RENAME_NOREPLACE)
}
