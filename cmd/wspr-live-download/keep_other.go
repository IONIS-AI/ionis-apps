//go:build !linux

package main

import "os"

// renameNoReplace renames src to dst unless dst exists. Without renameat2 it publishes by a hard
// link, which fails if dst exists (and where the filesystem has no hard links); the caller removes
// src. The downloader runs on Linux; this keeps the package building and testing elsewhere.
func renameNoReplace(src, dst string) error {
	return os.Link(src, dst)
}
