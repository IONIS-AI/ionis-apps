package common

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"syscall"
)

// OpenLock opens a lock file another account may have made. In a sticky, world-writable folder
// such as /tmp, the kernel refuses O_CREAT on an existing file another user owns
// (fs.protected_regular), so an existing file is opened read-only, which is enough for flock.
// It opens without blocking and without following a link, and accepts only a regular file, so a
// FIFO or link planted at the path is an error, not a hang or someone else's file.
func OpenLock(path string) (*os.File, error) {
	const flags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW
	f, err := os.OpenFile(path, os.O_RDONLY|flags, 0)
	if errors.Is(err, fs.ErrNotExist) {
		f, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDONLY|flags, 0o644)
		if err == nil {
			// Readable by every loader account whatever this one's umask, or the next is refused.
			if err = f.Chmod(0o644); err != nil {
				f.Close()
				return nil, err
			}
		} else if errors.Is(err, fs.ErrExist) {
			f, err = os.OpenFile(path, os.O_RDONLY|flags, 0) // made by another run a moment ago
		}
	}
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	return f, nil
}
