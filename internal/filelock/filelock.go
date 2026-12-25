// Package filelock takes a non-blocking exclusive lock on a file: flock on
// Unix, LockFileEx on Windows. The lock dies with the process. The lock file
// is never removed.
package filelock

import (
	"errors"
	"os"
)

// ErrLocked is returned by Try when another process (or another handle in this
// process) holds the lock.
var ErrLocked = errors.New("locked by another process")

// Lock is a held lock.
type Lock struct{ f *os.File }

// ErrSymlink is returned by Try when path is a symbolic link: following it
// could create or lock a file anywhere.
var ErrSymlink = errors.New("lock file is a symbolic link")

// Try creates path if needed and locks it without blocking. It refuses a path
// that is a symbolic link (Lstat first, and O_NOFOLLOW where the platform has
// it, against a link made in between).
func Try(path string) (*Lock, error) {
	if fi, err := os.Lstat(path); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return nil, ErrSymlink // the caller names the path as it shows paths
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|noFollow, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lock(f); err != nil {
		f.Close()
		return nil, err
	}
	return &Lock{f}, nil
}

// Release drops the lock.
func (l *Lock) Release() {
	unlock(l.f)
	l.f.Close()
}

// Probe reports whether the lock on an existing file is held. It never
// creates, writes or follows a link to a file: a missing one gives an error
// that is os.ErrNotExist.
func Probe(path string) (held bool, err error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return false, err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return false, ErrSymlink
	}
	if !fi.Mode().IsRegular() {
		return false, errors.New("lock file is not a regular file")
	}
	f, err := os.OpenFile(path, os.O_RDONLY|noFollow, 0)
	if err != nil {
		return false, err
	}
	defer f.Close()
	switch err := lock(f); {
	case err == nil:
		unlock(f)
		return false, nil
	case errors.Is(err, ErrLocked):
		return true, nil
	default:
		return false, err
	}
}
