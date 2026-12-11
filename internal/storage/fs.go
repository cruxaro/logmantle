// Package storage owns the authoritative segmented Raft log and recovery policy.
package storage

import (
	"fmt"
	"io"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"
)

// File is the subset of file operations exercised by durable storage. A
// directory handle uses ReadDir and Sync. Implementations must preserve short
// write counts and errors so callers can distinguish an incomplete operation.
type File interface {
	io.ReaderAt
	io.Writer
	io.Closer
	ReadDir(n int) ([]fs.DirEntry, error)
	Stat() (fs.FileInfo, error)
	Sync() error
	Truncate(size int64) error
}

// FS isolates namespace operations from byte writes and durability barriers.
type FS interface {
	OpenFile(name string, flag int, mode fs.FileMode) (File, error)
	Mkdir(name string, mode fs.FileMode) error
	Rename(oldPath, newPath string) error
	Remove(name string) error
}

type OSFS struct{}

func (OSFS) OpenFile(name string, flag int, mode fs.FileMode) (File, error) {
	// A damaged directory can name a pipe or symlink where a segment belongs.
	// Opening a pipe for validation must not wait for its other endpoint.
	f, err := os.OpenFile(name, flag|unix.O_NOFOLLOW|unix.O_NONBLOCK, mode)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !info.IsDir() && !info.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("%w: special file in storage", ErrCorrupt)
	}
	return f, nil
}
func (OSFS) Mkdir(name string, mode fs.FileMode) error { return os.Mkdir(name, mode) }
func (OSFS) Rename(oldPath, newPath string) error      { return os.Rename(oldPath, newPath) }
func (OSFS) Remove(name string) error                  { return os.Remove(name) }
