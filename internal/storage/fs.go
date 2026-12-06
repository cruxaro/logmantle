// Package storage owns the authoritative segmented Raft log and recovery policy.
package storage

import (
	"io"
	"io/fs"
	"os"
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
	return os.OpenFile(name, flag, mode)
}
func (OSFS) Mkdir(name string, mode fs.FileMode) error { return os.Mkdir(name, mode) }
func (OSFS) Rename(oldPath, newPath string) error      { return os.Rename(oldPath, newPath) }
func (OSFS) Remove(name string) error                  { return os.Remove(name) }
