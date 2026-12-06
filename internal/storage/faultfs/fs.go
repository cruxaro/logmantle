// Package faultfs models file and namespace durability for storage tests and
// simulation. Its caller owns scheduling and must discard handles on crashes.
package faultfs

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/orivstelq/logmantle/internal/storage"
)

type Operation string

const (
	Create        Operation = "create"
	Write         Operation = "write"
	FileSync      Operation = "file-sync"
	DirectorySync Operation = "directory-sync"
	Truncate      Operation = "truncate"
	Rename        Operation = "rename"
	Remove        Operation = "remove"
)

var ErrInjected = errors.New("injected filesystem failure")

type Fault struct {
	Operation Operation
	// Prefix matches the operation's source basename.
	Prefix string
	Skip   int
	// Partial writes copy up to this many bytes before returning ErrInjected.
	Partial int
}

type inode struct {
	mode                     fs.FileMode
	data, stableData         []byte
	children, stableChildren map[string]*inode
}

func directory(mode fs.FileMode) *inode {
	return &inode{mode: mode | fs.ModeDir, children: map[string]*inode{}, stableChildren: map[string]*inode{}}
}

type FS struct {
	root  *inode
	fault *Fault
}

func New() *FS {
	return &FS{root: directory(0700)}
}

func (f *FS) Arm(fault Fault) { f.fault = &fault }
func (f *FS) Armed() bool     { return f.fault != nil }

func (f *FS) match(op Operation, name string) *Fault {
	if f.fault == nil || f.fault.Operation != op || !strings.HasPrefix(path.Base(name), f.fault.Prefix) {
		return nil
	}
	if f.fault.Skip > 0 {
		f.fault.Skip--
		return nil
	}
	fault := f.fault
	f.fault = nil
	return fault
}

// PowerLoss loses unsynchronized file bytes and unsynchronized directory
// updates. Each prior directory sync captures a name-to-inode mapping.
func (f *FS) PowerLoss() {
	f.fault = nil
	restore(f.root)
}

// DurableView copies the namespace and file contents that would survive
// PowerLoss. Inspecting the copy leaves the running filesystem untouched.
func (f *FS) DurableView() storage.FS {
	return &FS{root: copyDurable(f.root)}
}

func copyDurable(n *inode) *inode {
	out := &inode{mode: n.mode}
	if !n.mode.IsDir() {
		out.data = slices.Clone(n.stableData)
		return out
	}
	out.children = make(map[string]*inode, len(n.stableChildren))
	for name, child := range n.stableChildren {
		out.children[name] = copyDurable(child)
	}
	return out
}

func restore(n *inode) {
	if n.mode.IsDir() {
		n.children = maps.Clone(n.stableChildren)
		for _, child := range n.children {
			restore(child)
		}
		return
	}
	n.data = slices.Clone(n.stableData)
}

func (f *FS) lookup(name string) (*inode, error) {
	n := f.root
	for part := range strings.SplitSeq(strings.Trim(path.Clean("/"+name), "/"), "/") {
		if part == "" {
			continue
		}
		n = n.children[part]
		if n == nil {
			return nil, fs.ErrNotExist
		}
	}
	return n, nil
}

func (f *FS) parent(name string) (*inode, string, error) {
	parent, err := f.lookup(path.Dir(name))
	if err == nil && !parent.mode.IsDir() {
		err = fs.ErrInvalid
	}
	return parent, path.Base(name), err
}

func (f *FS) Mkdir(name string, mode fs.FileMode) error {
	parent, base, err := f.parent(name)
	if err != nil {
		return err
	}
	if parent.children[base] != nil {
		return fs.ErrExist
	}
	parent.children[base] = directory(mode)
	return nil
}

func (f *FS) OpenFile(name string, flags int, mode fs.FileMode) (storage.File, error) {
	n, err := f.lookup(name)
	switch {
	case err == nil && flags&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL:
		return nil, fs.ErrExist
	case errors.Is(err, fs.ErrNotExist) && flags&os.O_CREATE != 0:
		if f.match(Create, name) != nil {
			return nil, ErrInjected
		}
		parent, base, err := f.parent(name)
		if err != nil {
			return nil, err
		}
		n = &inode{mode: mode.Perm()}
		parent.children[base] = n
	case err != nil:
		return nil, err
	}
	writeable := flags&(os.O_WRONLY|os.O_RDWR) != 0
	if n.mode.IsDir() && writeable {
		return nil, fs.ErrInvalid
	}
	if flags&os.O_TRUNC != 0 && writeable {
		n.data = nil
	}
	h := &handle{fs: f, n: n, name: name, writeable: writeable}
	if flags&os.O_APPEND != 0 {
		h.offset = len(n.data)
	}
	return h, nil
}

func (f *FS) Remove(name string) error {
	if f.match(Remove, name) != nil {
		return ErrInjected
	}
	parent, base, err := f.parent(name)
	if err != nil {
		return err
	}
	n, ok := parent.children[base]
	if !ok {
		return fs.ErrNotExist
	}
	if len(n.children) != 0 {
		return fs.ErrInvalid
	}
	delete(parent.children, base)
	return nil
}

func (f *FS) Rename(oldName, newName string) error {
	if f.match(Rename, oldName) != nil {
		return ErrInjected
	}
	oldParent, oldBase, err := f.parent(oldName)
	if err != nil {
		return err
	}
	n, ok := oldParent.children[oldBase]
	if !ok {
		return fs.ErrNotExist
	}
	newParent, newBase, err := f.parent(newName)
	if err != nil {
		return err
	}
	if prior := newParent.children[newBase]; prior != nil && (prior.mode.IsDir() || n.mode.IsDir()) {
		return fs.ErrInvalid
	}
	delete(oldParent.children, oldBase)
	newParent.children[newBase] = n
	return nil
}

type handle struct {
	fs                *FS
	n                 *inode
	name              string
	offset, dirOffset int
	writeable, closed bool
}

func (h *handle) Close() error {
	h.closed = true
	return nil
}

func (h *handle) Stat() (fs.FileInfo, error) {
	if h.closed {
		return nil, fs.ErrClosed
	}
	return info{h.n, path.Base(h.name)}, nil
}

func (h *handle) ReadAt(p []byte, offset int64) (int, error) {
	if h.closed {
		return 0, fs.ErrClosed
	}
	if offset < 0 || h.n.mode.IsDir() {
		return 0, fs.ErrInvalid
	}
	if offset >= int64(len(h.n.data)) && len(p) != 0 {
		return 0, io.EOF
	}
	n := 0
	if len(p) != 0 {
		n = copy(p, h.n.data[offset:])
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *handle) Write(p []byte) (int, error) {
	if err := h.checkWrite(); err != nil {
		return 0, err
	}
	var err error
	if fault := h.fs.match(Write, h.name); fault != nil {
		p = p[:min(max(fault.Partial, 0), len(p))]
		err = ErrInjected
	}
	end := h.offset + len(p)
	if end > len(h.n.data) {
		h.n.data = append(h.n.data, make([]byte, end-len(h.n.data))...)
	}
	n := copy(h.n.data[h.offset:], p)
	h.offset += n
	return n, err
}

func (h *handle) Truncate(size int64) error {
	if err := h.checkWrite(); err != nil {
		return err
	}
	if size < 0 || size > int64(len(h.n.data)) {
		return fmt.Errorf("faultfs truncation must shrink a file: %w", fs.ErrInvalid)
	}
	if h.fs.match(Truncate, h.name) != nil {
		return ErrInjected
	}
	h.n.data = h.n.data[:size]
	return nil
}

func (h *handle) checkWrite() error {
	if h.closed {
		return fs.ErrClosed
	}
	if !h.writeable || h.n.mode.IsDir() {
		return fs.ErrPermission
	}
	return nil
}

func (h *handle) Sync() error {
	if h.closed {
		return fs.ErrClosed
	}
	if h.n.mode.IsDir() {
		if h.fs.match(DirectorySync, h.name) != nil {
			return ErrInjected
		}
		h.n.stableChildren = maps.Clone(h.n.children)
		return nil
	}
	if h.fs.match(FileSync, h.name) != nil {
		return ErrInjected
	}
	h.n.stableData = slices.Clone(h.n.data)
	return nil
}

func (h *handle) ReadDir(count int) ([]fs.DirEntry, error) {
	if h.closed {
		return nil, fs.ErrClosed
	}
	if !h.n.mode.IsDir() {
		return nil, fs.ErrInvalid
	}
	names := slices.Sorted(maps.Keys(h.n.children))
	if count > 0 && h.dirOffset >= len(names) {
		return nil, io.EOF
	}
	end := len(names)
	if count > 0 {
		end = min(end, h.dirOffset+count)
	}
	entries := make([]fs.DirEntry, 0, end-h.dirOffset)
	for _, name := range names[h.dirOffset:end] {
		entries = append(entries, info{h.n.children[name], name})
	}
	h.dirOffset = end
	return entries, nil
}

type info struct {
	n    *inode
	name string
}

func (i info) Name() string               { return i.name }
func (i info) Size() int64                { return int64(len(i.n.data)) }
func (i info) Mode() fs.FileMode          { return i.n.mode }
func (i info) ModTime() time.Time         { return time.Time{} }
func (i info) IsDir() bool                { return i.n.mode.IsDir() }
func (i info) Sys() any                   { return nil }
func (i info) Type() fs.FileMode          { return i.n.mode.Type() }
func (i info) Info() (fs.FileInfo, error) { return i, nil }
