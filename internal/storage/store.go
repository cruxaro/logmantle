package storage

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

var (
	ErrRange     = errors.New("entry index outside log")
	ErrCommitted = errors.New("replacement would change a committed entry")
	ErrFailed    = errors.New("storage stopped after I/O failure")
)

type Options struct {
	ObserveSync func(time.Duration)
	FS          FS
	Identity    config.Config
	// SegmentBytes is zero for the default. An existing log retains its limit.
	SegmentBytes int
}

type location struct {
	segment int
	offset  int
	size    int
	term    uint64
}

// Store serializes mutation, and permits concurrent readers. One Store may
// own a directory at a time. A failed store must be reopened before reuse.
type Store struct {
	mu          sync.RWMutex
	fs          FS
	dir         string
	m           manifest
	locations   []location
	failed      error
	observeSync func(time.Duration)
}

type Report struct {
	ClusterID           string `json:"cluster_id"`
	NodeID              uint64 `json:"node_id"`
	Segments            int    `json:"segments"`
	LastIndex           uint64 `json:"last_index"`
	Commit              uint64 `json:"commit"`
	Term                uint64 `json:"term"`
	Vote                uint64 `json:"vote"`
	IncompleteTailBytes int    `json:"incomplete_tail_bytes"`
}

func Open(dir string, options Options) (*Store, error) {
	return open(dir, options, false)
}

// OpenExisting requires a published nonempty log before recovery makes any
// changes. A missing directory or empty manifest cannot bootstrap a voter.
func OpenExisting(dir string, options Options) (*Store, error) {
	return open(dir, options, true)
}

func open(dir string, options Options, existing bool) (*Store, error) {
	options.Identity = options.Identity.Identity()
	if err := options.Identity.Validate(); err != nil {
		return nil, err
	}
	if options.SegmentBytes != 0 && (options.SegmentBytes < recordHeader || options.SegmentBytes > limits.SegmentBytes) {
		return nil, fmt.Errorf("%w: invalid segment size", ErrLimit)
	}
	s := newStore(dir, options.FS)
	s.observeSync = options.ObserveSync
	if !existing {
		created := s.fs.Mkdir(s.dir, 0700)
		if created != nil && !errors.Is(created, fs.ErrExist) {
			return nil, fmt.Errorf("create storage directory: %w", created)
		}
		// An existing directory may be the result of interrupted initialization.
		// The trusted parent may itself be a symlink (for example /tmp on
		// macOS). Keep it an ancestor when opening the directory for sync.
		if err := s.syncDirectory(filepath.Dir(s.dir) + "/."); err != nil {
			return nil, err
		}
	}
	m, files, err := s.loadManifest()
	if !existing && errors.Is(err, fs.ErrNotExist) && files != nil {
		if len(files) != 0 && (len(files) != 1 || files[0].Name() != stageName) {
			return nil, fmt.Errorf("%w: manifest missing from nonempty directory", ErrCorrupt)
		}
		m = manifest{identity: options.Identity, generation: 1, segmentBytes: options.SegmentBytes}
		if m.segmentBytes == 0 {
			m.segmentBytes = limits.SegmentBytes
		}
		if err := s.removeStage(); err != nil {
			return nil, err
		}
		if err := s.publish(m); err != nil {
			return nil, err
		}
		s.m = m
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if existing && m.last() == 0 {
		return nil, errors.New("existing log is empty")
	}
	if m.identity != options.Identity || options.SegmentBytes != 0 && options.SegmentBytes != m.segmentBytes {
		return nil, errors.New("storage identity or segment limit does not match the requested configuration")
	}
	if _, err := s.recover(m, files, true); err != nil {
		return nil, err
	}
	return s, nil
}

func Inspect(dir string, filesystem FS) (Report, error) {
	_, report, err := inspect(dir, filesystem)
	return report, err
}

// InspectLog returns a read-only view of the published log for verification.
func InspectLog(dir string, filesystem FS) (Report, []raftpb.Entry, error) {
	s, report, err := inspect(dir, filesystem)
	if err != nil {
		return report, nil, err
	}
	entries, err := s.Entries(1, report.LastIndex+1, math.MaxUint64)
	return report, entries, err
}

func inspect(dir string, filesystem FS) (*Store, Report, error) {
	s := newStore(dir, filesystem)
	m, files, err := s.loadManifest()
	if err != nil {
		return nil, Report{}, err
	}
	report, err := s.recover(m, files, false)
	return s, report, err
}

func newStore(dir string, filesystem FS) *Store {
	if filesystem == nil {
		filesystem = OSFS{}
	}
	return &Store{fs: filesystem, dir: filepath.Clean(dir)}
}

func (s *Store) path(name string) string {
	return filepath.Join(s.dir, name)
}

func (s *Store) loadManifest() (manifest, []fs.DirEntry, error) {
	f, err := s.fs.OpenFile(s.dir, os.O_RDONLY, 0)
	if err != nil {
		return manifest{}, nil, fmt.Errorf("open storage directory: %w", err)
	}
	// At most two generations can coexist after an interrupted publication.
	files, readErr := f.ReadDir(2*limits.Segments + 3)
	err = errors.Join(f.Close(), readErrExceptEOF(readErr))
	if err != nil {
		return manifest{}, nil, fmt.Errorf("read storage directory: %w", err)
	}
	if len(files) == 2*limits.Segments+3 {
		return manifest{}, nil, fmt.Errorf("%w: directory entry count", ErrLimit)
	}
	if files == nil {
		files = []fs.DirEntry{}
	}
	data, err := s.readFile(manifestName, maxManifestBytes)
	if err != nil {
		return manifest{}, files, err
	}
	m, err := decodeManifest(data)
	return m, files, err
}

func readErrExceptEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (s *Store) readFile(name string, maxBytes int) ([]byte, error) {
	f, err := s.fs.OpenFile(s.path(name), os.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", name, err)
	}
	if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > int64(maxBytes) {
		return nil, fmt.Errorf("%w: invalid %s size or file type", ErrCorrupt, name)
	}
	data := make([]byte, int(info.Size()))
	if len(data) != 0 {
		if _, err := f.ReadAt(data, 0); err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
	}
	return data, nil
}

func (s *Store) HardState() raftpb.HardState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m.hard
}

func (s *Store) FirstIndex() (uint64, error) {
	return 1, nil
}

func (s *Store) LastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m.last(), nil
}

func (s *Store) Term(index uint64) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.failed != nil {
		return 0, s.failed
	}
	if index == 0 {
		return 0, nil
	}
	if index > s.m.last() {
		return 0, ErrRange
	}
	return s.locations[index-1].term, nil
}

func (s *Store) Entries(lo, hi, maxBytes uint64) ([]raftpb.Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.failed != nil {
		return nil, s.failed
	}
	if lo == 0 || lo > hi || hi > s.m.last()+1 {
		return nil, ErrRange
	}
	entries := make([]raftpb.Entry, 0, min(hi-lo, 32))
	var total uint64
	for i := lo; i < hi; i++ {
		e, err := s.readEntry(i)
		if err != nil {
			return nil, err
		}
		total += uint64(e.Size())
		if len(entries) != 0 && total > maxBytes {
			break
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func (s *Store) readEntry(index uint64) (raftpb.Entry, error) {
	loc := s.locations[index-1]
	name := s.m.segments[loc.segment].name()
	f, err := s.fs.OpenFile(s.path(name), os.O_RDONLY, 0)
	if err != nil {
		return raftpb.Entry{}, fmt.Errorf("open entry %d: %w", index, err)
	}
	buf := make([]byte, loc.size)
	_, readErr := f.ReadAt(buf, int64(loc.offset))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return raftpb.Entry{}, fmt.Errorf("read entry %d: %w", index, err)
	}
	e, size, err := decodeRecord(buf)
	if err != nil {
		return e, err
	}
	if size != loc.size || e.Index != index || e.Term != loc.term {
		return e, fmt.Errorf("%w: entry %d differs from the recovered index", ErrCorrupt, index)
	}
	return e, nil
}

func (s *Store) syncDirectory(path string) error {
	f, err := s.fs.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("open directory for synchronization: %w", err)
	}
	if err := errors.Join(s.sync(f), f.Close()); err != nil {
		return fmt.Errorf("synchronize directory %s: %w", path, err)
	}
	return nil
}

func (s *Store) writeNew(name string, data []byte) error {
	f, err := s.fs.OpenFile(s.path(name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("create %s: %w", name, err)
	}
	n, writeErr := f.Write(data)
	if n != len(data) && writeErr == nil {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = s.sync(f)
	}
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return fmt.Errorf("write or synchronize %s: %w", name, err)
	}
	return nil
}

func (s *Store) removeStage() error {
	if err := s.fs.Remove(s.path(stageName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove staged manifest: %w", err)
	}
	return nil
}

func (s *Store) publish(m manifest) error {
	if err := s.writeNew(stageName, m.encode()); err != nil {
		return err
	}
	if err := s.fs.Rename(s.path(stageName), s.path(manifestName)); err != nil {
		return fmt.Errorf("publish manifest: %w", err)
	}
	return s.syncDirectory(s.dir)
}

func (s *Store) removeFiles(names []string) error {
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	for _, name := range names {
		if err := s.fs.Remove(s.path(name)); err != nil {
			return fmt.Errorf("remove obsolete file %s: %w", name, err)
		}
	}
	return s.syncDirectory(s.dir)
}

type Usage struct {
	Bytes, Segments int
	Entries         uint64
}

func (s *Store) Usage() Usage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u := Usage{Segments: len(s.m.segments), Entries: s.m.last()}
	for _, segment := range s.m.segments {
		u.Bytes += segment.size
	}
	return u
}

func (s *Store) sync(f File) error {
	if s.observeSync == nil {
		return f.Sync()
	}
	start := time.Now()
	err := f.Sync()
	s.observeSync(time.Since(start))
	return err
}
