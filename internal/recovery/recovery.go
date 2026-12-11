// Package recovery migrates a quiescent three-voter log to a new cluster.
// All parents are trusted local directories. No network snapshot is accepted.
package recovery

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

type Report struct {
	Source    string `json:"source_cluster"`
	Target    string `json:"target_cluster,omitempty"`
	Commit    uint64 `json:"commit"`
	HighWater uint64 `json:"high_water"`
	SHA256    string `json:"sha256"`
}

func sameLog(a, b []raftpb.Entry) bool {
	return slices.EqualFunc(a, b, func(x, y raftpb.Entry) bool {
		return x.Index == y.Index && x.Term == y.Term && x.Type == y.Type && bytes.Equal(x.Data, y.Data)
	})
}

func destination(path string) (string, error) {
	if path == "" || filepath.Clean(path) != path {
		return "", errors.New("use a clean destination path")
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return "", os.ErrExist
		}
		return "", err
	}
	parent := filepath.Dir(path)
	for _, name := range []string{"manifest.lm", "manifest.tmp"} {
		if _, err := os.Lstat(filepath.Join(parent, name)); !errors.Is(err, os.ErrNotExist) {
			return "", errors.New("destination must be outside voter storage in an accessible directory")
		}
	}
	return parent, nil
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func finish(stage, path string) error {
	if err := publish(stage, path); err != nil {
		return fmt.Errorf("exclusive publication failed, retained %q: %w", stage, err)
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("destination %q visible, publication durability unknown: %w", path, err)
	}
	return nil
}

func Backup(path string, dirs []string) (Report, error) {
	var zero Report
	if len(dirs) != 3 {
		return zero, errors.New("need all three stopped voters")
	}
	parent, err := destination(path)
	if err != nil {
		return zero, err
	}
	// Lock all three before the first read. Refuse even an uncommitted
	// suffix so a backup never silently chooses between possible histories.
	for _, dir := range dirs {
		f, err := nodehost.LockDirectory(dir)
		if err != nil {
			return zero, err
		}
		defer f.Close()
	}
	var source string
	var entries []raftpb.Entry
	var seen [4]bool
	for i, dir := range dirs {
		r, log, err := storage.InspectLog(dir, nil)
		if err != nil {
			return zero, fmt.Errorf("inspect source %d: %w", i+1, err)
		}
		if r.NodeID < 1 || r.NodeID > 3 || seen[r.NodeID] || r.IncompleteTailBytes != 0 || r.Commit < 3 || r.Commit != r.LastIndex || r.Commit != uint64(len(log)) || log[len(log)-1].Term > r.Term {
			return zero, errors.New("require three distinct, fully committed, intact voter logs")
		}
		seen[r.NodeID] = true
		if i == 0 {
			source, entries = r.ClusterID, log
		} else if source != r.ClusterID || !sameLog(entries, log) {
			return zero, errors.New("source cluster or committed logs disagree")
		}
	}
	data, err := storage.EncodeImage(source, entries)
	if err != nil {
		return zero, err
	}
	report, _, err := validate(data)
	if err != nil {
		return zero, err
	}
	tmp, err := os.CreateTemp(parent, ".logmantle-image-*")
	if err != nil {
		return zero, err
	}
	if _, err = tmp.Write(data); err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return zero, fmt.Errorf("incomplete staging file %q: %w", tmp.Name(), err)
	}
	readback, err := Verify(tmp.Name())
	if err != nil {
		return zero, fmt.Errorf("unverified staging file %q: %w", tmp.Name(), err)
	}
	if readback != report {
		return zero, fmt.Errorf("snapshot readback mismatch in %q", tmp.Name())
	}
	return report, finish(tmp.Name(), path)
}

func validate(data []byte) (Report, []raftpb.Entry, error) {
	source, entries, err := storage.DecodeImage(data)
	if err != nil {
		return Report{}, nil, err
	}
	high, err := consensus.ValidateSnapshot(source, entries)
	if err != nil {
		return Report{}, nil, err
	}
	return Report{Source: source, Commit: uint64(len(entries)), HighWater: high, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}, entries, nil
}

func read(path string) (Report, []raftpb.Entry, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return Report{}, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return Report{}, nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > int64(storage.MaxImageBytes) {
		return Report{}, nil, errors.New("expected bounded regular snapshot file")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(storage.MaxImageBytes)+1))
	if err != nil {
		return Report{}, nil, err
	}
	return validate(data)
}

func Verify(path string) (Report, error) {
	report, _, err := read(path)
	return report, err
}

// Restore verifies the pinned image in memory once. Never reread an unchecked
// path to supply the data used for creating the new group.
func Restore(path, root, target, digest string) (Report, error) {
	return restore(path, root, target, digest, storage.OSFS{})
}

func restore(path, root, target, digest string, fs storage.FS) (Report, error) {
	var zero Report
	r, entries, err := read(path)
	if err != nil {
		return zero, err
	}
	if digest != r.SHA256 {
		return zero, errors.New("expected original backup SHA-256")
	}
	if err = consensus.Reidentify(entries, r.Source, target); err != nil {
		return zero, err
	}
	if _, err = storage.EncodeImage(target, entries); err != nil {
		return zero, err
	}
	parent, err := destination(root)
	if err != nil {
		return zero, err
	}
	stage, err := os.MkdirTemp(parent, ".logmantle-restore-*")
	if err != nil {
		return zero, err
	}
	if err = install(stage, target, entries, fs); err != nil {
		return zero, fmt.Errorf("incomplete staging directory %s: %w", stage, err)
	}
	r.Target = target
	return r, finish(stage, root)
}

func install(stage, target string, entries []raftpb.Entry, fs storage.FS) error {
	last := entries[len(entries)-1]
	hard := raftpb.HardState{Term: last.Term, Commit: last.Index}
	for id := uint64(1); id <= 3; id++ {
		dir := filepath.Join(stage, fmt.Sprintf("node-%d", id))
		disk, err := storage.Open(dir, storage.Options{Identity: config.Config{ClusterID: target, NodeID: id}, FS: fs})
		if err != nil {
			return err
		}
		if err = disk.Save(entries, hard); err != nil {
			return err
		}
		report, log, err := storage.InspectLog(dir, fs)
		if err != nil {
			return err
		}
		if report.ClusterID != target || report.NodeID != id || report.Commit != last.Index || report.Term != last.Term || report.Vote != 0 || report.IncompleteTailBytes != 0 || !sameLog(entries, log) {
			return errors.New("restored voter verification failed")
		}
		if _, err = consensus.ValidateSnapshot(target, log); err != nil {
			return err
		}
	}
	return syncDir(stage)
}
