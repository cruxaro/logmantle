package consensus

import (
	"fmt"
	"math"

	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// raftStorage is the published, bounded in-memory view of the authoritative
// log. RawNode never needs to perform fallible disk I/O during a state step.
type raftStorage struct {
	*raft.MemoryStorage
	bootstrapped      bool
	snapshotRequested bool
}

var _ raft.Storage = (*raftStorage)(nil)

func (s *raftStorage) InitialState() (raftpb.HardState, raftpb.ConfState, error) {
	hard, conf, err := s.MemoryStorage.InitialState()
	if s.bootstrapped {
		conf.Voters = []uint64{1, 2, 3}
	}
	return hard, conf, err
}

func (s *raftStorage) Snapshot() (raftpb.Snapshot, error) {
	s.snapshotRequested = true
	return raftpb.Snapshot{}, raft.ErrSnapshotTemporarilyUnavailable
}

func loadView(disk *storage.Store, clusterID string) (*raftStorage, []raftpb.Entry, error) {
	view := &raftStorage{MemoryStorage: raft.NewMemoryStorage()}
	last, err := disk.LastIndex()
	if err != nil {
		return nil, nil, err
	}
	hard := disk.HardState()
	if last == 0 {
		if !raft.IsEmptyHardState(hard) {
			return nil, nil, fmt.Errorf("empty log has nonempty HardState")
		}
		return view, nil, nil
	}
	if hard.Commit < 3 || hard.Commit > last || hard.Term == math.MaxUint64 {
		return nil, nil, fmt.Errorf("invalid committed bootstrap boundary or term")
	}
	entries, err := disk.Entries(1, last+1, math.MaxUint64)
	if err != nil {
		return nil, nil, err
	}
	if entries[len(entries)-1].Term > hard.Term {
		return nil, nil, fmt.Errorf("log term exceeds HardState term")
	}
	for _, e := range entries {
		if err := validateEntry(e, clusterID); err != nil {
			return nil, nil, fmt.Errorf("validate persisted index %d: %w", e.Index, err)
		}
	}
	if err := view.publish(entries, hard); err != nil {
		return nil, nil, err
	}
	view.bootstrapped = true
	return view, entries[:hard.Commit], nil
}

func (s *raftStorage) publish(entries []raftpb.Entry, state raftpb.HardState) error {
	if err := s.Append(entries); err != nil {
		return fmt.Errorf("publish entries to Raft: %w", err)
	}
	if !raft.IsEmptyHardState(state) {
		if err := s.SetHardState(state); err != nil {
			return fmt.Errorf("publish HardState to Raft: %w", err)
		}
	}
	return nil
}
