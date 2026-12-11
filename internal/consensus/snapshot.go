package consensus

import (
	"bytes"
	"errors"
	"fmt"
	"math"

	"github.com/orivstelq/logmantle/internal/config"
	"go.etcd.io/raft/v3/raftpb"
)

// ValidateSnapshot replays all committed commands, including duplicates and
// rejected requests. Only the original three membership entries are legal.
func ValidateSnapshot(cluster string, entries []raftpb.Entry) (uint64, error) {
	if !config.ValidClusterID(cluster) || len(entries) < 3 {
		return 0, errors.New("snapshot missing valid bootstrap")
	}
	var state streamState
	var term uint64
	for i, e := range entries {
		if e.Index != uint64(i+1) || e.Term < term || e.Term >= math.MaxUint64-2 {
			return 0, fmt.Errorf("invalid snapshot index or term at %d", i+1)
		}
		term = e.Term
		if i < 3 {
			change, err := bootstrapChange(e, cluster)
			if err != nil {
				return 0, err
			}
			data, err := change.Marshal()
			if err != nil || !bytes.Equal(data, e.Data) {
				return 0, errors.New("noncanonical bootstrap")
			}
			continue
		}
		if e.Type != raftpb.EntryNormal {
			return 0, errors.New("membership changes unsupported")
		}
		if _, _, _, err := state.applyData(e); err != nil {
			return 0, fmt.Errorf("replay snapshot index %d: %w", e.Index, err)
		}
	}
	return uint64(len(state.events)), nil
}

// Reidentify changes only the static bootstrap of a validated offline image.
func Reidentify(entries []raftpb.Entry, source, target string) error {
	if !config.ValidClusterID(target) || source == target || len(entries) < 3 {
		return errors.New("restore requires a valid new cluster ID")
	}
	for i := range 3 {
		change, err := bootstrapChange(entries[i], source)
		if err != nil {
			return err
		}
		change.Context = []byte(target)
		entries[i].Data, err = change.Marshal()
		if err != nil {
			return err
		}
	}
	return nil
}
