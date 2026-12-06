package storage

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

func (s *Store) recover(m manifest, files []fs.DirEntry, trimTail bool) (Report, error) {
	report := Report{
		ClusterID: m.identity.ClusterID, NodeID: m.identity.NodeID, Segments: len(m.segments),
		LastIndex: m.last(), Commit: m.hard.Commit, Term: m.hard.Term, Vote: m.hard.Vote,
	}
	referenced := make(map[string]bool, len(m.segments))
	for _, seg := range m.segments {
		referenced[seg.name()] = true
	}
	var debris []string
	for _, file := range files {
		name := file.Name()
		if name == manifestName || referenced[name] {
			continue
		}
		var orphan segment
		_, parseErr := fmt.Sscanf(name, "seg-%d-%d.lm", &orphan.generation, &orphan.first)
		if !file.Type().IsRegular() || name != stageName && (parseErr != nil || name != orphan.name()) {
			return report, fmt.Errorf("%w: unexpected storage file %q", ErrCorrupt, name)
		}
		debris = append(debris, name)
	}

	s.m = m
	s.locations = make([]location, 0, m.last())
	var lastTerm uint64
	for i, seg := range m.segments {
		data, err := s.readFile(seg.name(), m.segmentBytes)
		if err != nil {
			return report, fmt.Errorf("%w: segment %s: %w", ErrCorrupt, seg.name(), err)
		}
		if len(data) < seg.size || len(data) != seg.size && i != len(m.segments)-1 {
			return report, fmt.Errorf("%w: segment %s extent differs from manifest", ErrCorrupt, seg.name())
		}
		pos := 0
		for index := seg.first; index <= seg.last; index++ {
			e, size, err := decodeRecord(data[pos:seg.size])
			if err != nil {
				return report, fmt.Errorf("%w: published entry %d in %s: %w", ErrCorrupt, index, seg.name(), err)
			}
			if e.Index != index || e.Term < lastTerm || index == m.hard.Commit && e.Term > m.hard.Term {
				return report, fmt.Errorf("%w: invalid index or term at entry %d", ErrCorrupt, index)
			}
			s.locations = append(s.locations, location{segment: i, offset: pos, size: size, term: e.Term})
			pos += size
			lastTerm = e.Term
		}
		if pos != seg.size {
			return report, fmt.Errorf("%w: extra bytes in published extent of %s", ErrCorrupt, seg.name())
		}
		if tail := data[pos:]; len(tail) > 0 {
			if err := validateTail(tail, seg.last+1, lastTerm, m.segmentBytes-pos); err != nil {
				return report, fmt.Errorf("%w: active segment %s tail: %w", ErrCorrupt, seg.name(), err)
			}
			report.IncompleteTailBytes = len(tail)
			if trimTail {
				if err := s.truncateTail(seg); err != nil {
					return report, err
				}
			}
		}
	}
	if trimTail {
		// A process crash can leave an atomic rename visible but not durable.
		// Seal the recovered namespace before deleting either generation.
		if err := s.syncDirectory(s.dir); err != nil {
			return report, err
		}
		if err := s.removeFiles(debris); err != nil {
			return report, err
		}
	}
	return report, nil
}

func validateTail(data []byte, expected, minTerm uint64, remaining int) error {
	_, _, err := decodeRecord(data)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		if err == nil {
			return errors.New("complete record outside the published extent")
		}
		return err
	}
	// Only a prefix of one record at the immediate next index qualifies.
	if remaining < recordHeader ||
		len(data) >= 8 && !validType(raftpb.EntryType(order.Uint16(data[6:]))) ||
		len(data) >= 12 && (uint64(order.Uint32(data[8:])) > uint64(min(remaining-recordHeader, limits.PayloadBytes))) ||
		len(data) >= 24 && order.Uint64(data[16:]) != expected ||
		len(data) >= 32 && order.Uint64(data[24:]) < minTerm {
		return errors.New("invalid incomplete record prefix")
	}
	return nil
}

func (s *Store) truncateTail(seg segment) error {
	f, err := s.fs.OpenFile(s.path(seg.name()), os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open active segment for tail truncation: %w", err)
	}
	err = f.Truncate(int64(seg.size))
	if err == nil {
		err = s.sync(f)
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("truncate or synchronize active segment: %w", err)
	}
	return nil
}
