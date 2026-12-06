package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

type segmentWrite struct {
	ref  segment
	data []byte
}

// Save replaces the suffix beginning at entries[0].Index and optionally
// publishes a new HardState. A zero HardState leaves the existing value intact.
func (s *Store) Save(entries []raftpb.Entry, hard raftpb.HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if len(entries) > limits.Entries {
		return ErrLimit
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[0].Index+uint64(i) {
			return errors.New("Raft entries are not consecutive")
		}
	}
	if len(entries) != 0 {
		if entries[0].Index == 0 || entries[0].Index > s.m.last()+1 {
			return ErrRange
		}
		for len(entries) != 0 && entries[0].Index <= s.m.hard.Commit {
			prior, err := s.readEntry(entries[0].Index)
			if err != nil {
				return s.fail(err)
			}
			e := entries[0]
			if e.Term != prior.Term || e.Type != prior.Type || !bytes.Equal(e.Data, prior.Data) {
				return ErrCommitted
			}
			entries = entries[1:]
		}
	}

	if hard == (raftpb.HardState{}) {
		hard = s.m.hard
	}
	last := s.m.last()
	if len(entries) != 0 {
		last = entries[len(entries)-1].Index
	}
	if last > limits.Entries || s.m.generation >= math.MaxUint64-1 {
		return ErrLimit
	}
	if err := s.validateState(entries, hard, last); err != nil {
		return err
	}
	if len(entries) == 0 && hard == s.m.hard {
		return nil
	}

	next := s.m
	next.generation++
	next.hard = hard
	var writes []segmentWrite
	var refs []location
	keep := len(s.m.segments)
	prefix := len(s.locations)
	if len(entries) != 0 {
		var err error
		keep, prefix, writes, refs, err = s.plan(entries, next.generation)
		if err != nil {
			if errors.Is(err, ErrLimit) {
				return err
			}
			return s.fail(err)
		}
		next.segments = slices.Clone(s.m.segments[:keep])
		for _, w := range writes {
			next.segments = append(next.segments, w.ref)
		}
	}

	for _, w := range writes {
		if err := s.writeNew(w.ref.name(), w.data); err != nil {
			return s.fail(err)
		}
	}
	if len(writes) != 0 {
		if err := s.syncDirectory(s.dir); err != nil {
			return s.fail(err)
		}
	}
	if err := s.publish(next); err != nil {
		return s.fail(err)
	}

	obsolete := make([]string, 0, len(s.m.segments)-keep)
	for _, old := range s.m.segments[keep:] {
		obsolete = append(obsolete, old.name())
	}
	s.m = next
	s.locations = append(s.locations[:prefix], refs...)
	if err := s.removeFiles(obsolete); err != nil {
		return s.fail(err)
	}
	return nil
}

func (s *Store) validateState(entries []raftpb.Entry, hard raftpb.HardState, last uint64) error {
	prior := s.m.hard
	if hard.Commit < prior.Commit || hard.Commit > last || hard.Term < prior.Term || hard.Vote > 3 ||
		hard.Term == prior.Term && prior.Vote != 0 && hard.Vote != prior.Vote ||
		hard.Term == 0 && (hard.Vote != 0 || hard.Commit != 0) {
		return errors.New("invalid HardState transition")
	}

	offset := s.m.last() + 1
	if len(entries) != 0 {
		offset = entries[0].Index
	}
	var term uint64
	if offset > 1 {
		term = s.locations[offset-2].term
	}
	for _, e := range entries {
		if len(e.Data) > limits.PayloadBytes || recordHeader+len(e.Data) > s.m.segmentBytes {
			return ErrLimit
		}
		if e.Term == 0 || e.Term < term || !validType(e.Type) {
			return fmt.Errorf("invalid term or type at entry %d", e.Index)
		}
		term = e.Term
	}
	if hard.Commit != 0 {
		var commitTerm uint64
		if hard.Commit < offset {
			commitTerm = s.locations[hard.Commit-1].term
		} else {
			commitTerm = entries[hard.Commit-offset].Term
		}
		if commitTerm > hard.Term {
			return errors.New("HardState term precedes the committed entry term")
		}
	}
	return nil
}

func (s *Store) plan(entries []raftpb.Entry, generation uint64) (int, int, []segmentWrite, []location, error) {
	prefix := int(entries[0].Index - 1)
	keep := len(s.m.segments)
	var carry int
	if prefix < len(s.locations) {
		loc := s.locations[prefix]
		keep = loc.segment
		carry = loc.offset
	} else if keep != 0 {
		old := s.m.segments[keep-1]
		if old.size+recordHeader+len(entries[0].Data) <= s.m.segmentBytes {
			keep--
			carry = old.size
		}
	}

	total := carry
	for _, seg := range s.m.segments[:keep] {
		total += seg.size
	}
	segments, size := keep, carry
	if carry > 0 {
		segments++
	}
	for _, e := range entries {
		frameSize := recordHeader + len(e.Data)
		if size == 0 || size+frameSize > s.m.segmentBytes {
			segments++
			size = 0
		}
		size += frameSize
		total += frameSize
	}
	if segments > limits.Segments || total > limits.StorageBytes {
		return 0, 0, nil, nil, ErrLimit
	}

	writes := make([]segmentWrite, 0, segments-keep)
	refs := make([]location, 0, len(entries))
	if carry != 0 {
		old := s.m.segments[keep]
		data, err := s.readFile(old.name(), s.m.segmentBytes)
		if err != nil {
			return 0, 0, nil, nil, err
		}
		if len(data) != old.size {
			return 0, 0, nil, nil, fmt.Errorf("%w: %s changed after open", ErrCorrupt, old.name())
		}
		if err := s.validateCarry(old, data[:carry]); err != nil {
			return 0, 0, nil, nil, err
		}
		writes = append(writes, segmentWrite{
			ref:  segment{first: old.first, last: uint64(prefix), generation: generation, size: carry},
			data: data[:carry:carry],
		})
	}
	for _, e := range entries {
		frameSize := recordHeader + len(e.Data)
		if len(writes) == 0 || len(writes[len(writes)-1].data)+frameSize > s.m.segmentBytes {
			writes = append(writes, segmentWrite{ref: segment{first: e.Index, generation: generation}})
		}
		w := &writes[len(writes)-1]
		refs = append(refs, location{segment: keep + len(writes) - 1, offset: len(w.data), size: frameSize, term: e.Term})
		w.data = append(w.data, encodeRecord(e)...)
		w.ref.last, w.ref.size = e.Index, len(w.data)
	}
	return keep, prefix, writes, refs, nil
}

func (s *Store) validateCarry(seg segment, data []byte) error {
	for i := seg.first; len(data) != 0; i++ {
		entry, size, err := decodeRecord(data)
		if err != nil {
			return fmt.Errorf("%w: validate copied entry %d: %w", ErrCorrupt, i, err)
		}
		loc := s.locations[i-1]
		if entry.Index != i || entry.Term != loc.term || size != loc.size {
			return fmt.Errorf("%w: copied entry %d differs from the recovered index", ErrCorrupt, i)
		}
		data = data[size:]
	}
	return nil
}

func (s *Store) fail(err error) error {
	s.failed = fmt.Errorf("%w: %w", ErrFailed, err)
	return s.failed
}
