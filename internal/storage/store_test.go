package storage

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

var identity = config.Config{ClusterID: "test", NodeID: 1}

func entry(index, term uint64, payload string) raftpb.Entry {
	return raftpb.Entry{Index: index, Term: term, Data: []byte(payload)}
}

func openTest(t *testing.T, opts Options) (*Store, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "node")
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func readTest(t *testing.T, s *Store, lo, hi uint64) []raftpb.Entry {
	t.Helper()
	out, err := s.Entries(lo, hi, math.MaxUint64)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestStoreRotationRestartAndHardState(t *testing.T) {
	opts := Options{Identity: identity, SegmentBytes: 72}
	s, dir := openTest(t, opts)
	if first, _ := s.FirstIndex(); first != 1 {
		t.Fatalf("first index %d", first)
	}
	if last, _ := s.LastIndex(); last != 0 {
		t.Fatalf("initial last index %d", last)
	}
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	entries := []raftpb.Entry{entry(1, 1, "one"), entry(2, 1, "two"), entry(3, 2, "three"), entry(4, 2, "four"), entry(5, 2, "five")}
	entries[3].Type = raftpb.EntryConfChange
	hard := raftpb.HardState{Term: 2, Vote: 1, Commit: 4}
	if err := s.Save(entries, hard); err != nil {
		t.Fatal(err)
	}
	r, err := Inspect(dir, nil)
	if err != nil || r.Segments != 3 || r.LastIndex != 5 || r.Commit != 4 {
		t.Fatalf("inspect = %+v, %v", r, err)
	}
	for range 2 {
		s, err = Open(dir, opts)
		if err != nil || s.HardState() != hard {
			t.Fatalf("reopen = %v, %v", s, err)
		}
		got := readTest(t, s, 1, 6)
		for i, e := range got {
			if e.Index != entries[i].Index || e.Term != entries[i].Term || e.Type != entries[i].Type || !bytes.Equal(e.Data, entries[i].Data) {
				t.Fatalf("entry %d = %+v", i+1, e)
			}
		}
	}
	if got, err := s.Entries(2, 5, 0); err != nil || len(got) != 1 || got[0].Index != 2 {
		t.Fatalf("limited range = %v, %v", got, err)
	}
	if term, err := s.Term(3); term != 2 || err != nil {
		t.Fatalf("term = %d, %v", term, err)
	}
	for _, r := range [][2]uint64{{0, 1}, {4, 3}, {5, 7}} {
		if _, err := s.Entries(r[0], r[1], 100); !errors.Is(err, ErrRange) {
			t.Fatalf("invalid range %v: %v", r, err)
		}
	}
	if _, err := Open(dir, Options{Identity: config.Config{ClusterID: identity.ClusterID, NodeID: 2}}); err == nil {
		t.Fatal("accepted a different node identity")
	}
}

func TestStoreSuffixReplacement(t *testing.T) {
	s, dir := openTest(t, Options{Identity: identity, SegmentBytes: 72})
	hard := raftpb.HardState{Term: 1, Vote: 2, Commit: 1}
	if err := s.Save([]raftpb.Entry{entry(1, 1, "keep"), entry(2, 1, "old"), entry(3, 1, "drop")}, hard); err != nil {
		t.Fatal(err)
	}
	if err := s.Save([]raftpb.Entry{entry(1, 2, "overwrite")}, raftpb.HardState{}); !errors.Is(err, ErrCommitted) {
		t.Fatalf("committed overwrite: %v", err)
	}
	if err := s.Save([]raftpb.Entry{entry(1, 1, "keep"), entry(2, 2, "new")}, raftpb.HardState{Term: 2, Vote: 1, Commit: 2}); err != nil {
		t.Fatal(err)
	}
	s, err := Open(dir, Options{Identity: identity})
	if err != nil {
		t.Fatal(err)
	}
	got := readTest(t, s, 1, 3)
	if string(got[0].Data) != "keep" || string(got[1].Data) != "new" {
		t.Fatalf("incorrect replaced entries: %v", got)
	}
	if last, _ := s.LastIndex(); last != 2 {
		t.Fatalf("old suffix remains at %d", last)
	}
	if err := s.Save(nil, raftpb.HardState{Term: 2, Vote: 1, Commit: 3}); err == nil {
		t.Fatal("commit beyond log accepted")
	}
	if err := s.Save(nil, raftpb.HardState{Term: 2, Vote: 3, Commit: 2}); err == nil {
		t.Fatal("second same-term vote accepted")
	}
}

func TestStoreBounds(t *testing.T) {
	s, _ := openTest(t, Options{Identity: identity, SegmentBytes: limits.PayloadBytes + recordHeader})
	full := bytes.Repeat([]byte{42}, limits.PayloadBytes)
	if err := s.Save([]raftpb.Entry{{Index: 1, Term: 1, Data: full}}, raftpb.HardState{}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readTest(t, s, 1, 2)[0].Data, full) {
		t.Fatal("boundary record changed")
	}
	oversized := raftpb.Entry{Index: 2, Term: 1, Data: append(full, 1)}
	if err := s.Save([]raftpb.Entry{oversized}, raftpb.HardState{}); !errors.Is(err, ErrLimit) {
		t.Fatalf("oversized entry: %v", err)
	}
	batch := make([]raftpb.Entry, limits.Segments)
	for i := range batch {
		batch[i] = raftpb.Entry{Index: uint64(i + 2), Term: 1, Data: full}
	}
	if err := s.Save(batch, raftpb.HardState{}); !errors.Is(err, ErrLimit) {
		t.Fatalf("oversized batch: %v", err)
	}
	if last, _ := s.LastIndex(); last != 1 {
		t.Fatalf("oversized append changed last index: %d", last)
	}
}

func TestRecoveryRejectsCorruption(t *testing.T) {
	for _, name := range []string{"magic", "version", "length", "checksum", "missing", "reordered", "short sealed", "short published active", "commit beyond log", "manifest checksum", "complete active tail"} {
		t.Run(name, func(t *testing.T) {
			s, dir := openTest(t, Options{Identity: identity, SegmentBytes: 96})
			if err := s.Save([]raftpb.Entry{entry(1, 1, "first"), entry(2, 1, "second"), entry(3, 1, "third")}, raftpb.HardState{Term: 1, Commit: 2}); err != nil {
				t.Fatal(err)
			}
			first := s.m.segments[0].name()
			last := s.m.segments[1].name()
			p := filepath.Join(dir, first)
			data, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			switch name {
			case "magic":
				data[0] = 'X'
			case "version":
				data[5]++
			case "length":
				order.PutUint32(data[8:], limits.PayloadBytes+1)
			case "checksum":
				data[recordHeader] ^= 1
			case "missing":
				if err := os.Remove(p); err != nil {
					t.Fatal(err)
				}
				data = nil
			case "reordered":
				data, err = os.ReadFile(filepath.Join(dir, last))
			case "short sealed":
				data = data[:len(data)-1]
			case "short published active":
				p = filepath.Join(dir, last)
				data, err = os.ReadFile(p)
				data = data[:len(data)-1]
			case "commit beyond log", "manifest checksum":
				p = filepath.Join(dir, manifestName)
				data, err = os.ReadFile(p)
				if name == "commit beyond log" {
					order.PutUint64(data[48:], 4)
					order.PutUint32(data[len(data)-4:], crc32.Checksum(data[:len(data)-4], castagnoli))
				} else {
					data[9] ^= 1
				}
			case "complete active tail":
				p = filepath.Join(dir, last)
				data, err = os.ReadFile(p)
				data = append(data, encodeRecord(entry(4, 1, "complete"))...)
			}
			if err != nil {
				t.Fatal(err)
			}
			if data != nil {
				if err := os.WriteFile(p, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := Inspect(dir, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("inspect: %v", err)
			}
			if _, err := Open(dir, Options{Identity: identity}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("open: %v", err)
			}
			if data != nil {
				got, err := os.ReadFile(p)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("failed recovery modified %s: %v", p, err)
				}
			}
		})
	}
}

func TestRecoveryTrimsOnlyIncompleteUnpublishedTail(t *testing.T) {
	for _, partial := range []int{4, 24, recordHeader + 2} {
		t.Run(fmt.Sprint(partial), func(t *testing.T) {
			s, dir := openTest(t, Options{Identity: identity})
			if err := s.Save([]raftpb.Entry{entry(1, 1, "first")}, raftpb.HardState{Term: 1, Commit: 1}); err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(dir, s.m.segments[0].name())
			f, err := os.OpenFile(file, os.O_APPEND|os.O_WRONLY, 0600)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(encodeRecord(entry(2, 1, "second"))[:partial]); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			report, err := Inspect(dir, nil)
			if err != nil || report.IncompleteTailBytes != partial {
				t.Fatalf("inspect = %+v, %v", report, err)
			}
			before, err := os.Stat(file)
			if err != nil || before.Size() != int64(s.m.segments[0].size+partial) {
				t.Fatalf("inspection modified active file: %v, %v", before, err)
			}
			for range 2 {
				s, err := Open(dir, Options{Identity: identity})
				if err != nil || string(readTest(t, s, 1, 2)[0].Data) != "first" {
					t.Fatalf("restart: %v", err)
				}
				r, err := Inspect(dir, nil)
				if err != nil || r.IncompleteTailBytes != 0 || r.Commit != 1 {
					t.Fatalf("after recovery: %+v, %v", r, err)
				}
			}
		})
	}
}

func TestStoreConcurrentAccess(t *testing.T) {
	s, _ := openTest(t, Options{Identity: identity})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for range 20 {
				n, _ := s.LastIndex()
				if entries, err := s.Entries(1, n+1, math.MaxUint64); err != nil || len(entries) != int(n) {
					t.Errorf("concurrent read at %d returned %d entries: %v", n, len(entries), err)
				}
			}
		})
	}
	for i := uint64(1); i <= 20; i++ {
		if err := s.Save([]raftpb.Entry{entry(i, 1, "data")}, raftpb.HardState{Term: 1, Commit: i}); err != nil {
			t.Fatal(err)
		}
	}
	readers.Wait()
}

func FuzzDecodeRecord(f *testing.F) {
	f.Add(encodeRecord(entry(1, 1, "event")))
	f.Add(recordMagic)
	f.Add([]byte("invalid"))
	f.Fuzz(func(t *testing.T, data []byte) {
		e, consumed, err := decodeRecord(data)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("unexpected decoder error: %v", err)
			}
			return
		}
		if consumed <= 0 || consumed > len(data) || len(e.Data) > limits.PayloadBytes || !bytes.Equal(encodeRecord(e), data[:consumed]) {
			t.Fatalf("record failed canonical round trip")
		}
	})
}
