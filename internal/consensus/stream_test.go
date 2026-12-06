package consensus

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func produceCommand(actor, producer string, sequence uint64, payload string) *wire.MutationV1 {
	return &wire.MutationV1{Voter: 1, Request: 1, Principal: actor, Operation: &wire.MutationV1_Append{
		Append: &wire.ProducerAppend{Producer: producer, Sequence: sequence, Payload: []byte(payload)},
	}}
}

func TestBaselineFixtureRecoveryAndCompatibleExtension(t *testing.T) {
	dir := t.TempDir()
	files, err := os.ReadDir("testdata/m3-node1")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".lm") {
			continue
		}
		contents, err := os.ReadFile(filepath.Join("testdata/m3-node1", f.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, f.Name()), contents, 0600); err != nil {
			t.Fatal(err)
		}
	}
	identity := config.Config{ClusterID: "legacy-fixture", NodeID: 1}
	options := Options{Identity: identity, RequireExisting: true, Transport: &testNetwork{}, Logger: quietLogger()}
	n, err := Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"baseline-first", "\x00\xffbaseline-binary"} {
		e, ok := n.AppliedEvent(uint64(i + 1))
		if !ok || e.Payload != want {
			t.Fatalf("legacy event %d: %+v %t", i+1, e, ok)
		}
	}
	n.Stop()
	store, err := storage.OpenExisting(dir, storage.Options{Identity: identity})
	if err != nil {
		t.Fatal(err)
	}
	last, _ := store.LastIndex()
	data, err := encodeMutation(produceCommand("operator", "p", 1, "new-format"))
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := encodeMutation(&wire.MutationV1{Voter: 1, Request: 2, Principal: "operator",
		Operation: &wire.MutationV1_Checkpoint{Checkpoint: &wire.CheckpointCommit{Group: "reader", Offset: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	entries := []raftpb.Entry{{Index: last + 1, Term: 2, Data: data}, {Index: last + 2, Term: 2, Data: checkpoint}}
	if err := store.Save(entries, raftpb.HardState{Term: 2, Vote: 1, Commit: last + 2}); err != nil {
		t.Fatal(err)
	}
	n, err = Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	newEvent, ok := n.AppliedEvent(3)
	if !ok || newEvent.Payload != "new-format" || n.stream.producers[streamKey{"operator", "p"}].offset != 3 ||
		n.stream.checkpoints[streamKey{"operator", "reader"}] != 3 {
		t.Fatalf("mixed format replay: %+v", newEvent)
	}
}

func TestStreamCapacityAndPagination(t *testing.T) {
	n := &Node{}
	for i := 1; i <= MaxProducers; i++ {
		key := fmt.Sprintf("p-%d", i)
		res := n.stream.apply(uint64(i), produceCommand("owner", key, 1, strings.Repeat("x", 80)))
		if res.Err != nil || res.Offset != uint64(i) {
			t.Fatalf("fill producer state at %d: %+v", i, res)
		}
	}
	if r := n.stream.apply(4000, produceCommand("owner", "new", 1, "extra")); !errors.Is(r.Err, ErrCapacity) {
		t.Fatalf("capacity: %+v", r)
	}
	if r := n.stream.apply(4001, produceCommand("owner", "p-1", 1, strings.Repeat("x", 80))); r.Err != nil || r.Offset != 1 || !r.Duplicate {
		t.Fatalf("retry at capacity: %+v", r)
	}
	n.stream.checkpoints = map[streamKey]uint64{}
	for i := 0; i < MaxCheckpoints; i++ {
		n.stream.checkpoints[streamKey{"owner", fmt.Sprintf("g-%d", i)}] = 1
	}
	if r := n.stream.apply(4002, &wire.MutationV1{Principal: "owner", Operation: &wire.MutationV1_Checkpoint{Checkpoint: &wire.CheckpointCommit{Group: "overflow", Offset: 1}}}); !errors.Is(r.Err, ErrCapacity) {
		t.Fatalf("checkpoint table capacity: %+v", r)
	}
	initial := n.fetchApplied(1, 1, MaxFetchBytes)
	size := proto.Size(initial.Page)
	if r := n.fetchApplied(1, 10, size-1); !errors.Is(r.Err, ErrPageBytes) {
		t.Fatalf("byte limit one below: %+v", r)
	}
	if r := n.fetchApplied(1, 10, size); r.Err != nil || r.Page.NextOffset != 2 || proto.Size(r.Page) != size {
		t.Fatalf("byte limit boundary: %+v", r)
	}
	if r := n.fetchApplied(MaxProducers+1, 10, MaxFetchBytes); r.Err != nil || len(r.Page.Events) != 0 || r.Page.NextOffset != MaxProducers+1 {
		t.Fatalf("tail: %+v", r)
	}
	if r := n.fetchApplied(MaxProducers+2, 10, MaxFetchBytes); !errors.Is(r.Err, ErrOffset) {
		t.Fatalf("out-of-range: %+v", r)
	}
}

func TestLogCapacityPreservesBookkeeping(t *testing.T) {
	c := newNetwork(t)
	end := uint64(limits.Entries - 128 - 1)
	batch := make([]raftpb.Entry, end-3)
	for i := range batch {
		batch[i] = raftpb.Entry{Index: uint64(i + 4), Term: 1}
	}
	for id := uint64(1); id <= 3; id++ {
		n := c.nodes[id]
		if err := n.disk.Save(batch, raftpb.HardState{Term: 1, Commit: end}); err != nil {
			t.Fatal(err)
		}
		n.Stop()
		c.disks[id].PowerLoss()
		c.restart(t, id)
	}
	c.elect(t, 1)
	n := c.nodes[1]
	if _, err := n.Produce("client", "producer", 1, []byte("after limit"), 1000); !errors.Is(err, ErrCapacity) {
		t.Fatalf("admission at reserve: %v", err)
	}
	if s := n.Status(); s.Last != end+1 || s.Stopped || s.Events != 0 {
		t.Fatalf("capacity crossed a hard bound: %+v", s)
	}
	ticket, err := n.Read(1, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Drain(); err != nil {
		t.Fatal(err)
	}
	c.pump(t)
	if r := receipt(t, ticket); r.Err != nil || r.Found {
		t.Fatalf("read at capacity: %+v", r)
	}
}

func FuzzDecodeMutation(f *testing.F) {
	data, err := encodeMutation(produceCommand("operator", "producer", 1, "binary\x00"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(data)
	f.Add([]byte{0, 2, 0xff})
	f.Add([]byte{8, 1, 16, 1, 26, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		if decoded, err := decodeMutation(data); err == nil {
			roundTrip, err := encodeMutation(decoded)
			if err != nil || !bytes.Equal(roundTrip, data) {
				t.Fatal("noncanonical mutation accepted")
			}
		}
	})
}
