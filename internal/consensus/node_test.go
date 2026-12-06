package consensus

import (
	"errors"
	"fmt"
	"io"
	"log"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type testNetwork struct {
	nodes      [4]*Node
	disks      [4]*faultfs.FS
	boundaries [4]func(Phase, Status) error
	blocked    [4]bool
	queue      []Packet
}

func newNetwork(t *testing.T) *testNetwork {
	t.Helper()
	c := &testNetwork{}
	for id := uint64(1); id <= 3; id++ {
		c.disks[id] = faultfs.New()
		c.restart(t, id)
	}
	return c
}

func (c *testNetwork) Send(p Packet) error {
	c.queue = append(c.queue, p)
	return nil
}

func (c *testNetwork) restart(t *testing.T, id uint64) {
	t.Helper()
	opts := Options{
		Identity: config.Config{ClusterID: "integration", NodeID: id},
		FS:       c.disks[id], Transport: c, Logger: quietLogger(),
		Boundary: func(phase Phase, status Status) error {
			if f := c.boundaries[id]; f != nil {
				return f(phase, status)
			}
			return nil
		},
	}
	n, err := Open("/node", opts)
	if err != nil {
		t.Fatal(err)
	}
	c.nodes[id] = n
}

func quietLogger() raft.Logger {
	return &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)}
}

func (c *testNetwork) pump(t *testing.T) {
	t.Helper()
	for step := 0; len(c.queue) != 0; step++ {
		if step == 1000 {
			t.Fatal("network did not drain")
		}
		p := c.queue[0]
		c.queue = c.queue[1:]
		m := p.Message
		source, dest := c.nodes[m.From], c.nodes[m.To]
		if c.blocked[m.From] || c.blocked[m.To] || dest == nil || dest.Status().Stopped {
			continue
		}
		if m.Type == raftpb.MsgAppResp && !m.Reject && m.Index > source.Status().Last {
			t.Fatalf("follower acknowledged index %d beyond durable log: %+v", m.Index, source.Status())
		}
		if m.Type == raftpb.MsgVoteResp && !m.Reject {
			hard := source.disk.HardState()
			if hard.Term < m.Term || hard.Term == m.Term && hard.Vote != m.To {
				t.Fatalf("vote sent without durable HardState: msg=%v hard=%v", m, hard)
			}
		}
		if err := dest.Step(p); err != nil {
			t.Fatal(err)
		}
		if err := dest.Drain(); err != nil {
			t.Fatal(err)
		}
	}
}

func (c *testNetwork) elect(t *testing.T, id uint64) {
	t.Helper()
	for range ElectionTicks {
		for member := uint64(1); member <= 3; member++ {
			n := c.nodes[member]
			if n != nil && !n.Status().IsLeader && !n.Status().Stopped {
				if err := n.ControlledTick(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := c.nodes[id].Campaign(); err != nil {
		t.Fatal(err)
	}
	if err := c.nodes[id].Drain(); err != nil {
		t.Fatal(err)
	}
	c.pump(t)
	if !c.nodes[id].Status().IsLeader {
		t.Fatalf("node %d did not become leader: %+v", id, c.nodes[id].Status())
	}
}

func (c *testNetwork) append(t *testing.T, id uint64, payload string) Ticket {
	t.Helper()
	n := c.nodes[id]
	ticket, err := n.Append(payload, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Drain(); err != nil {
		t.Fatal(err)
	}
	return ticket
}

func receipt(t *testing.T, ticket Ticket) Result {
	t.Helper()
	select {
	case result := <-ticket.Done:
		return result
	default:
		t.Fatal("operation did not complete")
		return Result{}
	}
}

func noReceipt(t *testing.T, ticket Ticket) {
	t.Helper()
	select {
	case r := <-ticket.Done:
		t.Fatalf("unexpected operation completion: %+v", r)
	default:
	}
}

func TestBootstrapElectionReplicationAndRead(t *testing.T) {
	c := newNetwork(t)
	for id := 1; id <= 3; id++ {
		s := c.nodes[id].Status()
		if s.Applied != 3 || s.Commit != 3 || s.Events != 0 {
			t.Fatalf("incorrect bootstrap on %d: %+v", id, s)
		}
	}
	c.elect(t, 1)
	for i := uint64(1); i <= 3; i++ {
		payload := fmt.Sprintf("event-%d", i)
		ticket := c.append(t, 1, payload)
		noReceipt(t, ticket)
		c.pump(t)
		result := receipt(t, ticket)
		if result.Err != nil || result.Offset != i || result.Index <= 4 || result.Applied < result.Index || result.Payload != payload {
			t.Fatalf("bad append result: %+v", result)
		}
		sources := 0
		for member := 1; member <= 3; member++ {
			n := c.nodes[member]
			if n.Status().Last >= result.Index {
				sources++
			}
			if n.Status().Commit < result.Index {
				t.Fatalf("node %d did not learn the commit: %+v", member, n.Status())
			}
			if e, ok := n.AppliedEvent(i); !ok || e.Payload != payload || e.Index != result.Index {
				t.Fatalf("node %d event = %+v, %t", member, e, ok)
			}
		}
		if sources < 2 {
			t.Fatalf("append completed with only %d durable copies", sources)
		}
	}
	leader := c.nodes[1]
	a, err := leader.Read(1, 1000)
	if err != nil {
		t.Fatal(err)
	}
	b, err := leader.Read(4, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if err := leader.Drain(); err != nil {
		t.Fatal(err)
	}
	noReceipt(t, a)
	noReceipt(t, b)
	c.pump(t)
	for i, ticket := range []Ticket{a, b} {
		r := receipt(t, ticket)
		if r.Err != nil || r.Index == 0 || r.Applied < r.Index || r.Found != (i == 0) || i == 0 && r.Payload != "event-1" {
			t.Fatalf("bad read result: %+v", r)
		}
	}
	for id := uint64(1); id <= 3; id++ {
		c.nodes[id].Stop()
		c.disks[id].PowerLoss()
		c.restart(t, id)
		if s := c.nodes[id].Status(); s.Events != 3 || s.IsLeader || s.Applied != s.Commit {
			t.Fatalf("incorrect replay on %d: %+v", id, s)
		}
	}
	c.elect(t, 2)
	r := c.append(t, 2, "after-restart")
	c.pump(t)
	if got := receipt(t, r); got.Err != nil || got.Offset != 4 {
		t.Fatalf("append after restart: %+v", got)
	}
}

func TestQuorumLossAndConflictingSuffix(t *testing.T) {
	c := newNetwork(t)
	c.elect(t, 1)
	before := c.append(t, 1, "committed")
	c.pump(t)
	if r := receipt(t, before); r.Err != nil {
		t.Fatal(r.Err)
	}
	c.blocked[1] = true
	stale := c.append(t, 1, "uncommitted-stale")
	read, err := c.nodes[1].Read(2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.nodes[1].Drain(); err != nil {
		t.Fatal(err)
	}
	c.pump(t)
	noReceipt(t, stale)
	noReceipt(t, read)
	if err := c.nodes[1].Elapse(2); err != nil {
		t.Fatal(err)
	}
	if r := receipt(t, read); !errors.Is(r.Err, ErrUnknown) || !errors.Is(r.Err, ErrDeadline) {
		t.Fatalf("read completed without quorum: %+v", r)
	}
	if s := c.nodes[1].Status(); s.Last <= s.Commit || s.Events != 1 {
		t.Fatalf("stale entry exposed or absent: %+v", s)
	}
	c.elect(t, 2)
	replacement := c.append(t, 2, "replacement")
	c.pump(t)
	if r := receipt(t, replacement); r.Err != nil || r.Offset != 2 {
		t.Fatalf("majority append = %+v", r)
	}
	c.blocked[1] = false
	for range 3 {
		if err := c.nodes[2].Tick(); err != nil {
			t.Fatal(err)
		}
		if err := c.nodes[2].Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
	}
	if r := receipt(t, stale); !errors.Is(r.Err, ErrUnknown) || !errors.Is(r.Err, ErrNotLeader) {
		t.Fatalf("stale append = %+v", r)
	}
	if got, ok := c.nodes[1].AppliedEvent(2); !ok || got.Payload != "replacement" {
		t.Fatalf("stale suffix did not converge: %+v, %t", got, ok)
	}
}

func TestFollowerSyncFailureDoesNotReleaseReplicationAck(t *testing.T) {
	c := newNetwork(t)
	c.elect(t, 1)
	c.blocked[3] = true
	ticket := c.append(t, 1, "no quorum")
	c.disks[2].Arm(faultfs.Fault{Operation: faultfs.FileSync, Prefix: "seg-"})
	var toFollower Packet
	for _, p := range c.queue {
		if p.Message.To == 2 && p.Message.Type == raftpb.MsgApp {
			toFollower = p
		}
	}
	c.queue = nil
	if err := c.nodes[2].Step(toFollower); err != nil {
		t.Fatal(err)
	}
	if err := c.nodes[2].Drain(); !errors.Is(err, faultfs.ErrInjected) || !errors.Is(err, ErrStopped) {
		t.Fatalf("drain: %v", err)
	}
	if len(c.queue) != 0 {
		t.Fatalf("failed follower released %d messages", len(c.queue))
	}
	noReceipt(t, ticket)
	c.disks[2].PowerLoss()
	c.restart(t, 2)
	if c.nodes[2].Status().Events != 0 {
		t.Fatal("failed persistence exposed an event")
	}
}

func TestCommittedCrashBoundaries(t *testing.T) {
	for _, phase := range []Phase{AfterPersist, AfterApply} {
		t.Run(fmt.Sprint(phase), func(t *testing.T) {
			c := newNetwork(t)
			c.elect(t, 1)
			before := c.nodes[1].Status()
			crash := errors.New("crash point")
			var atCrash Status
			c.boundaries[1] = func(at Phase, status Status) error {
				if at == phase && status.Commit > before.Commit {
					atCrash = status
					return crash
				}
				return nil
			}
			ticket := c.append(t, 1, "committed-without-response")
			for len(c.queue) != 0 && !c.nodes[1].Status().Stopped {
				p := c.queue[0]
				c.queue = c.queue[1:]
				node := c.nodes[p.Message.To]
				if err := node.Step(p); err != nil {
					t.Fatal(err)
				}
				if err := node.Drain(); err != nil && !errors.Is(err, crash) {
					t.Fatal(err)
				}
			}
			if atCrash.Commit <= before.Commit || (atCrash.Applied == atCrash.Commit) != (phase == AfterApply) {
				t.Fatalf("incorrect crash boundary: %+v", atCrash)
			}
			if r := receipt(t, ticket); !errors.Is(r.Err, ErrUnknown) {
				t.Fatalf("crashed operation completed: %+v", r)
			}
			c.boundaries[1] = nil
			c.disks[1].PowerLoss()
			c.restart(t, 1)
			n := c.nodes[1]
			if e, ok := n.AppliedEvent(1); !ok || e.Payload != "committed-without-response" || n.Status().Applied != atCrash.Commit {
				t.Fatalf("replay failed: %+v, %+v", e, n.Status())
			}
		})
	}
}

func TestReadBarrierCorrelationAndApplication(t *testing.T) {
	c := newNetwork(t)
	c.elect(t, 1)
	n := c.nodes[1]
	ticket, err := n.Read(1, 20)
	if err != nil {
		t.Fatal(err)
	}
	op := n.operations[ticket.ID]
	context := make([]byte, 16)
	context[7] = byte(op.term)
	context[15] = byte(ticket.ID + 1)
	barrier := n.applied + 1
	if err := n.noteReadState(raft.ReadState{RequestCtx: context, Index: barrier}, barrier); err != nil {
		t.Fatal(err)
	}
	n.resolve()
	noReceipt(t, ticket)
	context[15] = byte(ticket.ID)
	if err := n.noteReadState(raft.ReadState{RequestCtx: context, Index: barrier}, barrier-1); err == nil {
		t.Fatal("accepted barrier beyond durable commit")
	}
	if err := n.noteReadState(raft.ReadState{RequestCtx: context, Index: barrier}, barrier); err != nil {
		t.Fatal(err)
	}
	n.resolve()
	noReceipt(t, ticket)
	n.applied = barrier
	n.resolve()
	if r := receipt(t, ticket); r.Err != nil || r.Index != barrier || r.Applied != barrier {
		t.Fatalf("read did not resolve after application: %+v", r)
	}
}

func TestOperationBoundsAndCancellation(t *testing.T) {
	c := newNetwork(t)
	if _, err := c.nodes[1].Append("follower", 1); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower admission: %v", err)
	}
	c.elect(t, 1)
	n := c.nodes[1]
	if _, err := n.Append("expired", 0); !errors.Is(err, ErrDeadline) {
		t.Fatalf("expired admission: %v", err)
	}
	if _, err := n.Append(string(make([]byte, MaxEventBytes+1)), 1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized admission: %v", err)
	}
	c.blocked[1] = true
	for i := 0; i < limits.Operations; i++ {
		var ticket Ticket
		var err error
		if i%2 == 0 {
			ticket, err = n.Read(1, 2)
		} else {
			ticket, err = n.Append("pending", 2)
		}
		if err != nil {
			t.Fatalf("operation %d: %v", i, err)
		}
		if !n.Cancel(ticket.ID) || n.Cancel(ticket.ID) {
			t.Fatalf("cancel operation %d", i)
		}
		if r := receipt(t, ticket); !errors.Is(r.Err, ErrUnknown) || !errors.Is(r.Err, ErrCancelled) {
			t.Fatalf("cancel = %+v", r)
		}
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
	}
	for _, start := range []func() (Ticket, error){
		func() (Ticket, error) { return n.Read(1, 2) },
		func() (Ticket, error) { return n.Append("full", 2) },
	} {
		if _, err := start(); !errors.Is(err, ErrCapacity) {
			t.Fatalf("capacity admission: %v", err)
		}
	}
	for range 3 * ElectionTicks {
		if err := n.Tick(); err != nil {
			t.Fatal(err)
		}
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
		if !n.Status().IsLeader {
			break
		}
	}
	if s := n.Status(); s.IsLeader || s.Pending != 0 || s.Events != 0 {
		t.Fatalf("quorum-loss cleanup failed: %+v", s)
	}
}

func TestRestartRefusesInvalidBootstrapAndSnapshot(t *testing.T) {
	c := newNetwork(t)
	if err := c.nodes[1].Step(Packet{
		ClusterID: "other", Message: raftpb.Message{From: 2, To: 1, Type: raftpb.MsgHeartbeat, Term: 1},
	}); !errors.Is(err, ErrPeer) {
		t.Fatalf("foreign peer: %v", err)
	}
	if err := c.nodes[1].Step(Packet{
		ClusterID: "integration", Message: raftpb.Message{From: 2, To: 1, Type: raftpb.MsgSnap, Term: 1},
	}); !errors.Is(err, ErrSnapshot) || !c.nodes[1].Status().Stopped {
		t.Fatalf("unexpected snapshot: %v", err)
	}
	for _, hard := range []raftpb.HardState{{Term: 1, Commit: 1}, {Term: 1, Commit: 3}} {
		disk := faultfs.New()
		identity := config.Config{ClusterID: "bad-bootstrap", NodeID: 1}
		s, err := storage.Open("/node", storage.Options{FS: disk, Identity: identity})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Save([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}, hard); err != nil {
			t.Fatal(err)
		}
		if _, err := Open("/node", Options{Identity: identity, FS: disk, Transport: c, Logger: quietLogger()}); err == nil {
			t.Fatal("accepted invalid genesis")
		}
	}
}
