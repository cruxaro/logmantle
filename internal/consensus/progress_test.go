package consensus

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

func TestElectionCommitsLongUnappliedSuffix(t *testing.T) {
	c := newNetwork(t)
	// An earlier leader's entries may be durable on multiple nodes even
	// though its acknowledgments were lost. Each 40 KiB command needs its
	// own 64 KiB committed Ready page after the next leader's no-op commits.
	const records = 130
	payload := strings.Repeat("p", 40<<10)
	var entries []raftpb.Entry
	for i := 0; i < records; i++ {
		term := uint64(2 + i/65)
		if i%65 == 0 {
			entries = append(entries, raftpb.Entry{Index: uint64(len(entries)) + 4, Term: term})
		}
		cmd := produceCommand("writer", "batch", uint64(i+1), fmt.Sprintf("%03d%s", i, payload))
		cmd.Request = uint64(i + 1)
		data, err := encodeMutation(cmd)
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, raftpb.Entry{Index: uint64(len(entries)) + 4, Term: term, Data: data})
	}
	for id := uint64(1); id <= 3; id++ {
		n := c.nodes[id]
		if err := n.disk.Save(entries, raftpb.HardState{Term: 3, Commit: 3}); err != nil {
			t.Fatal(err)
		}
		n.Stop()
		c.disks[id].PowerLoss()
		c.restart(t, id)
		if s := c.nodes[id].Status(); s.Events != 0 || s.Applied != 3 {
			t.Fatalf("uncommitted suffix exposed on restart: %+v", s)
		}
	}
	batches := 0
	c.boundaries[1] = func(p Phase, s Status) error {
		if p == AfterApply {
			batches++
		}
		return nil
	}
	c.elect(t, 1)
	if batches < records {
		t.Fatalf("applied in only %d batches", batches)
	}
	end := uint64(len(entries)) + 4
	for id := 1; id <= 3; id++ {
		n := c.nodes[id]
		if s := n.Status(); s.Term != 4 || s.Stopped || s.Commit != end || s.Applied != end || s.Events != records {
			t.Fatalf("node %d after election: %+v", id, s)
		}
		for i := 0; i < records; i++ {
			event, ok := n.AppliedEvent(uint64(i + 1))
			if !ok || event.Payload != fmt.Sprintf("%03d%s", i, payload) {
				t.Fatalf("node %d lost or reordered offset %d", id, i+1)
			}
		}
	}
}

func TestLeaderRejectsImpossibleSuccessfulAppendResponse(t *testing.T) {
	c := newNetwork(t)
	c.elect(t, 1)
	leader := c.nodes[1]
	before := leader.Status()
	packet := Packet{ClusterID: "integration", Message: raftpb.Message{
		From: 2, To: 1, Type: raftpb.MsgAppResp, Term: before.Term, Index: before.Last + 1,
	}}
	if err := leader.Step(packet); !errors.Is(err, ErrPeer) {
		t.Fatalf("impossible acknowledgment: %v", err)
	}
	if err := leader.Drain(); err != nil {
		t.Fatal(err)
	}
	if after := leader.Status(); after != before {
		t.Fatalf("invalid response changed state: %+v -> %+v", before, after)
	}
	// A fabricated success must not supply quorum for the next proposal.
	c.blocked[2], c.blocked[3] = true, true
	ticket := c.append(t, 1, "unreplicated")
	c.pump(t)
	noReceipt(t, ticket)
	if s := leader.Status(); s.Commit != before.Commit || s.Events != before.Events {
		t.Fatalf("false quorum: %+v", s)
	}
	// A reply carrying a newer term still fences the stale leader.
	packet.Message.Term++
	packet.Message.Index++
	if err := leader.Step(packet); err != nil {
		t.Fatal(err)
	}
	if err := leader.Drain(); err != nil {
		t.Fatal(err)
	}
	if leader.Status().IsLeader || !errors.Is(receipt(t, ticket).Err, ErrUnknown) {
		t.Fatal("new term failed to fence stale leader")
	}
}

func TestFollowerLagTracksIsolationAndCatchUp(t *testing.T) {
	c := newNetwork(t)
	c.elect(t, 2)
	leader := c.nodes[2]
	start := leader.Status()
	c.blocked[3] = true
	for range 3 {
		ticket := c.append(t, 2, "event")
		c.pump(t)
		if r := receipt(t, ticket); r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	behind := leader.Status()
	want := [2]FollowerProgress{{ID: 1, Match: behind.Last}, {ID: 3, Match: start.Last, Lag: 3}}
	if behind.Followers != want {
		t.Fatalf("isolated: %+v want %+v", behind.Followers, want)
	}
	c.blocked[3] = false
	for range 3 {
		if err := leader.Tick(); err != nil {
			t.Fatal(err)
		}
		if err := leader.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
	}
	caughtUp := leader.Status()
	if caughtUp.Followers[1] != (FollowerProgress{ID: 3, Match: behind.Last}) || behind.Followers != want {
		t.Fatalf("after reconnect: %+v, original observation %+v", caughtUp, behind)
	}
	leader.Stop()
	for id := 1; id <= 3; id++ {
		if s := c.nodes[id].Status(); s.Followers != ([2]FollowerProgress{}) {
			t.Fatalf("nonleader exposes stale lag: %+v", s)
		}
	}
}
