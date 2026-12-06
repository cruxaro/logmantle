package sim

import (
	"bytes"
	"errors"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type durableState struct {
	report  storage.Report
	entries []raftpb.Entry
}

type readWitness struct {
	term, request uint64
}

func sameEntry(a, b raftpb.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Type == b.Type && bytes.Equal(a.Data, b.Data)
}

func (s *simulation) observe() {
	var disks [4]durableState
	for id := uint64(1); id <= 3; id++ {
		status := s.lastStatus[id]
		n := s.nodes[id]
		if n != nil {
			status = n.Status()
		}
		view := NodeState{
			ID: id, Running: n != nil, Corrupt: s.corrupt[id], Term: status.Term,
			Applied: status.Applied, Events: status.Events, Pending: status.Pending, Leader: status.Leader,
		}
		if s.started[id] {
			report, entries, err := storage.InspectLog(nodePath, s.disks[id].DurableView())
			switch {
			case s.corrupt[id] && n == nil && errors.Is(err, storage.ErrCorrupt):
			case err != nil:
				s.fail("INV-06", "node %d durable inspection: %v", id, err)
			default:
				disks[id] = durableState{report: report, entries: entries}
				view.DurableCommit, view.DurableLast = report.Commit, report.LastIndex
				s.checkPrefix(id, disks[id])
			}
		}
		s.result.Nodes[id-1] = view
		if n != nil && s.result.Failure == nil {
			s.checkApplication(n, status, disks[id])
		}
	}
	if s.result.Failure == nil {
		s.poll(disks)
	}
}

func (s *simulation) checkPrefix(id uint64, disk durableState) {
	commit := disk.report.Commit
	if commit < s.commits[id] || commit > uint64(len(disk.entries)) {
		s.fail("INV-05", "node %d durable commit moved from %d to %d with %d entries", id, s.commits[id], commit, len(disk.entries))
		return
	}
	s.commits[id] = commit
	for i, entry := range disk.entries[:commit] {
		if i >= len(s.committed) {
			s.committed = append(s.committed, entry)
		} else if !sameEntry(s.committed[i], entry) {
			s.fail("INV-02", "node %d replaced committed index %d, term %d with term %d", id, entry.Index, s.committed[i].Term, entry.Term)
			return
		}
	}
}

func (s *simulation) checkApplication(n *consensus.Node, status consensus.Status, disk durableState) {
	if status.Pending > limits.Operations {
		s.fail("INV-09", "node %d holds %d client operations", status.ID, status.Pending)
	}
	if status.Commit != disk.report.Commit || status.Last != disk.report.LastIndex || status.Applied > disk.report.Commit {
		s.fail("INV-03", "node %d applied %d, commit %d, last %d, durable commit %d, last %d",
			status.ID, status.Applied, status.Commit, status.Last, disk.report.Commit, disk.report.LastIndex)
		return
	}
	events, err := consensus.ProjectEvents(disk.entries[:status.Applied])
	if err != nil {
		s.fail("INV-06", "node %d applied an invalid command: %v", status.ID, err)
		return
	}
	for i, expected := range events {
		offset := uint64(i + 1)
		got, found := n.AppliedEvent(offset)
		if !found || got != expected {
			s.fail("INV-04", "node %d event offset %d differs from committed Raft index %d", status.ID, offset, expected.Index)
			return
		}
	}
	if uint64(len(events)) != status.Events {
		s.fail("INV-03", "node %d exposed %d events for %d applied user entries", status.ID, status.Events, len(events))
	}
}

func (s *simulation) checkReceipt(op Operation, disks [4]durableState) {
	r := op.Result
	disk := disks[op.Node]
	if r.Index == 0 || r.Index > r.Applied || r.Applied > disk.report.Commit {
		s.fail("INV-08", "operation %d returned at applied %d, index %d, durable commit %d", op.ID, r.Applied, r.Index, disk.report.Commit)
		return
	}
	n := s.nodes[op.Node]
	if n == nil {
		s.fail("INV-01", "stopped node %d returned operation %d successfully", op.Node, op.ID)
		return
	}
	if op.Kind == "read" || op.Kind == "fetch" || op.Kind == "read-checkpoint" {
		witness := s.reads[op.Node]
		if witness.term != r.Term || witness.request < op.Request {
			s.fail("INV-08", "read %d lacks a correlated quorum response in term %d", op.ID, r.Term)
			return
		}
	}
	switch op.Kind {
	case "read":
		e, found := n.AppliedEvent(r.Offset)
		if r.Offset != op.Offset || found != r.Found || r.Payload != e.Payload || e.Index > r.Applied {
			s.fail("INV-03", "read %d returned data outside the applied view", op.ID)
		}
		return
	case "fetch":
		if r.Page == nil || r.Page.HighWater != n.Status().Events {
			s.fail("INV-03", "fetch %d returned an inconsistent high-water mark", op.ID)
			return
		}
		for _, event := range r.Page.Events {
			e, found := n.AppliedEvent(event.Offset)
			if !found || e.Payload != string(event.Payload) || e.Index > r.Applied {
				s.fail("INV-03", "fetch %d returned data outside the applied view", op.ID)
				return
			}
		}
		return
	case "read-checkpoint":
		return
	case "checkpoint":
		if r.Offset != op.Offset {
			s.fail("INV-15", "checkpoint %d did not return the requested offset", op.ID)
			return
		}
	default:
		e, found := n.AppliedEvent(r.Offset)
		if !found || e.Payload != op.Payload || e.Index > r.Index || (!r.Duplicate && e.Index != r.Index) {
			s.fail("INV-01", "append %d did not return its applied record", op.ID)
			return
		}
	}
	entry := disk.entries[r.Index-1]
	replicas := 0
	for id := uint64(1); id <= 3; id++ {
		peer := disks[id].entries
		if uint64(len(peer)) >= r.Index && sameEntry(entry, peer[r.Index-1]) {
			replicas++
		}
	}
	if replicas < 2 || r.Term != entry.Term {
		s.fail("INV-07", "append %d acknowledged with %d matching durable replicas, term %d, entry term %d", op.ID, replicas, r.Term, entry.Term)
	}
}
