package sim

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

type networkMode struct {
	reorder   bool
	duplicate bool
	dropNext  bool
}

func (s *simulation) Send(packet consensus.Packet) error {
	m := packet.Message
	if m.From < 1 || m.From > 3 || m.To < 1 || m.To > 3 {
		s.fail("INV-09", "message outside static voter set: %d to %d", m.From, m.To)
		return errors.New("invalid message endpoints")
	}
	// Verify outgoing acknowledgements at the actual release boundary.
	if m.Type == raftpb.MsgAppResp && !m.Reject || m.Type == raftpb.MsgVoteResp && !m.Reject {
		report, err := storage.Inspect(nodePath, s.disks[m.From].DurableView())
		if err != nil {
			s.fail("INV-01", "release from node %d before durable inspection: %v", m.From, err)
		} else if m.Type == raftpb.MsgAppResp && report.LastIndex < m.Index ||
			m.Type == raftpb.MsgVoteResp && (report.Term < m.Term || report.Term == m.Term && report.Vote != m.To) {
			s.fail("INV-01", "node %d released %s index %d term %d without durable state", m.From, m.Type, m.Index, m.Term)
		}
		if s.result.Failure != nil {
			return errors.New(s.result.Failure.Detail)
		}
	}
	s.sent++
	sequence := s.sent
	trace := Trace{Kind: "send", Node: m.From, Peer: m.To, Index: m.Index, Term: m.Term, Detail: m.Type.String()}
	s.record(trace)
	if s.groups[m.From] != s.groups[m.To] || s.mode.dropNext {
		s.mode.dropNext = false
		s.dropped++
		trace.Kind = "drop-send"
		s.record(trace)
		return nil
	}

	delay := uint64(1 + s.random.IntN(3))
	s.routeSends[m.From][m.To]++
	if s.mode.reorder {
		if s.routeSends[m.From][m.To]%2 == 1 {
			delay += 8
		}
	}
	copies := 1
	if s.mode.duplicate {
		copies = 2
	}
	for copyIndex := 0; copyIndex < copies; copyIndex++ {
		if s.queuedMessages == limits.Messages {
			s.fail("INV-09", "message queue reached %d packets", limits.Messages)
			return errors.New("message queue full")
		}
		trace.Kind = "deliver"
		if copyIndex != 0 {
			trace.Kind = "deliver-duplicate"
		}
		if !s.schedule(s.now+delay+uint64(copyIndex), trace, func() { s.deliver(packet, sequence, copyIndex != 0) }) {
			return errors.New("could not schedule message")
		}
		s.queuedMessages++
	}
	return nil
}

func (s *simulation) deliver(packet consensus.Packet, sequence int, duplicate bool) {
	s.queuedMessages--
	m := packet.Message
	n := s.nodes[m.To]
	if n == nil || s.groups[m.From] != s.groups[m.To] {
		s.dropped++
		s.record(Trace{Kind: "drop-delivery", Node: m.From, Peer: m.To, Detail: m.Type.String()})
		return
	}
	if duplicate {
		s.duplicated++
	} else {
		prev := &s.lastDelivery[m.From][m.To]
		if *prev > sequence {
			s.reordered++
		}
		*prev = max(*prev, sequence)
	}
	err := n.Step(packet)
	if err == nil && m.Type == raftpb.MsgHeartbeatResp && len(m.Context) == 16 {
		term := binary.BigEndian.Uint64(m.Context[:8])
		status := n.Status()
		if term == m.Term && term == status.Term && status.IsLeader {
			request := binary.BigEndian.Uint64(m.Context[8:])
			prior := s.reads[m.To]
			if prior.term != term || prior.request < request {
				s.reads[m.To] = readWitness{term: term, request: request}
				s.record(Trace{Kind: "read-quorum-response", Node: m.To, Peer: m.From, Term: term, Detail: fmt.Sprint(request)})
			}
		}
	}
	s.drain(m.To, err)
}

func (s *simulation) partition(groups [4]uint8) {
	s.phase("partition", 0, func() {
		s.groups = groups
		s.record(Trace{Kind: "links", Detail: fmt.Sprint(groups[1:])})
	})
}
