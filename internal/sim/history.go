package sim

import (
	"errors"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/wire"
)

const (
	maxHistory          = 24
	maxAmbiguousAppends = 8
)

type Outcome string

const (
	pending  Outcome = "pending"
	success  Outcome = "success"
	rejected Outcome = "rejected"
	unknown  Outcome = "unknown"
)

type Operation struct {
	Actor    string   `json:"actor,omitempty"`
	Producer string   `json:"producer,omitempty"`
	Group    string   `json:"group,omitempty"`
	Sequence uint64   `json:"producer_sequence,omitempty"`
	Count    int      `json:"count,omitempty"`
	Bytes    int      `json:"bytes,omitempty"`
	Semantic string   `json:"semantic_rejection,omitempty"`
	ID       int      `json:"id"`
	Node     uint64   `json:"node"`
	Kind     string   `json:"kind"`
	Payload  string   `json:"payload,omitempty"`
	Offset   uint64   `json:"offset,omitempty"`
	Request  uint64   `json:"request,omitempty"`
	Invoked  int64    `json:"invoked"`
	Returned int64    `json:"returned,omitempty"`
	Outcome  Outcome  `json:"outcome"`
	Result   *Receipt `json:"result,omitempty"`
	Error    string   `json:"error,omitempty"`
}

type Receipt struct {
	Duplicate bool             `json:"duplicate,omitempty"`
	Page      *wire.FetchReply `json:"page,omitempty"`
	Offset    uint64           `json:"offset"`
	Payload   string           `json:"payload,omitempty"`
	Found     bool             `json:"found"`
	Index     uint64           `json:"raft_index"`
	Applied   uint64           `json:"applied_index"`
	Term      uint64           `json:"term"`
}

func (s *simulation) invoke(node uint64, kind, payload string, offset, deadline uint64) {
	s.invokeOperation(Operation{Node: node, Kind: kind, Payload: payload, Offset: offset}, deadline)
}

func (s *simulation) invokeOperation(op Operation, deadline uint64) {
	node := op.Node
	if len(s.result.History) == maxHistory {
		s.fail("INV-09", "history exceeds %d operations", maxHistory)
		return
	}
	s.historyClock++
	op.ID, op.Invoked, op.Outcome = len(s.result.History)+1, s.historyClock, pending
	s.record(Trace{Kind: "invoke", Node: node, Operation: op.ID, Detail: op.Kind})
	var ticket consensus.Ticket
	var err error
	switch {
	case s.nodes[node] == nil:
		err = consensus.ErrStopped
	case op.Kind == "append":
		ticket, err = s.nodes[node].Append(op.Payload, s.now+deadline)
	case op.Kind == "produce":
		ticket, err = s.nodes[node].Produce(op.Actor, op.Producer, op.Sequence, []byte(op.Payload), s.now+deadline)
	case op.Kind == "checkpoint":
		ticket, err = s.nodes[node].CommitCheckpoint(op.Actor, op.Group, op.Offset, s.now+deadline)
	case op.Kind == "read-checkpoint":
		ticket, err = s.nodes[node].ReadCheckpoint(op.Actor, op.Group, s.now+deadline)
	case op.Kind == "fetch":
		ticket, err = s.nodes[node].Fetch(op.Offset, op.Count, op.Bytes, s.now+deadline)
	default:
		ticket, err = s.nodes[node].Read(op.Offset, s.now+deadline)
	}
	if err != nil {
		s.historyClock++
		op.Outcome, op.Error, op.Returned = rejected, err.Error(), s.historyClock
		s.record(Trace{Kind: "reject", Node: node, Operation: op.ID, Detail: op.Error})
	} else {
		op.Request = ticket.ID
	}
	s.result.History = append(s.result.History, op)
	s.tickets = append(s.tickets, ticket)
	if err == nil {
		s.drain(node, nil)
	}
}

func (s *simulation) append(node uint64, payload string) Operation {
	s.phase("client-append", node, func() { s.invoke(node, "append", payload, 0, 1000) })
	return s.lastOperation()
}

func (s *simulation) read(node, offset uint64) Operation {
	s.phase("client-read", node, func() { s.invoke(node, "read", "", offset, 1000) })
	return s.lastOperation()
}

func (s *simulation) lastOperation() Operation {
	if n := len(s.result.History); n != 0 {
		return s.result.History[n-1]
	}
	return Operation{}
}

func (s *simulation) require(op Operation, want Outcome) {
	s.expect(op.Outcome == want, "INV-01", "operation %d on node %d yielded %s, want %s (%s)", op.ID, op.Node, op.Outcome, want, op.Error)
}

func (s *simulation) poll(disks [4]durableState) {
	for i := range s.result.History {
		op := &s.result.History[i]
		if op.Outcome != pending {
			continue
		}
		select {
		case result := <-s.tickets[i].Done:
			s.historyClock++
			op.Returned = s.historyClock
			if result.Err != nil {
				if kind := semanticError(result.Err); kind != "" && result.Index != 0 {
					op.Outcome, op.Semantic, op.Error = rejected, kind, result.Err.Error()
					s.record(Trace{Kind: "semantic-rejection", Node: op.Node, Operation: op.ID, Index: result.Index, Detail: kind})
					if result.Index > result.Applied || result.Applied > disks[op.Node].report.Commit {
						s.fail("INV-01", "semantic result preceded application at operation %d", op.ID)
					}
					continue
				}
				op.Outcome, op.Error = unknown, result.Err.Error()
				s.record(Trace{Kind: "unknown", Node: op.Node, Operation: op.ID, Detail: op.Error})
				if !errors.Is(result.Err, consensus.ErrUnknown) {
					s.fail("INV-01", "operation %d returned a definite error after admission", op.ID)
				}
				continue
			}
			op.Outcome = success
			op.Result = &Receipt{
				Duplicate: result.Duplicate, Page: result.Page, Offset: result.Offset, Payload: result.Payload, Found: result.Found,
				Index: result.Index, Applied: result.Applied, Term: result.Term,
			}
			s.record(Trace{Kind: "success", Node: op.Node, Operation: op.ID, Index: result.Index, Term: result.Term})
			s.checkReceipt(*op, disks)
		default:
		}
	}
}

func semanticError(err error) string {
	switch {
	case errors.Is(err, consensus.ErrSequence):
		return "sequence"
	case errors.Is(err, consensus.ErrConflict):
		return "conflict"
	case errors.Is(err, consensus.ErrCheckpoint):
		return "checkpoint"
	case errors.Is(err, consensus.ErrCapacity):
		return "capacity"
	case errors.Is(err, consensus.ErrOffset):
		return "offset"
	case errors.Is(err, consensus.ErrPageBytes):
		return "page-bytes"
	default:
		return ""
	}
}
