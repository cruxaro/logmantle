package sim

import (
	"errors"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/orivstelq/logmantle/internal/consensus"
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
	Offset  uint64 `json:"offset"`
	Payload string `json:"payload,omitempty"`
	Found   bool   `json:"found"`
	Index   uint64 `json:"raft_index"`
	Applied uint64 `json:"applied_index"`
	Term    uint64 `json:"term"`
}

func (s *simulation) invoke(node uint64, kind, payload string, offset, deadline uint64) {
	if len(s.result.History) == maxHistory {
		s.fail("INV-09", "history exceeds %d operations", maxHistory)
		return
	}
	s.historyClock++
	op := Operation{
		ID: len(s.result.History) + 1, Node: node, Kind: kind, Payload: payload, Offset: offset,
		Invoked: s.historyClock, Outcome: pending,
	}
	s.record(Trace{Kind: "invoke", Node: node, Operation: op.ID, Detail: kind})
	var ticket consensus.Ticket
	var err error
	switch {
	case s.nodes[node] == nil:
		err = consensus.ErrStopped
	case kind == "append":
		ticket, err = s.nodes[node].Append(payload, s.now+deadline)
	default:
		ticket, err = s.nodes[node].Read(offset, s.now+deadline)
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
				op.Outcome, op.Error = unknown, result.Err.Error()
				s.record(Trace{Kind: "unknown", Node: op.Node, Operation: op.ID, Detail: op.Error})
				if !errors.Is(result.Err, consensus.ErrUnknown) {
					s.fail("INV-01", "operation %d returned a definite error after admission", op.ID)
				}
				continue
			}
			op.Outcome = success
			op.Result = &Receipt{
				Offset: result.Offset, Payload: result.Payload, Found: result.Found,
				Index: result.Index, Applied: result.Applied, Term: result.Term,
			}
			s.record(Trace{Kind: "success", Node: op.Node, Operation: op.ID, Index: result.Index, Term: result.Term})
			s.checkReceipt(*op, disks)
		default:
		}
	}
}

type modelInput struct {
	kind, payload string
	offset        uint64
}

type modelOutput struct {
	offset           uint64
	payload          string
	found, ambiguous bool
}

func checkHistory(history []Operation) string {
	if len(history) > maxHistory {
		return "inconclusive"
	}
	var terminal int64
	ambiguous := 0
	for _, op := range history {
		terminal = max(terminal, op.Invoked, op.Returned)
	}
	operations := make([]porcupine.Operation, 0, len(history))
	for _, op := range history {
		input := modelInput{kind: op.Kind, payload: op.Payload, offset: op.Offset}
		item := porcupine.Operation{ClientId: op.ID, Call: op.Invoked, Input: input, Return: op.Returned}
		switch op.Outcome {
		case success:
			if op.Result == nil {
				return "illegal"
			}
			item.Output = modelOutput{offset: op.Result.Offset, payload: op.Result.Payload, found: op.Result.Found}
		case unknown, pending:
			if op.Kind != "append" {
				continue
			}
			ambiguous++
			if ambiguous > maxAmbiguousAppends {
				return "inconclusive"
			}
			// A timeout ends the client's wait. A later commit can still
			// linearize the append, so its possible effect remains open.
			item.Return = terminal + 1
			item.Output = modelOutput{ambiguous: true}
		case rejected:
			continue
		default:
			return "illegal"
		}
		operations = append(operations, item)
	}
	model := porcupine.NondeterministicModel{
		Init:  func() []any { return []any{[]string{}} },
		Equal: func(left, right any) bool { return slices.Equal(left.([]string), right.([]string)) },
		Step: func(state, input, output any) []any {
			events, in, out := state.([]string), input.(modelInput), output.(modelOutput)
			switch in.kind {
			case "append":
				if out.ambiguous {
					return []any{events, append(slices.Clone(events), in.payload)}
				}
				if out.offset == uint64(len(events)+1) && out.found && out.payload == in.payload {
					return []any{append(slices.Clone(events), in.payload)}
				}
			case "read":
				if out.offset != in.offset || in.offset == 0 {
					break
				}
				found := in.offset <= uint64(len(events))
				if found && out.found && events[in.offset-1] == out.payload || !found && !out.found && out.payload == "" {
					return []any{events}
				}
			}
			return nil
		},
	}
	switch porcupine.CheckOperationsTimeout(model.ToModel(), operations, time.Second) {
	case porcupine.Ok:
		return "ok"
	case porcupine.Illegal:
		return "illegal"
	default:
		return "inconclusive"
	}
}
