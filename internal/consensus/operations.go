package consensus

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3"
)

var (
	ErrNotLeader    = errors.New("node is not the leader")
	ErrReadNotReady = errors.New("no durable commit in the current leadership term")
	ErrCapacity     = errors.New("client operation limit reached")
	ErrInvalid      = errors.New("invalid client operation")
	ErrUnknown      = errors.New("operation outcome unknown")
	ErrDeadline     = errors.New("operation deadline elapsed")
	ErrCancelled    = errors.New("operation cancelled")
)

type Ticket struct {
	ID   uint64
	Done <-chan Result
}

type Result struct {
	Duplicate            bool
	Page                 *wire.FetchReply
	Offset               uint64
	Payload              string
	Found                bool
	Index, Applied, Term uint64
	Err                  error
}

type operation struct {
	done           chan Result
	term, deadline uint64
	read           bool
	index          uint64
	readResult     func() Result
	result         Result
}

func (n *Node) Append(payload string, deadline uint64) (Ticket, error) {
	if len(payload) > MaxEventBytes {
		return Ticket{}, fmt.Errorf("%w: append payload exceeds %d bytes", ErrInvalid, MaxEventBytes)
	}
	op, err := n.admit(deadline)
	if err != nil {
		return Ticket{}, err
	}
	command := appendCommand{node: n.options.Identity.NodeID, request: n.sequence, payload: payload}
	return n.propose(op, command.encode())
}

func (n *Node) propose(op *operation, data []byte) (Ticket, error) {
	size := len(data) + 32
	if !n.hasMutationCapacity(size) {
		return Ticket{}, fmt.Errorf("%w: Raft log mutation capacity", ErrCapacity)
	}
	if err := n.raw.Propose(data); err != nil {
		return Ticket{}, fmt.Errorf("propose append: %w", err)
	}
	n.queuedEntries++
	n.queuedBytes += size
	return n.track(op), nil
}

func (n *Node) hasMutationCapacity(size int) bool {
	usage := n.disk.Usage()
	// An entry can rotate a segment. Leave room for election entries even
	// when client mutations have reached their admission ceiling.
	const reserveEntries, reserveSegments, reserveBytes = 128, 16, 64 << 10
	return usage.Entries+uint64(n.queuedEntries)+1 <= limits.Entries-reserveEntries &&
		usage.Segments+n.queuedEntries+1 <= limits.Segments-reserveSegments &&
		usage.Bytes+n.queuedBytes+size <= limits.StorageBytes-reserveBytes
}

func (n *Node) Read(offset, deadline uint64) (Ticket, error) {
	if offset == 0 {
		return Ticket{}, fmt.Errorf("%w: read offset starts at one", ErrInvalid)
	}
	return n.readBarrier(deadline, func() Result {
		event, found := n.AppliedEvent(offset)
		return Result{Offset: offset, Payload: event.Payload, Found: found}
	})
}

func (n *Node) readBarrier(deadline uint64, result func() Result) (Ticket, error) {
	op, err := n.admit(deadline)
	if err != nil {
		return Ticket{}, err
	}
	// The pinned library can buffer early ReadIndex messages across term
	// changes. Admit reads only after the current term has a durable commit.
	commit := n.disk.HardState().Commit
	term, err := n.view.Term(commit)
	if err != nil {
		return Ticket{}, n.stop(err)
	}
	if term != op.term {
		return Ticket{}, ErrReadNotReady
	}
	op.read, op.readResult = true, result
	var context [16]byte
	binary.BigEndian.PutUint64(context[:8], op.term)
	binary.BigEndian.PutUint64(context[8:], n.sequence)
	n.raw.ReadIndex(context[:])
	return n.track(op), nil
}

func (n *Node) admit(deadline uint64) (*operation, error) {
	if err := n.health(); err != nil {
		return nil, err
	}
	n.reconcileLeadership()
	status := n.raw.BasicStatus()
	switch {
	case status.RaftState != raft.StateLeader:
		return nil, ErrNotLeader
	case deadline <= n.now:
		return nil, ErrDeadline
	case len(n.operations) >= limits.Operations || n.sequence == math.MaxUint64:
		return nil, ErrCapacity
	}
	n.sequence++
	return &operation{term: status.Term, deadline: deadline}, nil
}

func (n *Node) track(op *operation) Ticket {
	op.done = make(chan Result, 1)
	n.operations[n.sequence] = op
	return Ticket{ID: n.sequence, Done: op.done}
}

// Elapse advances the host's operation clock. Timing out an admitted
// operation cannot retract its Raft work or imply absence from the log.
func (n *Node) Elapse(now uint64) error {
	if now < n.now {
		return fmt.Errorf("%w: logical time moved backwards", ErrInvalid)
	}
	n.now = now
	for _, id := range slices.Sorted(maps.Keys(n.operations)) {
		op := n.operations[id]
		if op.deadline <= now {
			op.unknown(ErrDeadline)
		}
	}
	return nil
}

func (n *Node) Cancel(id uint64) bool {
	op := n.operations[id]
	if op == nil || op.done == nil {
		return false
	}
	op.unknown(ErrCancelled)
	return true
}

func (op *operation) unknown(cause error) {
	op.complete(Result{Term: op.term, Err: fmt.Errorf("%w: %w", ErrUnknown, cause)})
}

func (op *operation) complete(result Result) {
	if op.done != nil {
		op.done <- result
		close(op.done)
		op.done = nil
	}
}

func (n *Node) abandon(cause error) {
	for _, id := range slices.Sorted(maps.Keys(n.operations)) {
		n.operations[id].unknown(cause)
		delete(n.operations, id)
	}
}

func (n *Node) reconcileLeadership() {
	// The host can step RawNode several times before the next Ready.
	status := n.raw.BasicStatus()
	if status.RaftState != raft.StateLeader {
		n.abandon(ErrNotLeader)
		return
	}
	for _, id := range slices.Sorted(maps.Keys(n.operations)) {
		op := n.operations[id]
		if op.term != status.Term {
			op.unknown(ErrNotLeader)
			delete(n.operations, id)
		}
	}
}

func (n *Node) resolve() {
	for _, id := range slices.Sorted(maps.Keys(n.operations)) {
		op := n.operations[id]
		if op.index == 0 || n.applied < op.index {
			continue
		}
		result := op.result
		if op.read && op.done != nil {
			result = op.readResult()
		}
		result.Index, result.Applied, result.Term = op.index, n.applied, op.term
		op.complete(result)
		delete(n.operations, id)
	}
}

// Tracking reports whether the owner still holds a slot for a ticket.
func (n *Node) Tracking(id uint64) bool { return n.operations[id] != nil }
