package consensus

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	MaxStreamPayload = limits.PayloadBytes - 256
	MaxProducers     = 1024
	MaxCheckpoints   = 1024
	MaxFetchRecords  = 128
	MaxFetchBytes    = 256 << 10
)

var (
	ErrSequence   = errors.New("producer sequence is outside the supported next or retry window")
	ErrConflict   = errors.New("producer retry payload differs from the original event")
	ErrCheckpoint = errors.New("checkpoint regresses or exceeds the stream boundary")
	ErrOffset     = errors.New("fetch offset exceeds the stream boundary")
	ErrPageBytes  = errors.New("fetch byte limit cannot hold the first event")
)

type streamKey struct{ actor, id string }
type producerState struct{ sequence, offset uint64 }
type streamState struct {
	events      []Event
	producers   map[streamKey]producerState
	checkpoints map[streamKey]uint64
}

func ValidPrincipal(s string) bool {
	return validIdentifier(s, 48) && s[len(s)-1] != '-'
}

func validIdentifier(s string, maxSize int) bool {
	if len(s) == 0 || len(s) > maxSize {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func encodeMutation(cmd *wire.MutationV1) ([]byte, error) {
	if err := validateMutation(cmd); err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.MarshalAppend([]byte{0, 1}, cmd)
}

func decodeMutation(data []byte) (*wire.MutationV1, error) {
	if len(data) < 3 || len(data) > limits.PayloadBytes || data[0] != 0 || data[1] != 1 {
		return nil, errors.New("unsupported replicated command version")
	}
	cmd := new(wire.MutationV1)
	options := proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 4}
	if err := options.Unmarshal(data[2:], cmd); err != nil {
		return nil, fmt.Errorf("decode stream command: %w", err)
	}
	encoded, err := encodeMutation(cmd)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(data, encoded) {
		return nil, errors.New("noncanonical stream command")
	}
	return cmd, nil
}

func validateMutation(cmd *wire.MutationV1) error {
	if !voter(cmd.Voter) || cmd.Request == 0 || !ValidPrincipal(cmd.Principal) {
		return ErrInvalid
	}
	switch op := cmd.Operation.(type) {
	case *wire.MutationV1_Append:
		if a := op.Append; a != nil && validIdentifier(a.Producer, 64) && a.Sequence != 0 && len(a.Payload) <= MaxStreamPayload {
			return nil
		}
	case *wire.MutationV1_Checkpoint:
		if c := op.Checkpoint; c != nil && validIdentifier(c.Group, 64) {
			return nil
		}
	}
	return ErrInvalid
}

func (s *streamState) addEvent(index uint64, payload string) Result {
	s.events = append(s.events, Event{Index: index, Payload: payload})
	return Result{Offset: uint64(len(s.events)), Payload: payload, Found: true, Index: index}
}

func (s *streamState) apply(index uint64, cmd *wire.MutationV1) Result {
	if a := cmd.GetAppend(); a != nil {
		key := streamKey{cmd.Principal, a.Producer}
		prior, existing := s.producers[key]
		if existing && a.Sequence == prior.sequence {
			event := s.events[prior.offset-1]
			if !bytes.Equal(a.Payload, []byte(event.Payload)) {
				return Result{Err: ErrConflict, Index: index}
			}
			return Result{Offset: prior.offset, Payload: event.Payload, Found: true, Index: index, Duplicate: true}
		}
		if a.Sequence != prior.sequence+1 {
			return Result{Err: ErrSequence, Index: index}
		}
		if !existing && len(s.producers) >= MaxProducers {
			return Result{Err: ErrCapacity, Index: index}
		}
		if s.producers == nil {
			s.producers = make(map[streamKey]producerState)
		}
		result := s.addEvent(index, string(a.Payload))
		s.producers[key] = producerState{sequence: a.Sequence, offset: result.Offset}
		return result
	}
	c := cmd.GetCheckpoint()
	key := streamKey{cmd.Principal, c.Group}
	prior, existing := s.checkpoints[key]
	if c.Offset < prior || c.Offset > uint64(len(s.events)) {
		return Result{Err: ErrCheckpoint, Index: index}
	}
	if c.Offset != prior {
		if !existing && len(s.checkpoints) >= MaxCheckpoints {
			return Result{Err: ErrCapacity, Index: index}
		}
		if s.checkpoints == nil {
			s.checkpoints = make(map[streamKey]uint64)
		}
		s.checkpoints[key] = c.Offset
	}
	return Result{Offset: c.Offset, Index: index}
}

// applyData interprets command bytes independently of proposal correlation.
// An empty normal entry is Raft bookkeeping.
func (s *streamState) applyData(e raftpb.Entry) (uint64, uint64, Result, error) {
	if len(e.Data) == 0 || e.Type != raftpb.EntryNormal {
		return 0, 0, Result{}, nil
	}
	if e.Data[0] != 0 {
		a, err := decodeAppend(e.Data)
		if err != nil {
			return 0, 0, Result{}, err
		}
		return a.node, a.request, s.addEvent(e.Index, a.payload), nil
	}
	cmd, err := decodeMutation(e.Data)
	if err != nil {
		return 0, 0, Result{}, err
	}
	return cmd.Voter, cmd.Request, s.apply(e.Index, cmd), nil
}

// ProjectEvents reconstructs the events from the applied prefix. Individual
// mutation commands can be rejected or deduplicated during replay.
func ProjectEvents(entries []raftpb.Entry) ([]Event, error) {
	var state streamState
	for _, e := range entries {
		if _, _, _, err := state.applyData(e); err != nil {
			return nil, err
		}
	}
	return state.events, nil
}

func (n *Node) Produce(actor, producer string, sequence uint64, payload []byte, deadline uint64) (Ticket, error) {
	if !ValidPrincipal(actor) || !validIdentifier(producer, 64) || sequence == 0 || len(payload) > MaxStreamPayload {
		return Ticket{}, ErrInvalid
	}
	return n.mutate(&wire.MutationV1{Principal: actor, Operation: &wire.MutationV1_Append{
		Append: &wire.ProducerAppend{Producer: producer, Sequence: sequence, Payload: payload},
	}}, deadline)
}

func (n *Node) CommitCheckpoint(actor, group string, offset, deadline uint64) (Ticket, error) {
	if !ValidPrincipal(actor) || !validIdentifier(group, 64) {
		return Ticket{}, ErrInvalid
	}
	return n.mutate(&wire.MutationV1{Principal: actor, Operation: &wire.MutationV1_Checkpoint{
		Checkpoint: &wire.CheckpointCommit{Group: group, Offset: offset},
	}}, deadline)
}

func (n *Node) mutate(cmd *wire.MutationV1, deadline uint64) (Ticket, error) {
	op, err := n.admit(deadline)
	if err != nil {
		return Ticket{}, err
	}
	cmd.Voter, cmd.Request = n.options.Identity.NodeID, n.sequence
	data, err := encodeMutation(cmd)
	if err != nil {
		return Ticket{}, err
	}
	return n.propose(op, data)
}

func (n *Node) ReadCheckpoint(actor, group string, deadline uint64) (Ticket, error) {
	if !ValidPrincipal(actor) || !validIdentifier(group, 64) {
		return Ticket{}, ErrInvalid
	}
	return n.readBarrier(deadline, func() Result { return Result{Offset: n.stream.checkpoints[streamKey{actor, group}]} })
}

func (n *Node) Fetch(offset uint64, count, byteLimit int, deadline uint64) (Ticket, error) {
	if offset == 0 || count < 1 || count > MaxFetchRecords || byteLimit < 32 || byteLimit > MaxFetchBytes {
		return Ticket{}, ErrInvalid
	}
	return n.readBarrier(deadline, func() Result { return n.fetchApplied(offset, count, byteLimit) })
}

func (n *Node) fetchApplied(offset uint64, count, byteLimit int) Result {
	high := uint64(len(n.stream.events))
	if offset > high+1 {
		return Result{Err: ErrOffset}
	}
	reply := &wire.FetchReply{HighWater: high, NextOffset: offset}
	eventBytes := 0
	for i := offset; i <= high && len(reply.Events) < count; i++ {
		e := &wire.Event{Offset: i, Payload: []byte(n.stream.events[i-1].Payload)}
		nextBytes := eventBytes + protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(e))
		header := &wire.FetchReply{HighWater: high, NextOffset: i + 1}
		if nextBytes+proto.Size(header) > byteLimit {
			if len(reply.Events) == 0 {
				return Result{Err: ErrPageBytes}
			}
			break
		}
		reply.NextOffset = i + 1
		reply.Events = append(reply.Events, e)
		eventBytes = nextBytes
	}
	return Result{Page: reply}
}
