package consensus

import (
	"errors"
	"fmt"
	"math"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	ElectionTicks   = 10
	maxReadyBatches = 128
)

var (
	ErrStopped  = errors.New("node stopped")
	ErrSnapshot = errors.New("Raft snapshots are unsupported")
	ErrPeer     = errors.New("invalid Raft peer message")
)

type Packet struct {
	ClusterID string
	Message   raftpb.Message
}

// Transport queues immutable packets. It must not reenter a node from Send.
// Network delay or loss is delivery behavior and does not require a Send error.
type Transport interface {
	Send(Packet) error
}

type Phase uint8

const (
	AfterPersist Phase = iota + 1
	AfterApply
)

type Options struct {
	Identity  config.Config
	FS        storage.FS
	Transport Transport
	Logger    raft.Logger
	// Boundary is called at crash-injection points by the owning host.
	// A returned error stops Ready handling without advancing RawNode.
	Boundary func(Phase, Status) error
}

type Status struct {
	ID, Term, Leader      uint64
	IsLeader              bool
	Last, Commit, Applied uint64
	Events                uint64
	Pending               int
	Stopped               bool
}

type Event struct {
	Index   uint64
	Payload string
}

// Node is single-owner. The host serializes Tick, Step, client calls and Drain.
// Ticket channels are receive-only and may be waited on from other goroutines.
type Node struct {
	raw           *raft.RawNode
	disk          *storage.Store
	view          *raftStorage
	options       Options
	applied       uint64
	events        []Event
	operations    map[uint64]*operation
	sequence, now uint64
	stopped       error
}

func Open(dir string, opts Options) (*Node, error) {
	if opts.Transport == nil {
		return nil, errors.New("consensus requires a message transport")
	}
	disk, err := storage.Open(dir, storage.Options{FS: opts.FS, Identity: opts.Identity})
	if err != nil {
		return nil, err
	}
	view, committed, err := loadView(disk, opts.Identity.ClusterID)
	if err != nil {
		return nil, fmt.Errorf("recover consensus: %w", err)
	}
	n := &Node{disk: disk, view: view, options: opts, operations: make(map[uint64]*operation)}
	for _, e := range committed {
		if err := n.apply(e, false); err != nil {
			return nil, fmt.Errorf("replay committed entries: %w", err)
		}
	}
	n.raw, err = raft.NewRawNode(&raft.Config{
		ID: opts.Identity.NodeID, ElectionTick: ElectionTicks, HeartbeatTick: 1,
		Storage: view, Applied: n.applied, AsyncStorageWrites: false,
		MaxSizePerMsg: limits.MessageBytes / 2, MaxCommittedSizePerReady: limits.PayloadBytes,
		MaxUncommittedEntriesSize: limits.Operations * limits.PayloadBytes,
		MaxInflightMsgs:           8, MaxInflightBytes: 2 * limits.MessageBytes,
		CheckQuorum: true, PreVote: true, ReadOnlyOption: raft.ReadOnlySafe,
		DisableProposalForwarding: true, Logger: opts.Logger,
	})
	if err != nil {
		return nil, fmt.Errorf("create RawNode: %w", err)
	}
	if !view.bootstrapped {
		var peers []raft.Peer
		for id := uint64(1); id <= 3; id++ {
			peers = append(peers, raft.Peer{ID: id, Context: []byte(opts.Identity.ClusterID)})
		}
		if err := n.raw.Bootstrap(peers); err != nil {
			return nil, fmt.Errorf("bootstrap static voters: %w", err)
		}
		if err := n.Drain(); err != nil {
			return nil, fmt.Errorf("publish bootstrap: %w", err)
		}
	}
	return n, nil
}

func voter(id uint64) bool { return id >= 1 && id <= 3 }

func (n *Node) Tick() error {
	if err := n.health(); err != nil {
		return err
	}
	n.raw.Tick()
	return n.health()
}

// ControlledTick lets a deterministic host schedule campaigns explicitly.
// Followers advance the lease clock without consuming randomized elections.
func (n *Node) ControlledTick() error {
	if err := n.health(); err != nil {
		return err
	}
	if n.raw.BasicStatus().RaftState == raft.StateLeader {
		return n.Tick()
	}
	n.raw.TickQuiesced()
	return nil
}

func (n *Node) Campaign() error {
	if err := n.health(); err != nil {
		return err
	}
	return n.raw.Campaign()
}

func (n *Node) Step(packet Packet) error {
	if err := n.health(); err != nil {
		return err
	}
	m := packet.Message
	id := n.options.Identity.NodeID
	if packet.ClusterID != n.options.Identity.ClusterID || m.To != id || !voter(m.From) || m.From == id {
		return ErrPeer
	}
	if m.Type == raftpb.MsgSnap || m.Snapshot != nil {
		return n.stop(ErrSnapshot)
	}
	switch m.Type {
	case raftpb.MsgApp, raftpb.MsgAppResp, raftpb.MsgVote, raftpb.MsgVoteResp, raftpb.MsgPreVote, raftpb.MsgPreVoteResp,
		raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
	default:
		return fmt.Errorf("%w: unsupported message %s", ErrPeer, m.Type)
	}
	if m.Term == 0 || m.Term >= math.MaxUint64-1 || m.Index > limits.Entries || m.Commit > limits.Entries ||
		len(m.Entries) > limits.Entries || len(m.Responses) != 0 || m.Size() > limits.MessageBytes {
		return fmt.Errorf("%w: message exceeds bounds", ErrPeer)
	}
	if m.Type == raftpb.MsgApp {
		for i, e := range m.Entries {
			if e.Index != m.Index+uint64(i)+1 || e.Index > limits.Entries || e.Term == 0 || e.Term > m.Term ||
				len(e.Data) > limits.PayloadBytes {
				return fmt.Errorf("%w: invalid append entry", ErrPeer)
			}
			if err := validateEntry(e, n.options.Identity.ClusterID); err != nil {
				return fmt.Errorf("%w: %w", ErrPeer, err)
			}
		}
	}
	if err := n.raw.Step(m); err != nil {
		return err
	}
	return n.health()
}

func (n *Node) Status() Status {
	basic := n.raw.BasicStatus()
	hard := n.disk.HardState()
	last, _ := n.disk.LastIndex()
	return Status{
		ID: basic.ID, Term: basic.Term, Leader: basic.Lead, IsLeader: basic.RaftState == raft.StateLeader && n.stopped == nil,
		Last: last, Commit: hard.Commit, Applied: n.applied, Events: uint64(len(n.events)),
		Pending: len(n.operations), Stopped: n.stopped != nil,
	}
}

// AppliedEvent is diagnostic state for verification. Read is the operation
// that exposes a linearizable client result.
func (n *Node) AppliedEvent(offset uint64) (Event, bool) {
	if offset == 0 || offset > uint64(len(n.events)) {
		return Event{}, false
	}
	return n.events[offset-1], true
}

// Stop ends admission and resolves accepted operations with unknown outcomes.
func (n *Node) Stop() { n.stop(ErrStopped) }

func (n *Node) stop(cause error) error {
	if n.stopped == nil {
		n.stopped = fmt.Errorf("%w: %w", ErrStopped, cause)
		n.abandon(n.stopped)
	}
	return n.stopped
}

func (n *Node) health() error {
	if n.stopped != nil {
		return n.stopped
	}
	if n.view.snapshotRequested {
		return n.stop(ErrSnapshot)
	}
	return nil
}
