package consensus

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

const ElectionTicks = 10

var (
	ErrStopped  = errors.New("node stopped")
	ErrSnapshot = errors.New("Raft snapshots are unsupported")
	ErrDelivery = errors.New("recoverable peer delivery failure")
	ErrPeer     = errors.New("invalid Raft peer message")
)

type Packet struct {
	ClusterID string
	Message   raftpb.Message
}

// Transport queues immutable packets. It must not reenter a node from Send.
// ErrDelivery denotes a dropped packet. Other errors are internal failures.
type Transport interface {
	Send(Packet) error
}

type Phase uint8

const (
	AfterPersist Phase = iota + 1
	AfterApply
)

type Options struct {
	ObserveSync     func(time.Duration)
	Identity        config.Config
	RequireExisting bool
	FS              storage.FS
	Transport       Transport
	Logger          raft.Logger
	// Boundary is called at crash-injection points by the owning host.
	// A returned error stops Ready handling without advancing RawNode.
	Boundary func(Phase, Status) error
}

// FollowerProgress is the current leader's evidence of replication.
// Lag counts Raft entries, including no-ops, relative to its durable last
// index. Match is not the follower's application or commitment boundary.
type FollowerProgress struct {
	ID, Match, Lag uint64
}

type Status struct {
	MutationCapacity              bool
	StorageBytes, StorageSegments int
	ID, Term, Leader              uint64
	IsLeader                      bool
	Last, Commit, Applied         uint64
	Events                        uint64
	Pending                       int
	Stopped                       bool
	Followers                     [2]FollowerProgress `json:",omitzero"`
}

type Event struct {
	Index   uint64
	Payload string
}

// Node is single-owner. The host serializes Tick, Step, client calls and Drain.
// Ticket channels are receive-only and may be waited on from other goroutines.
type Node struct {
	raw                        *raft.RawNode
	disk                       *storage.Store
	view                       *raftStorage
	options                    Options
	applied                    uint64
	stream                     streamState
	operations                 map[uint64]*operation
	sequence, now              uint64
	stopped                    error
	queuedEntries, queuedBytes int
}

func Open(dir string, opts Options) (*Node, error) {
	if opts.Transport == nil {
		return nil, errors.New("consensus requires a message transport")
	}
	openStorage := storage.Open
	if opts.RequireExisting {
		openStorage = storage.OpenExisting
	}
	disk, err := openStorage(dir, storage.Options{FS: opts.FS, Identity: opts.Identity, ObserveSync: opts.ObserveSync})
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
	if err := ValidatePacket(packet, n.options.Identity); err != nil {
		if errors.Is(err, ErrSnapshot) {
			return n.stop(err)
		}
		return err
	}
	m := packet.Message
	basic := n.raw.BasicStatus()
	// The owner can only have released entries through the published view.
	// A fabricated higher match can make RawNode probe beyond the log. Do not
	// suppress a higher term response that must still fence this leader.
	if basic.RaftState == raft.StateLeader && m.Type == raftpb.MsgAppResp && !m.Reject && m.Term == basic.Term {
		last, _ := n.view.LastIndex()
		if m.Index > last {
			return fmt.Errorf("%w: append acknowledgment exceeds leader log", ErrPeer)
		}
	}
	if m.Type == raftpb.MsgHeartbeat && m.Term >= basic.Term {
		last, _ := n.view.LastIndex()
		if m.Commit > last {
			return fmt.Errorf("%w: heartbeat commit exceeds local log", ErrPeer)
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
	usage := n.disk.Usage()
	status := Status{
		MutationCapacity: n.hasMutationCapacity(limits.PayloadBytes + 32), ID: basic.ID, Term: basic.Term, Leader: basic.Lead, IsLeader: basic.RaftState == raft.StateLeader && n.stopped == nil,
		Last: last, StorageBytes: usage.Bytes, StorageSegments: usage.Segments, Commit: hard.Commit, Applied: n.applied, Events: uint64(len(n.stream.events)),
		Pending: len(n.operations), Stopped: n.stopped != nil,
	}
	if status.IsLeader {
		// Publish values only. HTTP readers must never access RawNode or a
		// mutable progress map, even as the node changes roles.
		n.raw.WithProgress(func(id uint64, _ raft.ProgressType, progress tracker.Progress) {
			if id == status.ID || !voter(id) {
				return
			}
			slot := id - 1
			if id > status.ID {
				slot--
			}
			status.Followers[slot] = FollowerProgress{ID: id, Match: progress.Match, Lag: last - progress.Match}
		})
	}
	return status
}

// AppliedEvent is diagnostic state for verification. Read is the operation
// that exposes a linearizable client result.
func (n *Node) AppliedEvent(offset uint64) (Event, bool) {
	if offset == 0 || offset > uint64(len(n.stream.events)) {
		return Event{}, false
	}
	return n.stream.events[offset-1], true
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

// ValidatePacket checks the static wire contract before the owner steps Raft.
func ValidatePacket(packet Packet, identity config.Config) error {
	m := packet.Message
	id := identity.NodeID
	if packet.ClusterID != identity.ClusterID || m.To != id || !voter(m.From) || m.From == id {
		return ErrPeer
	}
	if m.Type == raftpb.MsgSnap || m.Snapshot != nil {
		return ErrSnapshot
	}
	switch m.Type {
	case raftpb.MsgApp, raftpb.MsgAppResp, raftpb.MsgVote, raftpb.MsgVoteResp, raftpb.MsgPreVote, raftpb.MsgPreVoteResp,
		raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
	default:
		return fmt.Errorf("%w: unsupported message %s", ErrPeer, m.Type)
	}
	if m.Term == 0 || m.Term >= math.MaxUint64-1 || m.Index > limits.Entries || m.Commit > limits.Entries ||
		m.LogTerm > m.Term || m.RejectHint > limits.Entries || len(m.Context) > 16 ||
		len(m.Entries) > limits.Entries || len(m.Responses) != 0 || m.Size() > limits.MessageBytes {
		return fmt.Errorf("%w: message exceeds bounds", ErrPeer)
	}
	if m.Type != raftpb.MsgApp && len(m.Entries) != 0 {
		return ErrPeer
	}
	if m.Type == raftpb.MsgApp {
		prior := m.LogTerm
		for i, e := range m.Entries {
			if e.Index != m.Index+uint64(i)+1 || e.Index > limits.Entries || e.Term == 0 || e.Term < prior || e.Term > m.Term ||
				len(e.Data) > limits.PayloadBytes {
				return fmt.Errorf("%w: invalid append entry", ErrPeer)
			}
			prior = e.Term
			if err := validateEntry(e, identity.ClusterID); err != nil {
				return fmt.Errorf("%w: %w", ErrPeer, err)
			}
		}
	}
	return nil
}

func (n *Node) ReportUnreachable(id uint64) {
	if n.stopped == nil && voter(id) && id != n.options.Identity.NodeID {
		n.raw.ReportUnreachable(id)
	}
}
