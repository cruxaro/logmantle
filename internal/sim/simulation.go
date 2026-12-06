package sim

import (
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	DefaultSteps = 4_000
	MaxSteps     = limits.SimSteps
	clusterID    = "simulation"
	nodePath     = "/node"
)

var errCrash = errors.New("scheduled process crash")

type Options struct {
	Scenario string
	Seed     uint64
	MaxSteps int
}

type Trace struct {
	Time      uint64 `json:"time"`
	Sequence  uint64 `json:"sequence"`
	Kind      string `json:"kind"`
	Node      uint64 `json:"node,omitempty"`
	Peer      uint64 `json:"peer,omitempty"`
	Index     uint64 `json:"index,omitempty"`
	Term      uint64 `json:"term,omitempty"`
	Operation int    `json:"operation,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

type Failure struct {
	Invariant string `json:"invariant"`
	Time      uint64 `json:"time"`
	Detail    string `json:"detail"`
	Reproduce string `json:"reproduce"`
}

type NodeState struct {
	ID            uint64 `json:"id"`
	Running       bool   `json:"running"`
	Corrupt       bool   `json:"corrupt,omitempty"`
	DurableCommit uint64 `json:"durable_commit"`
	DurableLast   uint64 `json:"durable_last"`
	Term          uint64 `json:"term"`
	Applied       uint64 `json:"applied"`
	Events        uint64 `json:"events"`
	Pending       int    `json:"pending"`
	Leader        uint64 `json:"leader,omitempty"`
}

type Report struct {
	Scenario string       `json:"scenario"`
	Seed     uint64       `json:"seed"`
	MaxSteps int          `json:"max_steps"`
	Steps    int          `json:"steps"`
	Checker  string       `json:"checker"`
	History  []Operation  `json:"history"`
	Trace    []Trace      `json:"trace"`
	Nodes    [3]NodeState `json:"nodes"`
	Failure  *Failure     `json:"failure,omitempty"`
}

func (r Report) Reproduce() string {
	return fmt.Sprintf("logmantle sim --scenario %s --seed %d --max-steps %d --json", r.Scenario, r.Seed, r.MaxSteps)
}

type crashPoint struct {
	phase  consensus.Phase
	commit uint64
}

type simulation struct {
	result                               Report
	now, order                           uint64
	calendar                             calendar
	random                               *rand.Rand
	nodes                                [4]*consensus.Node
	disks                                [4]*faultfs.FS
	started, corrupt                     [4]bool
	crashAt                              [4]crashPoint
	groups                               [4]uint8
	mode                                 networkMode
	queuedMessages                       int
	sent, dropped, duplicated, reordered int
	lastDelivery                         [4][4]int
	routeSends                           [4][4]int
	commits                              [4]uint64
	committed                            []raftpb.Entry
	lastStatus                           [4]consensus.Status
	reads                                [4]readWitness
	historyClock                         int64
	tickets                              []consensus.Ticket
}

func Run(options Options) (Report, error) {
	var run func(*simulation)
	for _, scenario := range scenarios {
		if scenario.name == options.Scenario {
			run = scenario.run
			break
		}
	}
	if run == nil {
		return Report{}, fmt.Errorf("unknown scenario %q", options.Scenario)
	}
	if options.MaxSteps < 1 || options.MaxSteps > MaxSteps {
		return Report{}, fmt.Errorf("max-steps must be between 1 and %d", MaxSteps)
	}
	s := &simulation{
		result: Report{Scenario: options.Scenario, Seed: options.Seed, MaxSteps: options.MaxSteps, Checker: "not-run",
			History: []Operation{}, Trace: []Trace{}},
		random: rand.New(rand.NewPCG(options.Seed, options.Seed^0x9e3779b97f4a7c15)),
	}
	for id := uint64(1); id <= 3; id++ {
		s.disks[id] = faultfs.New()
		s.schedule(0, Trace{Kind: "start", Node: id}, func() { s.open(id) })
	}
	s.settle()
	if s.result.Failure == nil {
		run(s)
	}
	if s.result.Failure == nil {
		s.result.Checker = checkHistory(s.result.History)
		switch s.result.Checker {
		case "illegal":
			s.fail("INV-11", "Porcupine rejected the operation history")
		case "inconclusive":
			s.fail("INV-11", "Porcupine was inconclusive within its execution bounds")
		}
	}
	return s.result, nil
}

func (s *simulation) open(id uint64) {
	n, err := consensus.Open(nodePath, consensus.Options{
		Identity: config.Config{ClusterID: clusterID, NodeID: id},
		FS:       s.disks[id], Transport: s, Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
		Boundary: func(phase consensus.Phase, status consensus.Status) error {
			kind := "persisted"
			if phase == consensus.AfterApply {
				kind = "applied"
			}
			s.record(Trace{Kind: kind, Node: id, Index: status.Commit, Term: status.Term,
				Detail: fmt.Sprintf("last=%d applied=%d", status.Last, status.Applied)})
			point := s.crashAt[id]
			if point.phase == phase && status.Commit >= point.commit {
				s.crashAt[id] = crashPoint{}
				s.record(Trace{Kind: "crash-boundary", Node: id, Index: status.Commit, Detail: kind})
				return errCrash
			}
			return nil
		},
	})
	if s.corrupt[id] {
		if !errors.Is(err, storage.ErrCorrupt) {
			s.fail("INV-06", "corrupt node %d did not fail closed: %v", id, err)
		} else {
			s.record(Trace{Kind: "corruption-rejected", Node: id, Detail: err.Error()})
		}
		return
	}
	if err != nil {
		s.fail("INV-05", "reopen node %d: %v", id, err)
		return
	}
	s.nodes[id], s.started[id] = n, true
}

func (s *simulation) crash(id uint64, power bool) {
	if n := s.nodes[id]; n != nil {
		s.lastStatus[id] = n.Status()
		n.Stop()
		s.nodes[id] = nil
	}
	if power {
		s.disks[id].PowerLoss()
	}
}

func (s *simulation) handle(id uint64, err error) {
	if err == nil {
		return
	}
	switch {
	case errors.Is(err, errCrash):
		s.crash(id, false)
	case errors.Is(err, faultfs.ErrInjected):
		s.record(Trace{Kind: "filesystem-failure", Node: id, Detail: err.Error()})
		s.crash(id, true)
	default:
		s.fail("INV-05", "node %d failed unexpectedly: %v", id, err)
	}
}

func (s *simulation) drain(id uint64, err error) {
	if err == nil {
		err = s.nodes[id].Drain()
	}
	s.handle(id, err)
}

func (s *simulation) restart(id uint64) {
	s.phase("restart", id, func() { s.open(id) })
}

func (s *simulation) powerOff(id uint64) {
	s.phase("power-loss", id, func() { s.crash(id, true) })
}

func (s *simulation) elect(id uint64) {
	for range consensus.ElectionTicks {
		s.phase("election-clock", id, func() {
			for member := uint64(1); member <= 3; member++ {
				n := s.nodes[member]
				if n != nil && !n.Status().IsLeader {
					s.drain(member, n.ControlledTick())
				}
			}
		})
	}
	s.phase("campaign", id, func() {
		n := s.nodes[id]
		if n == nil {
			s.fail("INV-07", "candidate %d is offline", id)
			return
		}
		s.drain(id, n.Campaign())
	})
	s.expect(s.nodes[id] != nil && s.nodes[id].Status().IsLeader, "INV-07", "node %d did not win its controlled campaign", id)
}

func (s *simulation) heartbeat(id uint64, ticks int) {
	for range ticks {
		s.phase("tick", id, func() {
			if n := s.nodes[id]; n != nil {
				s.drain(id, n.ControlledTick())
			}
		})
	}
}

func (s *simulation) expect(ok bool, id, detail string, args ...any) {
	if !ok {
		s.fail(id, detail, args...)
	}
}
