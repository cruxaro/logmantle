package sim

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/storage/faultfs"
)

var scenarios = []struct {
	name string
	run  func(*simulation)
}{
	{"healthy", healthy},
	{"leader-before-quorum", leaderBeforeQuorum},
	{"leader-after-quorum", leaderAfterQuorum},
	{"leader-before-response", leaderBeforeResponse},
	{"minority-partition", minorityPartition},
	{"majority-partition", majorityPartition},
	{"partition-healing", partitionHealing},
	{"reordered-messages", reorderedMessages},
	{"duplicate-messages", duplicateMessages},
	{"conflicting-suffix", conflictingSuffix},
	{"repeated-crashes", repeatedCrashes},
	{"follower-sync-failure", followerSyncFailure},
	{"leader-sync-failure", leaderSyncFailure},
	{"torn-tail", tornTail},
	{"committed-corruption", committedCorruption},
	{"read-leadership-transition", readLeadershipTransition},
	{"quorum-restoration", quorumRestoration},
	{"concurrent-history", concurrentHistory},
	{"stream-mutations", streamMutations},
}

func Names() []string {
	names := make([]string, len(scenarios))
	for i, scenario := range scenarios {
		names[i] = scenario.name
	}
	return names
}

var (
	allLinks        = [4]uint8{}
	isolateLeader   = [4]uint8{0, 1, 0, 0}
	isolateFollower = [4]uint8{0, 0, 0, 1}
	noLinks         = [4]uint8{0, 1, 2, 3}
)

func healthy(s *simulation) {
	s.elect(1)
	s.require(s.append(1, "first"), success)
	s.require(s.append(1, "second"), success)
	s.requireValue(s.read(1, 1), "first")
	r := s.read(1, 3)
	s.require(r, success)
	s.expect(r.Result != nil && !r.Result.Found, "INV-03", "read beyond the committed tail returned an event")
	s.requireReplicated(2)
}

func leaderBeforeQuorum(s *simulation) {
	s.elect(1)
	s.partition(isolateLeader)
	s.require(s.append(1, "isolated"), pending)
	s.powerOff(1)
	s.require(s.lastOperation(), unknown)
	s.elect(2)
	s.requireOffset(s.append(2, "survivor"), 1)
	s.partition(allLinks)
	s.restart(1)
	s.heartbeat(2, 2)
	s.requireReplicated(1)
}

func leaderAfterQuorum(s *simulation) {
	s.elect(1)
	s.requireOffset(s.append(1, "acknowledged"), 1)
	s.powerOff(1)
	s.elect(2)
	s.requireValue(s.read(2, 1), "acknowledged")
	s.restart(1)
	s.heartbeat(2, 2)
	s.requireReplicated(1)
}

func leaderBeforeResponse(s *simulation) {
	s.elect(1)
	s.phase("arm-application-crash", 1, func() {
		s.crashAt[1] = crashPoint{phase: consensus.AfterApply, commit: s.nodes[1].Status().Commit + 1}
	})
	s.require(s.append(1, "committed response lost"), unknown)
	s.expect(s.nodes[1] == nil && s.result.Nodes[0].Events == 1, "INV-01", "leader did not crash after application")
	s.restart(1)
	s.elect(1)
	s.requireValue(s.read(1, 1), "committed response lost")
	s.requireReplicated(1)
}

func minorityPartition(s *simulation) {
	s.elect(1)
	s.partition(isolateFollower)
	s.requireOffset(s.append(1, "majority"), 1)
	s.requireValue(s.read(1, 1), "majority")
	s.expect(s.result.Nodes[2].Events == 0 && s.dropped > 0, "INV-03", "isolated follower saw the new event")
}

func majorityPartition(s *simulation) {
	s.elect(1)
	s.partition(isolateLeader)
	s.elect(2)
	s.require(s.append(1, "stale leader"), pending)
	s.requireOffset(s.append(2, "elected majority"), 1)
	s.requireValue(s.read(2, 1), "elected majority")
	s.expect(s.result.Nodes[0].Events == 0, "INV-07", "isolated former leader applied a new event")
}

func partitionHealing(s *simulation) {
	s.elect(1)
	s.partition(isolateFollower)
	s.require(s.append(1, "during split"), success)
	s.expect(s.result.Nodes[2].Events == 0, "INV-03", "isolated follower saw partitioned event")
	s.partition(allLinks)
	s.heartbeat(1, 3)
	s.requireReplicated(1)
	s.requireOffset(s.append(1, "after healing"), 2)
	s.requireReplicated(2)
}

func reorderedMessages(s *simulation) {
	s.elect(1)
	before := s.reordered
	s.mode.reorder, s.mode.dropNext = true, true
	start := s.now + 1
	for i := range 5 {
		s.schedule(start, Trace{Kind: "client-append", Node: 1}, func() {
			s.invoke(1, "append", fmt.Sprintf("delayed-%d", i), 0, 1000)
		})
	}
	s.settle()
	s.heartbeat(1, 3)
	for _, op := range s.result.History {
		s.require(op, success)
	}
	s.expect(s.reordered > before && s.dropped > 0, "INV-10", "scenario did not deliver reordered packets and drop a packet")
	s.requireReplicated(5)
}

func duplicateMessages(s *simulation) {
	s.elect(1)
	s.mode.duplicate = true
	s.requireOffset(s.append(1, "duplicated packets"), 1)
	s.requireValue(s.read(1, 1), "duplicated packets")
	s.expect(s.duplicated > 0, "INV-10", "scenario did not deliver duplicated packets")
	s.requireReplicated(1)
}

func conflictingSuffix(s *simulation) {
	s.elect(1)
	s.require(s.append(1, "prefix"), success)
	s.partition(isolateLeader)
	s.require(s.append(1, "old suffix"), pending)
	old := s.result.Nodes[0]
	s.expect(old.DurableLast == old.DurableCommit+1, "INV-02", "expected durable uncommitted suffix on node 1")
	s.elect(2)
	s.requireOffset(s.append(2, "new event"), 2)
	s.partition(allLinks)
	s.heartbeat(2, 3)
	if len(s.result.History) >= 2 {
		s.require(s.result.History[1], unknown)
	}
	s.requireReplicated(2)
	n := s.nodes[1]
	if n != nil {
		event, ok := n.AppliedEvent(2)
		s.expect(ok && event.Payload == "new event", "INV-02", "reconciled node kept the conflicting suffix")
	}
}

func repeatedCrashes(s *simulation) {
	s.elect(1)
	for i := range 6 {
		id := uint64(2 + i%2)
		s.powerOff(id)
		s.requireOffset(s.append(1, fmt.Sprintf("cycle-%d", i)), uint64(i+1))
		s.restart(id)
		s.heartbeat(1, 2)
		s.requireReplicated(uint64(i + 1))
	}
}

func followerSyncFailure(s *simulation) {
	s.elect(1)
	s.partition(isolateFollower)
	s.armSyncFailure(2)
	s.require(s.append(1, "follow retry"), pending)
	s.expect(s.nodes[2] == nil && s.result.Nodes[0].Events == 0, "INV-07", "follower failed to stop or leader acknowledged without quorum")
	s.restart(2)
	s.partition(allLinks)
	s.heartbeat(1, 3)
	s.require(s.lastOperation(), success)
	s.requireReplicated(1)
}

func leaderSyncFailure(s *simulation) {
	s.elect(1)
	s.armSyncFailure(1)
	messages := s.sent
	s.require(s.append(1, "unsynced leader"), unknown)
	s.expect(s.nodes[1] == nil && s.sent == messages, "INV-01", "leader released messages after a sync failure")
	s.elect(2)
	s.requireOffset(s.append(2, "new leader"), 1)
	s.restart(1)
	s.heartbeat(2, 2)
	s.requireReplicated(1)
}

func (s *simulation) armSyncFailure(id uint64) {
	s.phase("arm-file-sync-failure", id, func() {
		s.disks[id].Arm(faultfs.Fault{Operation: faultfs.FileSync, Prefix: "seg-"})
	})
}

func tornTail(s *simulation) {
	s.elect(1)
	s.require(s.append(1, "preserved"), success)
	s.powerOff(3)
	s.phase("inject-torn-tail", 3, func() {
		if err := s.mutateSegment(3, ""); err != nil {
			s.fail("INV-05", "inject torn tail: %v", err)
			return
		}
		r, err := storage.Inspect(nodePath, s.disks[3].DurableView())
		s.expect(err == nil && r.IncompleteTailBytes == 4, "INV-05", "missing torn-tail evidence: %+v, %v", r, err)
	})
	s.restart(3)
	r, err := storage.Inspect(nodePath, s.disks[3].DurableView())
	s.expect(err == nil && r.IncompleteTailBytes == 0, "INV-05", "failed to recover torn tail: %+v, %v", r, err)
	s.requireReplicated(1)
}

func committedCorruption(s *simulation) {
	s.elect(1)
	s.require(s.append(1, "known-good"), success)
	s.powerOff(3)
	s.phase("inject-committed-corruption", 3, func() {
		if err := s.mutateSegment(3, "known-good"); err != nil {
			s.fail("INV-06", "inject committed corruption: %v", err)
			return
		}
		s.corrupt[3] = true
	})
	s.restart(3)
	s.expect(s.nodes[3] == nil, "INV-06", "corrupted node started")
	s.requireOffset(s.append(1, "healthy quorum"), 2)
}

func (s *simulation) mutateSegment(id uint64, corruptPayload string) error {
	disk := s.disks[id]
	dir, err := disk.OpenFile(nodePath, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	files, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return err
	}
	var name string
	for _, f := range files {
		if strings.HasPrefix(f.Name(), "seg-") {
			if name != "" {
				return errors.New("scenario requires one active segment")
			}
			name = f.Name()
		}
	}
	if name == "" {
		return errors.New("active segment missing")
	}
	flags := os.O_RDWR
	if corruptPayload == "" {
		flags |= os.O_APPEND
	}
	f, err := disk.OpenFile(path.Join(nodePath, name), flags, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	data := []byte("LMR1")
	if corruptPayload != "" {
		info, err := f.Stat()
		if err != nil {
			return err
		}
		data = make([]byte, info.Size())
		if _, err := f.ReadAt(data, 0); err != nil {
			return err
		}
		index := bytes.Index(data, []byte(corruptPayload))
		if index < 0 {
			return errors.New("committed scenario payload missing")
		}
		data[index] ^= 1
	}
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}

func readLeadershipTransition(s *simulation) {
	s.elect(1)
	s.require(s.append(1, "before election"), success)
	s.partition(isolateLeader)
	s.phase("read-isolated-leader", 1, func() { s.invoke(1, "read", "", 1, 3) })
	s.require(s.lastOperation(), pending)
	s.elect(2)
	if len(s.result.History) >= 2 {
		s.require(s.result.History[1], unknown)
	}
	s.requireValue(s.read(2, 1), "before election")
	s.requireOffset(s.append(2, "new majority"), 2)
	s.partition(allLinks)
	s.heartbeat(2, 3)
	s.require(s.read(1, 2), rejected)
	s.requireValue(s.read(2, 2), "new majority")
}

func quorumRestoration(s *simulation) {
	s.elect(1)
	s.require(s.append(1, "durable before loss"), success)
	s.partition(noLinks)
	s.require(s.append(1, "no quorum"), pending)
	s.heartbeat(1, 2*consensus.ElectionTicks)
	s.require(s.lastOperation(), unknown)
	s.partition(allLinks)
	s.elect(2)
	s.requireValue(s.read(2, 1), "durable before loss")
	s.requireOffset(s.append(2, "quorum restored"), 2)
	s.requireReplicated(2)
}

func concurrentHistory(s *simulation) {
	s.elect(1)
	start := s.now + 1
	for i := range 5 {
		s.schedule(start+uint64(s.random.IntN(4)), Trace{Kind: "client-append", Node: 1}, func() {
			s.invoke(1, "append", fmt.Sprintf("concurrent-%d", i), 0, 1000)
		})
		s.schedule(start+uint64(s.random.IntN(7)), Trace{Kind: "client-read", Node: 1}, func() {
			s.invoke(1, "read", "", uint64(i+1), 1000)
		})
	}
	s.settle()
	for _, op := range s.result.History {
		s.require(op, success)
	}
	s.requireReplicated(5)
}

func (s *simulation) requireOffset(op Operation, offset uint64) {
	s.require(op, success)
	s.expect(op.Result != nil && op.Result.Offset == offset, "INV-04", "operation %d did not return offset %d", op.ID, offset)
}

func (s *simulation) requireValue(op Operation, value string) {
	s.require(op, success)
	s.expect(op.Result != nil && op.Result.Found && op.Result.Payload == value, "INV-08", "operation %d did not read %q", op.ID, value)
}

func (s *simulation) requireReplicated(events uint64) {
	for _, node := range s.result.Nodes {
		s.expect(node.Running && node.Events == events, "INV-05", "node %d has %d events after convergence, want %d", node.ID, node.Events, events)
	}
}
