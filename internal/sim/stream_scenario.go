package sim

import "github.com/orivstelq/logmantle/internal/consensus"

func streamMutations(s *simulation) {
	s.elect(1)
	call := func(op Operation) Operation {
		op.Node = 1
		op.Actor = "producer-owner"
		s.phase("stream-operation", 1, func() { s.invokeOperation(op, 1000) })
		return s.lastOperation()
	}
	produce := func(seq uint64, payload string) Operation {
		return call(Operation{Kind: "produce", Producer: "alpha", Sequence: seq, Payload: payload})
	}
	s.requireOffset(produce(1, "one"), 1)
	duplicate := produce(1, "one")
	s.requireOffset(duplicate, 1)
	s.expect(duplicate.Result != nil && duplicate.Result.Duplicate, "INV-15", "latest append retry did not keep its receipt")
	s.require(produce(1, "conflict"), rejected)
	s.require(produce(3, "gap"), rejected)
	s.require(call(Operation{Kind: "checkpoint", Group: "group", Offset: 1}), success)
	s.require(call(Operation{Kind: "checkpoint", Group: "group", Offset: 2}), rejected)
	got := call(Operation{Kind: "read-checkpoint", Group: "group"})
	s.require(got, success)
	s.expect(got.Result != nil && got.Result.Offset == 1, "INV-15", "checkpoint read lost its committed offset")
	s.phase("arm-stream-response-loss", 1, func() {
		s.crashAt[1] = crashPoint{phase: consensus.AfterApply, commit: s.nodes[1].Status().Commit + 1}
	})
	s.require(produce(2, "\x00two"), unknown)
	s.restart(1)
	s.elect(1)
	retry := produce(2, "\x00two")
	s.requireOffset(retry, 2)
	s.expect(retry.Result != nil && retry.Result.Duplicate, "INV-15", "retry after response loss allocated an offset")
	start := s.now + 1
	for range 2 {
		s.schedule(start, Trace{Kind: "concurrent-produce", Node: 1}, func() {
			s.invokeOperation(Operation{Node: 1, Actor: "producer-owner", Kind: "produce", Producer: "alpha", Sequence: 3, Payload: "three"}, 1000)
		})
	}
	s.settle()
	if count := len(s.result.History); count >= 2 {
		s.requireOffset(s.result.History[count-2], 3)
		s.requireOffset(s.result.History[count-1], 3)
	}
	page := call(Operation{Kind: "fetch", Offset: 2, Count: 1, Bytes: 128})
	s.require(page, success)
	s.expect(page.Result != nil && page.Result.Page != nil && page.Result.Page.NextOffset == 3, "INV-15", "fetch did not advance one record")
	s.requireReplicated(3)
}
