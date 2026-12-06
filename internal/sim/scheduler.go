package sim

import (
	"container/heap"
	"fmt"

	"github.com/orivstelq/logmantle/internal/limits"
)

type scheduled struct {
	at, order uint64
	trace     Trace
	run       func()
}

type calendar []scheduled

func (c calendar) Len() int { return len(c) }
func (c calendar) Less(i, j int) bool {
	return c[i].at < c[j].at || c[i].at == c[j].at && c[i].order < c[j].order
}
func (c calendar) Swap(i, j int) { c[i], c[j] = c[j], c[i] }
func (c *calendar) Push(e any)   { *c = append(*c, e.(scheduled)) }
func (c *calendar) Pop() any {
	last := len(*c) - 1
	e := (*c)[last]
	(*c)[last] = scheduled{}
	*c = (*c)[:last]
	return e
}

func (s *simulation) schedule(at uint64, trace Trace, run func()) bool {
	if s.result.Failure != nil {
		return false
	}
	if at < s.now || s.order >= uint64(s.result.MaxSteps) {
		s.fail("INV-09", "scheduler exceeded its %d-transition limit", s.result.MaxSteps)
		return false
	}
	s.order++
	heap.Push(&s.calendar, scheduled{at: at, order: s.order, trace: trace, run: run})
	return true
}

func (s *simulation) record(trace Trace) {
	if s.result.Failure != nil {
		return
	}
	if len(s.result.Trace) >= 8*s.result.MaxSteps {
		s.fail("INV-09", "normalized trace limit exceeded")
		return
	}
	trace.Time, trace.Sequence = s.now, uint64(len(s.result.Trace)+1)
	s.result.Trace = append(s.result.Trace, trace)
}

func (s *simulation) settle() {
	for len(s.calendar) != 0 && s.result.Failure == nil {
		e := heap.Pop(&s.calendar).(scheduled)
		s.now = e.at
		s.result.Steps++
		s.record(e.trace)
		for id := uint64(1); id <= 3; id++ {
			if n := s.nodes[id]; n != nil {
				if err := n.Elapse(s.now); err != nil {
					s.fail("INV-10", "node %d logical clock: %v", id, err)
				}
			}
		}
		if s.result.Failure == nil {
			e.run()
		}
		if len(s.calendar) > s.result.MaxSteps || s.queuedMessages < 0 || s.queuedMessages > limits.Messages {
			s.fail("INV-09", "scheduler or message queue exceeded bounds")
		}
		s.observe()
	}
}

func (s *simulation) phase(kind string, node uint64, run func()) {
	if s.schedule(s.now+1, Trace{Kind: kind, Node: node}, run) {
		s.settle()
	}
}

func (s *simulation) fail(id, format string, args ...any) {
	if s.result.Failure == nil {
		s.result.Failure = &Failure{Invariant: id, Time: s.now, Detail: fmt.Sprintf(format, args...), Reproduce: s.result.Reproduce()}
	}
}
