// Package nodehost runs the process-time owner of a single consensus node.
package nodehost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/peer"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3"
)

const OperationTimeout = 5 * time.Second

type initTransport struct{}

func (initTransport) Send(consensus.Packet) error {
	return errors.New("bootstrap unexpectedly emitted a peer packet")
}

// Initialize creates the fixed bootstrap prefix in a new or empty directory.
// The normal Start path always requires a published nonempty log.
func Initialize(cfg config.Config) error {
	r, err := cfg.Node()
	if err != nil {
		return err
	}
	if err := os.Mkdir(r.DataDir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("create data directory: %w", err)
	}
	lock, err := LockDirectory(r.DataDir)
	if err != nil {
		return err
	}
	defer lock.Close()
	files, err := lock.ReadDir(1)
	if len(files) != 0 {
		return errors.New("initialization requires an empty data directory")
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	n, err := consensus.Open(r.DataDir, consensus.Options{Identity: cfg.Identity(), Transport: initTransport{}, Logger: logger()})
	if err != nil {
		return err
	}
	n.Stop()
	return nil
}

type action func(*consensus.Node, uint64) (consensus.Ticket, error)

type request struct {
	ctx      context.Context
	run      action
	reply    chan accepted
	mutation bool
}

type accepted struct {
	ticket consensus.Ticket
	err    error
}

type Host struct {
	closing       chan struct{}
	metrics       *nodeMetrics
	log           *slog.Logger
	streamEnabled bool
	inbox         chan request
	view          atomic.Pointer[consensus.Status]
	done          chan struct{}
	cancel        context.CancelFunc
	failure       error
	transport     *peer.Transport
}

func Start(ctx context.Context, cfg config.Config) (*Host, error) {
	return StartLogged(ctx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
}

func StartLogged(ctx context.Context, cfg config.Config, events *slog.Logger) (*Host, error) {

	r, err := cfg.Node()
	if err != nil {
		return nil, err
	}
	lock, err := LockDirectory(r.DataDir)
	if err != nil {
		return nil, err
	}
	transport, err := peer.New(cfg.Identity(), r)
	if err != nil {
		lock.Close()
		return nil, err
	}
	stream, err := prepareStream(cfg.Identity(), r, transport)
	if err != nil {
		transport.Close()
		lock.Close()
		return nil, err
	}
	operator, err := prepareOperator(r.OperatorListen)
	if err != nil {
		stream.close()
		transport.Close()
		lock.Close()
		return nil, err
	}
	metrics := newMetrics()
	n, err := consensus.Open(r.DataDir, consensus.Options{
		ObserveSync: func(elapsed time.Duration) { metrics.sync.Observe(elapsed.Seconds()) },
		Identity:    cfg.Identity(), Transport: transport, RequireExisting: true, Logger: logger(),
	})
	if err != nil {
		operator.close()
		stream.close()
		transport.Close()
		lock.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	h := &Host{
		inbox: make(chan request, limits.Operations), done: make(chan struct{}),
		cancel: cancel, transport: transport, closing: make(chan struct{}), metrics: metrics, log: events, streamEnabled: stream != nil,
	}
	h.publish(n)
	metrics.attach(h)
	transport.Start(ctx)
	stream.start(h)
	operator.start(h)
	h.log.Info("node_started", "node", cfg.NodeID, "stream_enabled", stream != nil)
	go func() {
		defer close(h.done)
		defer lock.Close()
		defer transport.Close()
		defer stream.close()
		defer operator.close()
		defer cancel()
		h.failure = h.run(ctx, n, r.Tick(), stream.failures(), operator.failure)
		close(h.closing)
		if h.failure != nil {
			h.metrics.fatal.Inc()
			kind := "runtime"
			if errors.Is(h.failure, storage.ErrFailed) || errors.Is(h.failure, storage.ErrLimit) {
				kind = "storage"
			}
			h.log.Error("node_failure", "node", cfg.NodeID, "component", kind, "pending", n.Status().Pending)
		}
		h.log.Info("node_stopping", "node", cfg.NodeID, "pending", n.Status().Pending)
		n.Stop()
		h.publish(n)
	}()
	return h, nil
}

func logger() raft.Logger { return &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)} }

func (h *Host) run(ctx context.Context, n *consensus.Node, interval time.Duration, serviceFailure, operatorFailure <-chan error) error {
	start := time.Now()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	clients := make(map[uint64]context.Context)
	var peerStates [4]int32
	var lastLog [4]uint64
	for ctx.Err() == nil {
		now := uint64(time.Since(start) / time.Millisecond)
		if err := n.Elapse(now); err != nil {
			return err
		}
		for id, client := range clients {
			if client.Err() != nil {
				n.Cancel(id)
				delete(clients, id)
			} else if !n.Tracking(id) {
				delete(clients, id)
			}
		}
		var err error
		select {
		case <-ctx.Done():
			return nil
		case failure := <-h.transport.Failure():
			return failure
		case failure := <-serviceFailure:
			return failure
		case failure := <-operatorFailure:
			return failure
		case <-tick.C:
			stats := h.transport.Stats()
			for id := uint64(1); id <= 3; id++ {
				if h.transport.Unreachable(id) {
					n.ReportUnreachable(id)
				}
				if state := stats.States[id]; state != peerStates[id] && (lastLog[id] == 0 || now >= lastLog[id]+1000) {
					h.log.Info("peer_delivery_changed", "node", h.Status().ID, "peer", id, "reachable", state == 1)
					peerStates[id], lastLog[id] = state, now
				}
			}
			err = n.Tick()
		case packet := <-h.transport.Inbox():
			err = n.Step(packet)
			if errors.Is(err, consensus.ErrPeer) {
				err = nil
			}
		case req := <-h.inbox:
			if err := req.ctx.Err(); err != nil {
				if req.mutation {
					h.metrics.admission.WithLabelValues("rejected").Inc()
				}
				req.reply <- accepted{err: err}
				continue
			}
			deadline, _ := req.ctx.Deadline()
			deadlineTicks := uint64(max(time.Duration(0), deadline.Sub(start))/time.Millisecond) + 1
			ticket, rejection := req.run(n, deadlineTicks)
			if req.mutation {
				outcome := "admitted"
				if rejection != nil {
					outcome = "rejected"
				}
				h.metrics.admission.WithLabelValues(outcome).Inc()
			}
			if rejection == nil {
				clients[ticket.ID] = req.ctx
			}
			req.reply <- accepted{ticket: ticket, err: rejection}
		}
		if err != nil {
			return err
		}
		if err := n.Drain(); err != nil {
			return err
		}
		h.publish(n)
	}
	return nil
}

func (h *Host) publish(n *consensus.Node) {
	v := n.Status()
	old := h.view.Swap(&v)
	if old != nil && !v.Stopped && (old.Term != v.Term || old.Leader != v.Leader || old.IsLeader != v.IsLeader) {
		h.log.Info("leadership_changed", "node", v.ID, "term", v.Term, "leader", v.Leader, "is_leader", v.IsLeader)
	}
}

func (h *Host) Status() consensus.Status { return *h.view.Load() }
func (h *Host) PeerStats() peer.Stats    { return h.transport.Stats() }
func (h *Host) Stop()                    { h.cancel() }
func (h *Host) Done() <-chan struct{}    { return h.done }
func (h *Host) Wait() error {
	<-h.done
	return h.failure
}

func (h *Host) Append(ctx context.Context, payload string) (consensus.Result, error) {
	return h.do(ctx, true, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Append(payload, deadline)
	})
}

func (h *Host) Read(ctx context.Context, offset uint64) (consensus.Result, error) {
	return h.do(ctx, false, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Read(offset, deadline)
	})
}

func (h *Host) do(ctx context.Context, mutation bool, run action) (consensus.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, OperationTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return consensus.Result{}, err
	}
	req := request{ctx: ctx, run: run, mutation: mutation, reply: make(chan accepted, 1)}
	select {
	case <-h.closing:
		return consensus.Result{}, consensus.ErrStopped
	case h.inbox <- req:
	default:
		if mutation {
			h.metrics.admission.WithLabelValues("rejected").Inc()
		}
		return consensus.Result{}, consensus.ErrCapacity
	}
	var admission accepted
	select {
	case admission = <-req.reply:
	case <-h.closing:
		return consensus.Result{}, fmt.Errorf("%w: %w", consensus.ErrUnknown, consensus.ErrStopped)
	case <-ctx.Done():
		return consensus.Result{}, fmt.Errorf("%w: %w", consensus.ErrUnknown, ctx.Err())
	}
	if admission.err != nil {
		return consensus.Result{}, admission.err
	}
	select {
	case result := <-admission.ticket.Done:
		return result, result.Err
	case <-ctx.Done():
		return consensus.Result{}, fmt.Errorf("%w: %w", consensus.ErrUnknown, ctx.Err())
	}
}
