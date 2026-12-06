// Package nodehost runs the process-time owner of a single consensus node.
package nodehost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync/atomic"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/peer"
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
	ctx   context.Context
	run   action
	reply chan accepted
}

type accepted struct {
	ticket consensus.Ticket
	err    error
}

type Host struct {
	inbox     chan request
	view      atomic.Pointer[consensus.Status]
	done      chan struct{}
	cancel    context.CancelFunc
	failure   error
	transport *peer.Transport
}

func Start(ctx context.Context, cfg config.Config) (*Host, error) {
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
	n, err := consensus.Open(r.DataDir, consensus.Options{
		Identity: cfg.Identity(), Transport: transport, RequireExisting: true, Logger: logger(),
	})
	if err != nil {
		stream.close()
		transport.Close()
		lock.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	h := &Host{
		inbox: make(chan request, limits.Operations), done: make(chan struct{}),
		cancel: cancel, transport: transport,
	}
	h.publish(n)
	transport.Start(ctx)
	stream.start(h)
	go func() {
		defer close(h.done)
		defer lock.Close()
		defer transport.Close()
		defer stream.close()
		defer cancel()
		h.failure = h.run(ctx, n, r.Tick(), stream.failures())
		n.Stop()
		h.publish(n)
	}()
	return h, nil
}

func logger() raft.Logger { return &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)} }

func (h *Host) run(ctx context.Context, n *consensus.Node, interval time.Duration, serviceFailure <-chan error) error {
	start := time.Now()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	clients := make(map[uint64]context.Context)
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
		case <-tick.C:
			for id := uint64(1); id <= 3; id++ {
				if h.transport.Unreachable(id) {
					n.ReportUnreachable(id)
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
				req.reply <- accepted{err: err}
				continue
			}
			deadline, _ := req.ctx.Deadline()
			deadlineTicks := uint64(max(time.Duration(0), deadline.Sub(start))/time.Millisecond) + 1
			ticket, rejection := req.run(n, deadlineTicks)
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
	h.view.Store(&v)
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
	return h.do(ctx, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Append(payload, deadline)
	})
}

func (h *Host) Read(ctx context.Context, offset uint64) (consensus.Result, error) {
	return h.do(ctx, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Read(offset, deadline)
	})
}

func (h *Host) do(ctx context.Context, run action) (consensus.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, OperationTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return consensus.Result{}, err
	}
	req := request{ctx: ctx, run: run, reply: make(chan accepted, 1)}
	select {
	case <-h.done:
		return consensus.Result{}, consensus.ErrStopped
	case h.inbox <- req:
	default:
		return consensus.Result{}, consensus.ErrCapacity
	}
	var admission accepted
	select {
	case admission = <-req.reply:
	case <-h.done:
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
