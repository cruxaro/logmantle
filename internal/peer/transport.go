// Package peer delivers authenticated, bounded Raft packets independently of the owner.
package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/rpcbound"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const WireBytes = limits.MessageBytes + 128

type route struct {
	conn   *grpc.ClientConn
	queue  chan *wire.PeerMessage
	failed atomic.Bool
	state  atomic.Int32
}

type Transport struct {
	wire.UnimplementedPeerServer
	authority secure.Material
	identity  config.Config
	listener  net.Listener
	server    *grpc.Server
	routes    [4]*route
	inbox     chan consensus.Packet
	timeout   time.Duration
	cancel    context.CancelFunc
	workers   sync.WaitGroup
	failure   chan error
	stopped   atomic.Bool
	drops     atomic.Uint64
}

func New(identity config.Config, settings config.Runtime) (*Transport, error) {
	material, err := secure.Load(settings.PeerTLS)
	if err != nil {
		return nil, err
	}
	name := secure.PeerName(identity.ClusterID, identity.NodeID)
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth} {
		if !secure.DNSIdentity(material.Certificate.Leaf, name, usage) {
			return nil, errors.New("local peer certificate does not identify the configured voter with both TLS usages")
		}
		if err := material.VerifyLocal(name, usage); err != nil {
			return nil, fmt.Errorf("verify local peer certificate: %w", err)
		}
	}
	l, err := net.Listen("tcp", settings.PeerListen)
	if err != nil {
		return nil, fmt.Errorf("bind peer listener: %w", err)
	}
	t := &Transport{
		authority: material, identity: identity, listener: rpcbound.Limit(l, settings.Connections),
		inbox: make(chan consensus.Packet, settings.Queue), timeout: settings.PeerTimeout(),
		failure: make(chan error, 1),
	}
	serverTLS := material.Server()
	serverTLS.VerifyConnection = func(state tls.ConnectionState) error {
		for id := uint64(1); id <= 3; id++ {
			if id != identity.NodeID && secure.DNSIdentity(state.PeerCertificates[0], secure.PeerName(identity.ClusterID, id), x509.ExtKeyUsageClientAuth) {
				return nil
			}
		}
		return errors.New("unexpected peer certificate identity")
	}
	t.server = rpcbound.Server(serverTLS, WireBytes, 128, 2)
	wire.RegisterPeerServer(t.server, t)
	for _, peer := range settings.Peers {
		if peer.ID == identity.NodeID {
			continue
		}
		creds := credentials.NewTLS(material.Client(secure.PeerName(identity.ClusterID, peer.ID)))
		conn, err := grpc.NewClient("passthrough:///"+peer.Address, grpc.WithTransportCredentials(creds),
			grpc.WithDisableServiceConfig(), grpc.WithDisableRetry(), grpc.WithDisableHealthCheck(),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
				MinConnectTimeout: settings.PeerTimeout(),
			}), grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(WireBytes), grpc.MaxCallRecvMsgSize(128)))
		if err != nil {
			t.Close()
			return nil, err
		}
		t.routes[peer.ID] = &route{conn: conn, queue: make(chan *wire.PeerMessage, settings.Queue)}
	}
	return t, nil
}

func (t *Transport) Start(ctx context.Context) {
	ctx, t.cancel = context.WithCancel(ctx)
	t.workers.Go(func() {
		if err := t.server.Serve(t.listener); err != nil && !t.stopped.Load() {
			t.failure <- fmt.Errorf("serve peers: %w", err)
		}
	})
	for _, r := range t.routes {
		if r != nil {
			t.workers.Go(func() { t.deliver(ctx, r) })
		}
	}
}

func (t *Transport) Send(packet consensus.Packet) error {
	m := packet.Message
	if packet.ClusterID != t.identity.ClusterID || m.From != t.identity.NodeID || m.To < 1 || m.To > 3 ||
		t.routes[m.To] == nil || m.Size() > limits.MessageBytes {
		return errors.New("invalid local peer frame")
	}
	frame := t.routes[m.To]
	if t.stopped.Load() || len(frame.queue) == cap(frame.queue) {
		t.drop(frame)
		return consensus.ErrDelivery
	}
	data, err := m.Marshal()
	if err != nil {
		return fmt.Errorf("marshal local Raft packet: %w", err)
	}
	message := &wire.PeerMessage{ClusterId: packet.ClusterID, SenderId: m.From, DestinationId: m.To, RaftMessage: data}
	select {
	case frame.queue <- message:
		return nil
	default:
		t.drop(frame)
		return consensus.ErrDelivery
	}
}

func (t *Transport) drop(r *route) {
	t.drops.Add(1)
	r.failed.Store(true)
	r.state.Store(2)
}

func (t *Transport) deliver(ctx context.Context, r *route) {
	client := wire.NewPeerClient(r.conn)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case msg := <-r.queue:
			call, cancel := context.WithTimeout(ctx, t.timeout)
			_, err := client.Deliver(call, msg)
			cancel()
			if err != nil {
				t.drop(r)
			} else {
				r.state.Store(1)
			}
		}
	}
}

func (t *Transport) Deliver(ctx context.Context, frame *wire.PeerMessage) (*wire.PeerAccepted, error) {
	state, ok := rpcbound.TLSState(ctx)
	id := frame.GetSenderId()
	if !ok || frame.GetClusterId() != t.identity.ClusterID || id < 1 || id > 3 || id == t.identity.NodeID ||
		!secure.DNSIdentity(state.PeerCertificates[0], secure.PeerName(t.identity.ClusterID, id), x509.ExtKeyUsageClientAuth) {
		return nil, status.Error(codes.PermissionDenied, "peer identity does not match the authenticated voter")
	}
	data := frame.GetRaftMessage()
	if frame.GetDestinationId() != t.identity.NodeID || len(data) == 0 || len(data) > limits.MessageBytes || len(frame.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid peer frame")
	}
	var m raftpb.Message
	if err := decodeMessage(data, &m); err != nil || m.From != id || m.To != frame.GetDestinationId() {
		return nil, status.Error(codes.InvalidArgument, "invalid Raft message encoding")
	}
	packet := consensus.Packet{ClusterID: frame.GetClusterId(), Message: m}
	if err := consensus.ValidatePacket(packet, t.identity); err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid Raft message")
	}
	if t.stopped.Load() || ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "peer is stopping or request expired")
	}
	select {
	case t.inbox <- packet:
		return &wire.PeerAccepted{}, nil
	default:
		t.drops.Add(1)
		return nil, status.Error(codes.ResourceExhausted, "peer inbox is full")
	}
}

func (t *Transport) Inbox() <-chan consensus.Packet { return t.inbox }
func (t *Transport) Failure() <-chan error          { return t.failure }
func (t *Transport) Unreachable(id uint64) bool {
	return t.routes[id] != nil && t.routes[id].failed.Swap(false)
}

type Stats struct {
	States           [4]int32
	Failures         uint64
	Queued, Capacity int
}

func (t *Transport) Stats() Stats {
	s := Stats{Failures: t.drops.Load(), Queued: len(t.inbox), Capacity: cap(t.inbox)}
	for id, r := range t.routes {
		if r != nil {
			s.States[id] = r.state.Load()
			s.Queued += len(r.queue)
			s.Capacity += cap(r.queue)
		}
	}
	return s
}

func (t *Transport) Close() {
	t.stopped.Store(true)
	if t.cancel != nil {
		t.cancel()
	}
	t.server.Stop()
	t.listener.Close()
	for _, r := range t.routes {
		if r != nil {
			r.conn.Close()
		}
	}
	t.workers.Wait()
}

func (t *Transport) SeparateAuthority(material secure.Material) bool {
	return t.authority.Disjoint(material)
}
