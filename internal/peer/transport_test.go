package peer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestAuthenticatedPeerFramingAndBackpressure(t *testing.T) {
	cfgs, ca := testkit.Configs(t, "peer-test")
	cfg := cfgs[1]
	cfg.Runtime.Queue = 1
	settings, _ := cfg.Node()
	transport, err := New(cfg.Identity(), settings)
	if err != nil {
		t.Fatal(err)
	}
	transport.Start(t.Context())
	t.Cleanup(transport.Close)
	heartbeat := raftpb.Message{From: 2, To: 1, Term: 2, Type: raftpb.MsgHeartbeat}
	data, err := heartbeat.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	makeCreds := func(files config.TLSFiles, serverID uint64) credentials.TransportCredentials {
		t.Helper()
		material, err := secure.Load(files)
		if err != nil {
			t.Fatal(err)
		}
		return credentials.NewTLS(material.Client(secure.PeerName(cfg.ClusterID, serverID)))
	}
	call := func(creds credentials.TransportCredentials, request *wire.PeerMessage) error {
		t.Helper()
		cc, err := grpc.NewClient("passthrough:///"+settings.PeerListen, grpc.WithTransportCredentials(creds))
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		_, err = wire.NewPeerClient(cc).Deliver(ctx, request)
		return err
	}
	valid := makeCreds(cfgs[2].Runtime.PeerTLS, 1)
	request := &wire.PeerMessage{ClusterId: cfg.ClusterID, SenderId: 2, DestinationId: 1, RaftMessage: data}
	if err := call(valid, request); err != nil {
		t.Fatalf("valid peer: %v", err)
	}
	if err := call(valid, request); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("saturated inbound queue: %v", err)
	}
	if packet := <-transport.Inbox(); packet.Message.From != 2 || packet.Message.Type != raftpb.MsgHeartbeat {
		t.Fatalf("bad admitted message: %+v", packet)
	}
	for _, test := range []struct {
		name  string
		frame *wire.PeerMessage
		want  codes.Code
	}{
		{"cluster", &wire.PeerMessage{ClusterId: "other", SenderId: 2, DestinationId: 1, RaftMessage: data}, codes.PermissionDenied},
		{"spoof", &wire.PeerMessage{ClusterId: cfg.ClusterID, SenderId: 3, DestinationId: 1, RaftMessage: data}, codes.PermissionDenied},
		{"wrong destination", &wire.PeerMessage{ClusterId: cfg.ClusterID, SenderId: 2, DestinationId: 3, RaftMessage: data}, codes.InvalidArgument},
		{"malformed", &wire.PeerMessage{ClusterId: cfg.ClusterID, SenderId: 2, DestinationId: 1, RaftMessage: []byte{0xff}}, codes.InvalidArgument},
		{"recursive field", &wire.PeerMessage{ClusterId: cfg.ClusterID, SenderId: 2, DestinationId: 1,
			RaftMessage: protowire.AppendBytes(protowire.AppendTag(append([]byte(nil), data...), 14, protowire.BytesType), data)}, codes.InvalidArgument},
		{"oversized", &wire.PeerMessage{ClusterId: cfg.ClusterID, SenderId: 2, DestinationId: 1, RaftMessage: make([]byte, WireBytes+1)}, codes.ResourceExhausted},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := call(valid, test.frame); status.Code(err) != test.want {
				t.Fatalf("got %v, want %s", err, test.want)
			}
		})
	}
	wrongCA := testkit.NewAuthority(t, "wrong").Issue(t, testkit.PeerCertificate(cfg.ClusterID, 2))
	wrongCA.CA = cfgs[2].Runtime.PeerTLS.CA
	expired := testkit.PeerCertificate(cfg.ClusterID, 2)
	expired.NotAfter = time.Now().Add(-time.Minute)
	for _, test := range []struct {
		name  string
		creds credentials.TransportCredentials
	}{
		{"plaintext", insecure.NewCredentials()},
		{"unknown CA", makeCreds(wrongCA, 1)},
		{"cross-cluster certificate", makeCreds(ca.Issue(t, testkit.PeerCertificate("other", 2)), 1)},
		{"expired certificate", makeCreds(ca.Issue(t, expired), 1)},
		{"wrong recipient", makeCreds(cfgs[2].Runtime.PeerTLS, 3)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := call(test.creds, request); status.Code(err) != codes.Unavailable {
				t.Fatalf("invalid transport: %v", err)
			}
		})
	}
}

func TestOutboundBackpressureIsRecoverable(t *testing.T) {
	cfgs, _ := testkit.Configs(t, "backpressure")
	cfg := cfgs[1]
	cfg.Runtime.Queue = 1
	settings, _ := cfg.Node()
	transport, err := New(cfg.Identity(), settings)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	p := consensus.Packet{ClusterID: cfg.ClusterID, Message: raftpb.Message{From: 1, To: 2, Term: 2, Type: raftpb.MsgHeartbeat}}
	if err := transport.Send(p); err != nil {
		t.Fatal(err)
	}
	if err := transport.Send(p); !errors.Is(err, consensus.ErrDelivery) {
		t.Fatalf("full route: %v", err)
	}
	if !transport.Unreachable(2) || transport.Unreachable(2) {
		t.Fatal("delivery feedback is not coalesced")
	}
	transport.Start(t.Context())
}
