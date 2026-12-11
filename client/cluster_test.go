package client_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/client"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// The fixture forwards to the elected voter and discards the receipt after
// commitment, exercising an ambiguous transport error at the public boundary.
type lostReceipt struct {
	wire.UnimplementedStreamServer
	upstream *client.Client
	calls    atomic.Uint32
}

func (s *lostReceipt) Append(ctx context.Context, in *wire.AppendRequest) (*wire.AppendReply, error) {
	s.calls.Add(1)
	if _, err := s.upstream.Append(ctx, in.Producer, in.Sequence, in.Payload); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.Unavailable, "receipt unavailable")
}

func TestThreeVoterClientRecovery(t *testing.T) {
	const cluster = "client-test"
	cfg, cert, _ := testkit.StreamConfigs(t, cluster)
	var hosts [4]*nodehost.Host
	var clients [4]*client.Client
	for id := uint64(1); id <= 3; id++ {
		if err := nodehost.Initialize(cfg[id]); err != nil {
			t.Fatal(err)
		}
		h, err := nodehost.Start(t.Context(), cfg[id])
		if err != nil {
			t.Fatal(err)
		}
		hosts[id] = h
		t.Cleanup(func() {
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Error(err)
			}
		})
		c, err := client.New(client.Config{Address: cfg[id].Runtime.ClientListen, ClusterID: cluster, VoterID: id,
			CAFile: cert.CA, CertFile: cert.Cert, KeyFile: cert.Key})
		if err != nil {
			t.Fatal(err)
		}
		clients[id] = c
		t.Cleanup(func() {
			if err := c.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	leader := func(prevCommit uint64) uint64 {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			for id := uint64(1); id <= 3; id++ {
				h := hosts[id]
				if h == nil {
					continue
				}
				state := h.Status()
				if state.IsLeader && state.Applied > prevCommit {
					allAgree := true
					for _, f := range hosts {
						if f != nil && f.Status().Leader != id {
							allAgree = false
						}
					}
					if allAgree {
						return id
					}
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("no committed leader")
		return 0
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	id := leader(3)
	data := []byte{0, 255, 0, 128}
	follower := id%3 + 1
	_, err := clients[follower].Append(ctx, "images", 1, data)
	var failure *client.Error
	if !errors.As(err, &failure) || failure.Kind != client.NotLeader || failure.LeaderID != id {
		t.Fatalf("follower did not return correct hint: %v", err)
	}
	c := clients[id]
	r, err := c.Append(ctx, "images", 1, data)
	if err != nil || r.Offset != 1 || r.Duplicate {
		t.Fatalf("first append: %v, %v", r, err)
	}
	_, err = c.Append(ctx, "images", 1, []byte("differs"))
	if !errors.As(err, &failure) || failure.Kind != client.RetryConflict {
		t.Fatalf("conflicting retry: %v", err)
	}
	checkpoint, err := c.ReadCheckpoint(ctx, "verify")
	if err != nil || checkpoint != 0 {
		t.Fatalf("initial checkpoint: %d, %v", checkpoint, err)
	}
	page, err := c.Fetch(ctx, 1, client.FetchOptions{MaxRecords: 1})
	if err != nil || len(page.Events) != 1 || page.HighWater != 1 || page.NextOffset != 2 || !bytes.Equal(page.Events[0].Payload, data) {
		t.Fatalf("initial page: %v, %v", page, err)
	}
	if err := c.CommitCheckpoint(ctx, "verify", 1); err != nil {
		t.Fatal(err)
	}
	// A separate loopback TLS listener uses the fixture voter's identity.
	m, err := secure.Load(*cfg[id].Runtime.ClientTLS)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(m.Server())))
	lost := &lostReceipt{upstream: c}
	wire.RegisterStreamServer(server, lost)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(l) }()
	t.Cleanup(func() { server.Stop(); <-done })
	probeCfg := client.Config{Address: l.Addr().String(), ClusterID: cluster, VoterID: id, CAFile: cert.CA, CertFile: cert.Cert, KeyFile: cert.Key}
	probe, err := client.New(probeCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	_, err = probe.Append(ctx, "camera", 1, data)
	if !errors.As(err, &failure) || failure.Kind != client.UnknownMutation || lost.calls.Load() != 1 {
		t.Fatalf("lost response: %v, attempts %d", err, lost.calls.Load())
	}

	// The same CA signed both voter certificates. Wrong destination binding
	// must still prevent the server method from being called.
	probeCfg.VoterID = follower
	wrongVoter, err := client.New(probeCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer wrongVoter.Close()
	_, err = wrongVoter.Append(ctx, "untrusted", 1, nil)
	if err == nil || lost.calls.Load() != 1 {
		t.Fatalf("wrong voter accepted: %v", err)
	}
	commit := hosts[id].Status().Commit
	hosts[id].Stop()
	if err := hosts[id].Wait(); err != nil {
		t.Fatal(err)
	}
	hosts[id] = nil
	c = clients[leader(commit)]
	r, err = c.Append(ctx, "images", 1, data)
	if err != nil || r.Offset != 1 || !r.Duplicate {
		t.Fatalf("retry after election: %v %v", r, err)
	}
	r, err = c.Append(ctx, "camera", 1, data)
	if err != nil || r.Offset != 2 || !r.Duplicate {
		t.Fatalf("ambiguous receipt resolution: %v, %v", r, err)
	}
	checkpoint, err = c.ReadCheckpoint(ctx, "verify")
	if err != nil || checkpoint != 1 {
		t.Fatalf("checkpoint after election: %d, %v", checkpoint, err)
	}
	page, err = c.Fetch(ctx, checkpoint+1, client.FetchOptions{})
	if err != nil || page.HighWater != 2 || page.NextOffset != 3 || len(page.Events) != 1 || page.Events[0].Offset != 2 {
		t.Fatalf("read after checkpoint: %v, %v", page, err)
	}
}
