package nodehost

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestNetworkStreamOperations(t *testing.T) {
	cfgs, author, other := testkit.StreamConfigs(t, "stream-test")
	var nodes [4]*Host
	var clients [4]*streamclient.Client
	start := func(id uint64) {
		t.Helper()
		n, err := Start(t.Context(), cfgs[id])
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
		t.Cleanup(func() {
			n.Stop()
			if err := n.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	for id := uint64(1); id <= 3; id++ {
		if err := Initialize(cfgs[id]); err != nil {
			t.Fatal(err)
		}
		start(id)
		c, err := streamclient.Dial(cfgs[id].Runtime.ClientListen, "stream-test", id, author)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		clients[id] = c
	}
	var leader uint64
	elect := func(after uint64) {
		wait(t, func() bool {
			for id := uint64(1); id <= 3; id++ {
				if nodes[id] != nil {
					s := nodes[id].Status()
					if s.IsLeader && s.Commit > after {
						leader = id
						return true
					}
				}
			}
			return false
		})
	}
	elect(3)
	binary := []byte{0, 255, 128, 31}
	one := &wire.AppendRequest{Producer: "first", Sequence: 1, Payload: binary}
	for _, dup := range []bool{false, true} {
		r, err := clients[leader].Append(t.Context(), one)
		if err != nil || r.Offset != 1 || r.Duplicate != dup {
			t.Fatalf("initial append/retry: %v %v", r, err)
		}
	}
	expectCode := func(err error, want codes.Code) {
		t.Helper()
		if status.Code(err) != want {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	_, err := clients[leader].Append(t.Context(), &wire.AppendRequest{Producer: "first", Sequence: 1, Payload: []byte("conflict")})
	expectCode(err, codes.AlreadyExists)
	_, err = clients[leader].Append(t.Context(), &wire.AppendRequest{Producer: "first", Sequence: 3})
	expectCode(err, codes.FailedPrecondition)
	_, err = clients[leader].Append(t.Context(), &wire.AppendRequest{Producer: "bad/owner", Sequence: 1})
	expectCode(err, codes.InvalidArgument)
	follower := leader%3 + 1
	_, err = clients[follower].Append(t.Context(), one)
	expectCode(err, codes.FailedPrecondition)
	if s, _ := status.FromError(err); len(s.Details()) != 1 {
		t.Fatalf("missing leader detail: %v", s)
	}
	results := make(chan *wire.AppendReply, 2)
	for range 2 {
		go func() {
			r, err := clients[leader].Append(t.Context(), &wire.AppendRequest{Producer: "first", Sequence: 2, Payload: []byte("two")})
			if err != nil {
				t.Error(err)
			}
			results <- r
		}()
	}
	a, b := <-results, <-results
	if a == nil || b == nil || a.Offset != 2 || b.Offset != 2 || a.Duplicate == b.Duplicate {
		t.Fatalf("concurrent duplicate: %v %v", a, b)
	}
	_, err = clients[leader].Append(t.Context(), one)
	expectCode(err, codes.FailedPrecondition)
	page, err := clients[leader].Fetch(t.Context(), &wire.FetchRequest{Offset: 1, MaxRecords: 1, MaxBytes: 32})
	if err != nil || page.HighWater != 2 || page.NextOffset != 2 || len(page.Events) != 1 || !bytes.Equal(page.Events[0].Payload, binary) || proto.Size(page) > 32 {
		t.Fatalf("fetch: %v %v", page, err)
	}
	page, err = clients[leader].Fetch(t.Context(), &wire.FetchRequest{Offset: 3})
	if err != nil || len(page.Events) != 0 || page.NextOffset != 3 {
		t.Fatalf("tail: %v %v", page, err)
	}
	_, err = clients[leader].Fetch(t.Context(), &wire.FetchRequest{Offset: 4})
	expectCode(err, codes.OutOfRange)
	for _, offset := range []uint64{0, 1, 1} {
		cp, err := clients[leader].CommitCheckpoint(t.Context(), &wire.CommitCheckpointRequest{Group: "reader-group", Offset: offset})
		if err != nil || cp.Offset != offset {
			t.Fatalf("checkpoint: %v %v", cp, err)
		}
	}
	for _, offset := range []uint64{0, 3} {
		_, err := clients[leader].CommitCheckpoint(t.Context(), &wire.CommitCheckpointRequest{Group: "reader-group", Offset: offset})
		expectCode(err, codes.FailedPrecondition)
	}
	alternate, err := streamclient.Dial(cfgs[leader].Runtime.ClientListen, "stream-test", leader, other)
	if err != nil {
		t.Fatal(err)
	}
	defer alternate.Close()
	cp, err := alternate.ReadCheckpoint(t.Context(), &wire.ReadCheckpointRequest{Group: "reader-group"})
	if err != nil || cp.Offset != 0 {
		t.Fatalf("namespaced checkpoint: %v %v", cp, err)
	}
	prior := leader
	commit := nodes[prior].Status().Commit
	nodes[prior].Stop()
	if err := nodes[prior].Wait(); err != nil {
		t.Fatal(err)
	}
	nodes[prior] = nil
	elect(commit)
	retry, err := clients[leader].Append(t.Context(), &wire.AppendRequest{Producer: "first", Sequence: 2, Payload: []byte("two")})
	if err != nil || retry.Offset != 2 || !retry.Duplicate {
		t.Fatalf("retry after failover: %v %v", retry, err)
	}
	start(prior)
	wait(t, func() bool { return nodes[prior].Status().Events == 2 })
	cp, err = clients[leader].ReadCheckpoint(t.Context(), &wire.ReadCheckpointRequest{Group: "reader-group"})
	if err != nil || cp.Offset != 1 {
		t.Fatalf("checkpoint after failover: %v %v", cp, err)
	}
	type committed struct {
		value  string
		result *wire.AppendReply
	}
	commits := make(chan committed, 2)
	for _, value := range []string{"producer-a", "producer-b"} {
		go func() {
			result, err := clients[leader].Append(t.Context(), &wire.AppendRequest{Producer: value, Sequence: 1, Payload: []byte(value)})
			if err != nil {
				t.Error(err)
			}
			commits <- committed{value, result}
		}()
	}
	c, d := <-commits, <-commits
	if c.result == nil || d.result == nil || c.result.Offset+d.result.Offset != 7 || c.result.Offset == d.result.Offset {
		t.Fatalf("concurrent producers did not allocate offsets 3 and 4: %v %v", c, d)
	}
	page, err = clients[leader].Fetch(t.Context(), &wire.FetchRequest{Offset: 3})
	if err != nil || len(page.Events) != 2 || page.HighWater != 4 || page.NextOffset != 5 {
		t.Fatalf("ordered fetch after concurrent appends: %v %v", page, err)
	}
	for _, entry := range []committed{c, d} {
		got := page.Events[entry.result.Offset-3]
		if got.Offset != entry.result.Offset || string(got.Payload) != entry.value {
			t.Fatalf("offset %d resolved to wrong payload: %v", entry.result.Offset, got)
		}
	}
	for id := uint64(1); id <= 3; id++ {
		if id != leader {
			nodes[id].Stop()
			nodes[id].Wait()
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	_, err = clients[leader].Fetch(ctx, &wire.FetchRequest{Offset: 1})
	cancel()
	if err == nil {
		t.Fatal("read returned without quorum")
	}
}

func TestNetworkClientTrustIsolation(t *testing.T) {
	cfgs, author, _ := testkit.StreamConfigs(t, "trust-test")
	cfg := cfgs[1]
	if err := Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	n, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { n.Stop(); n.Wait() }()
	c, err := streamclient.Dial(cfg.Runtime.ClientListen, cfg.ClusterID, 1, author)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	material, err := secure.Load(author)
	if err != nil {
		t.Fatal(err)
	}
	dial := func(address, serverName string, m secure.Material) *grpc.ClientConn {
		t.Helper()
		c, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(credentials.NewTLS(m.Client(serverName))))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	onStream := dial(cfg.Runtime.ClientListen, secure.StreamServerName(cfg.ClusterID, 1), material)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := wire.NewPeerClient(onStream).Deliver(ctx, &wire.PeerMessage{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("stream listener exposed peer service: %v", err)
	}
	peerMaterial, err := secure.Load(cfgs[2].Runtime.PeerTLS)
	if err != nil {
		t.Fatal(err)
	}
	peerMaterial.Roots = material.Roots
	onPeer := dial(cfg.Runtime.ClientListen, secure.StreamServerName(cfg.ClusterID, 1), peerMaterial)
	if _, err := wire.NewStreamClient(onPeer).Fetch(ctx, &wire.FetchRequest{Offset: 1}); status.Code(err) != codes.Unavailable {
		t.Fatalf("peer certificate admitted by stream listener: %v", err)
	}
	peerRoots, err := secure.Load(cfg.Runtime.PeerTLS)
	if err != nil {
		t.Fatal(err)
	}
	material.Roots = peerRoots.Roots
	onPeer = dial(cfg.Runtime.PeerListen, secure.PeerName(cfg.ClusterID, 1), material)
	if _, err := wire.NewPeerClient(onPeer).Deliver(ctx, &wire.PeerMessage{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("stream certificate admitted by peer listener: %v", err)
	}
	_, err = c.Append(ctx, &wire.AppendRequest{Producer: "p", Sequence: 1, Payload: make([]byte, consensus.MaxStreamPayload+1)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversize stream payload: %v", err)
	}
}
