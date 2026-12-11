package nodehost

import (
	"context"
	"errors"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/testkit"
)

func wait(t *testing.T, condition func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal("cluster condition timed out")
		case <-tick.C:
		}
	}
}

func replicationLagSamples(t *testing.T, h *Host) map[string]float64 {
	t.Helper()
	families, err := h.metrics.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]float64)
	for _, f := range families {
		if f.GetName() != "logmantle_raft_replication_lag_entries" {
			continue
		}
		for _, metric := range f.GetMetric() {
			labels := metric.GetLabel()
			if len(labels) != 1 || labels[0].GetName() != "voter" || metric.GetGauge() == nil {
				t.Fatal("replication lag must be a gauge with the voter label")
			}
			result[labels[0].GetValue()] = metric.GetGauge().GetValue()
		}
	}
	return result
}

func TestNetworkReplicationLossAndRestoration(t *testing.T) {
	cfgs, _ := testkit.Configs(t, "network-test")
	var nodes [4]*Host
	for id := 1; id <= 3; id++ {
		if err := Initialize(cfgs[id]); err != nil {
			t.Fatal(err)
		}
	}
	start := func(id uint64) {
		t.Helper()
		h, err := Start(t.Context(), cfgs[id])
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = h
		t.Cleanup(func() {
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	stop := func(id uint64) {
		nodes[id].Stop()
		if err := nodes[id].Wait(); err != nil {
			t.Fatal(err)
		}
		nodes[id] = nil
	}
	var leader uint64
	elect := func() {
		wait(t, func() bool {
			for id := uint64(1); id <= 3; id++ {
				if nodes[id] != nil {
					s := nodes[id].Status()
					if s.IsLeader && s.Commit >= 4 {
						leader = id
						return true
					}
				}
			}
			return false
		})
	}
	appendEvent := func(data string, offset uint64) {
		t.Helper()
		r, err := nodes[leader].Append(t.Context(), data)
		if err != nil || r.Offset != offset {
			t.Fatalf("append = %+v, %v", r, err)
		}
	}
	for id := uint64(1); id <= 3; id++ {
		start(id)
	}
	elect()
	appendEvent("first", 1)
	wait(t, func() bool {
		return nodes[1].Status().Events == 1 && nodes[2].Status().Events == 1 && nodes[3].Status().Events == 1
	})
	original := leader
	offline := leader%3 + 1
	if samples := replicationLagSamples(t, nodes[offline]); len(samples) != 0 {
		t.Fatalf("follower published leader-only lag: %v", samples)
	}
	stop(offline)
	appendEvent("degraded", 2)
	followerLabel := strconv.FormatUint(offline, 10)
	wait(t, func() bool {
		samples := replicationLagSamples(t, nodes[leader])
		return len(samples) == 2 && samples[followerLabel] >= 1
	})
	wait(t, func() bool { return nodes[leader].PeerStats().Failures > 0 })
	start(offline)
	wait(t, func() bool {
		samples := replicationLagSamples(t, nodes[leader])
		lag, present := samples[followerLabel]
		return nodes[offline].Status().Events == 2 && present && lag == 0
	})
	stop(original)
	elect()
	if leader == original {
		t.Fatal("offline node elected")
	}
	appendEvent("new leader", 3)
	survivor := leader
	var another uint64
	for id := uint64(1); id <= 3; id++ {
		if id != survivor && nodes[id] != nil {
			another = id
			stop(id)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	_, err := nodes[survivor].Append(ctx, "isolated mutation")
	cancel()
	if !errors.Is(err, consensus.ErrUnknown) && !errors.Is(err, consensus.ErrNotLeader) {
		t.Fatalf("majority lost: %v", err)
	}
	if nodes[survivor].Status().Stopped {
		t.Fatal("transport loss stopped node")
	}
	start(another)
	elect()
	r, err := nodes[leader].Read(t.Context(), 3)
	if err != nil || !r.Found || r.Payload != "new leader" {
		t.Fatalf("read after quorum restoration: %+v, %v", r, err)
	}
}

func TestMissingStorageAndDirectoryOwnership(t *testing.T) {
	cfgs, _ := testkit.Configs(t, "initialization")
	cfg := cfgs[1]
	if _, err := Start(t.Context(), cfg); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing data directory: %v", err)
	}
	if _, err := os.Stat(cfg.Runtime.DataDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("startup created storage: %v", err)
	}
	if err := os.Mkdir(cfg.Runtime.DataDir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := Start(t.Context(), cfg); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty data directory: %v", err)
	}
	if entries, err := os.ReadDir(cfg.Runtime.DataDir); err != nil || len(entries) != 0 {
		t.Fatalf("startup changed empty directory: %v %v", entries, err)
	}
	if err := Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	h, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Stop(); h.Wait() })
	if _, err := Start(t.Context(), cfg); !errors.Is(err, ErrOwned) {
		t.Fatalf("duplicate ownership: %v", err)
	}
	if err := Initialize(cfg); !errors.Is(err, ErrOwned) {
		t.Fatalf("initialize an occupied directory: %v", err)
	}
	h.Stop()
	if err := h.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := Initialize(cfg); err == nil {
		t.Fatal("reinitialized a published log")
	}
	clone := *cfg.Runtime
	clone.PeerListen = testkit.Addresses(t, 1)[0]
	cfg = config.Config{ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Runtime: &clone}
	reopened, err := Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("changed endpoint: %v", err)
	}
	reopened.Stop()
	if err := reopened.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestNetworkPartitions(t *testing.T) {
	cfgs, _ := testkit.Configs(t, "network-partition")
	partition := testkit.Partition(t, cfgs)
	var nodes [4]*Host
	for id := 1; id <= 3; id++ {
		if err := Initialize(cfgs[id]); err != nil {
			t.Fatal(err)
		}
		h, err := Start(t.Context(), cfgs[id])
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = h
		t.Cleanup(func() {
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	var leader uint64
	wait(t, func() bool {
		for id := uint64(1); id <= 3; id++ {
			s := nodes[id].Status()
			if s.IsLeader && s.Commit >= 4 {
				leader = id
				return true
			}
		}
		return false
	})
	old := leader
	isolated := leader%3 + 1
	var groups [4]uint8
	groups[isolated] = 1
	partition(groups)
	r, err := nodes[old].Append(t.Context(), "survived follower partition")
	if err != nil || r.Offset != 1 {
		t.Fatalf("majority append: %+v %v", r, err)
	}
	groups[isolated], groups[old] = 0, 1
	partition(groups)
	wait(t, func() bool {
		for id := uint64(1); id <= 3; id++ {
			s := nodes[id].Status()
			if id != old && s.IsLeader && s.Term > r.Term && s.Applied > r.Index {
				leader = id
				return true
			}
		}
		return false
	})
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	_, err = nodes[old].Append(ctx, "isolated old leader")
	cancel()
	if !errors.Is(err, consensus.ErrNotLeader) && !errors.Is(err, consensus.ErrUnknown) {
		t.Fatalf("isolated leader mutation: %v", err)
	}
	r, err = nodes[leader].Append(t.Context(), "elected majority")
	if err != nil || r.Offset != 2 {
		t.Fatalf("new majority append: %+v %v", r, err)
	}
	partition([4]uint8{})
	wait(t, func() bool {
		for id := uint64(1); id <= 3; id++ {
			if nodes[id].Status().Events != 2 {
				return false
			}
		}
		return true
	})
}

func TestNetworkShutdownWithSaturatedAdmission(t *testing.T) {
	cfgs, _ := testkit.Configs(t, "saturated-shutdown")
	if err := Initialize(cfgs[1]); err != nil {
		t.Fatal(err)
	}
	host, err := Start(t.Context(), cfgs[1])
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var gate sync.Once
	unblock := func() { gate.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); host.Stop(); host.Wait() })
	host.inbox <- request{
		ctx: t.Context(), reply: make(chan accepted, 1),
		run: func(*consensus.Node, uint64) (consensus.Ticket, error) {
			close(entered)
			<-release
			return consensus.Ticket{}, consensus.ErrNotLeader
		},
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("owner did not enter scheduled work")
	}
	for range cap(host.inbox) {
		host.inbox <- request{ctx: t.Context(), reply: make(chan accepted, 1)}
	}
	if _, err := host.Append(t.Context(), "full"); !errors.Is(err, consensus.ErrCapacity) {
		t.Fatalf("saturated admission: %v", err)
	}
	host.Stop()
	unblock()
	select {
	case <-host.Done():
		if err := host.Wait(); err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown blocked on a full queue")
	}
}
