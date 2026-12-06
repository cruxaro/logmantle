package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/orivstelq/logmantle/internal/wire"
)

func TestProcessStreamLifecycleAndMetrics(t *testing.T) {
	const cluster = "operator-test"
	cfgs, actor, _ := testkit.StreamConfigs(t, cluster)
	partition := testkit.Partition(t, cfgs)
	var paths [4]string
	var nodes [4]*nodeProcess
	var clients [4]*streamclient.Client
	for id := uint64(1); id <= 3; id++ {
		paths[id] = writeNodeConfig(t, cfgs[id])
		if output, err := processCommand(t, "node", "init", "--file", paths[id]).CombinedOutput(); err != nil {
			t.Fatalf("init: %v %s", err, output)
		}
		nodes[id] = startProcess(t, paths[id])
		client, err := streamclient.Dial(cfgs[id].Runtime.ClientListen, cluster, id, actor)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { client.Close() })
		clients[id] = client
	}
	httpClient := &http.Client{Timeout: 500 * time.Millisecond}
	t.Cleanup(httpClient.CloseIdleConnections)
	get := func(id uint64, path string) (int, []byte) {
		r, err := httpClient.Get("http://" + cfgs[id].Runtime.OperatorListen + path)
		if err != nil {
			return 0, nil
		}
		defer r.Body.Close()
		data, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			return 0, nil
		}
		return r.StatusCode, data
	}
	readStatus := func(id uint64) consensus.Status {
		var s consensus.Status
		code, data := get(id, "/status")
		if code != http.StatusOK || json.Unmarshal(data, &s) != nil {
			return consensus.Status{}
		}
		return s
	}
	leader := uint64(0)
	elect := func(old uint64) {
		waitProcess(t, func() bool {
			for id := uint64(1); id <= 3; id++ {
				if id == old || nodes[id] == nil {
					continue
				}
				if code, _ := get(id, "/readyz"); code == http.StatusOK {
					leader = id
					return true
				}
			}
			return false
		})
	}
	waitProcess(t, func() bool {
		for id := uint64(1); id <= 3; id++ {
			select {
			case <-nodes[id].done:
				t.Fatalf("voter %d exited during startup: %v %s", id, nodes[id].err, nodes[id].output.String())
			default:
			}
			if code, _ := get(id, "/healthz"); code != http.StatusOK {
				return false
			}
		}
		return true
	})
	elect(0)
	follower := leader%3 + 1
	if code, _ := get(follower, "/healthz"); code != 200 {
		t.Fatalf("follower health = %d", code)
	}
	if code, _ := get(follower, "/readyz"); code != 503 {
		t.Fatalf("follower readiness = %d", code)
	}
	first := &wire.AppendRequest{Producer: "source", Sequence: 1, Payload: []byte{0, 255, 7}}
	flags := func(id uint64) []string {
		return []string{"--target", cfgs[id].Runtime.ClientListen, "--cluster", cluster, "--node", fmt.Sprint(id),
			"--ca", actor.CA, "--cert", actor.Cert, "--key", actor.Key}
	}
	cli := func(cmdArgs ...string) []byte {
		t.Helper()
		data, err := processCommand(t, cmdArgs...).CombinedOutput()
		if err != nil {
			t.Fatalf("CLI %v failed: %v %s", cmdArgs[:1], err, data)
		}
		return data
	}
	appendCLI := processCommand(t, append([]string{"append", "source", "1", "-"}, flags(leader)...)...)
	appendCLI.Stdin = bytes.NewReader(first.Payload)
	if out, err := appendCLI.CombinedOutput(); err != nil || !bytes.Contains(out, []byte(`"offset":"1"`)) {
		t.Fatalf("append CLI: %v %s", err, out)
	}
	if r, err := clients[leader].Append(t.Context(), first); err != nil || r.Offset != 1 || !r.Duplicate {
		t.Fatalf("retry: %+v %v", r, err)
	}
	out := cli(append([]string{"fetch", "1"}, flags(leader)...)...)
	if !bytes.Contains(out, []byte(`"payload":"AP8H"`)) {
		t.Fatalf("binary fetch CLI: %s", out)
	}
	out = cli(append([]string{"checkpoint", "commit", "consumer", "1"}, flags(leader)...)...)
	if !bytes.Contains(out, []byte(`"offset":"1"`)) {
		t.Fatalf("checkpoint CLI: %s", out)
	}
	var observed consensus.Status
	out = cli("node", "status", "--file", paths[leader])
	if err := json.Unmarshal(out, &observed); err != nil || !observed.IsLeader || observed.Events != 1 {
		t.Fatalf("node status CLI: %v %s", err, out)
	}

	var groups [4]uint8
	groups[follower] = 1
	partition(groups)
	second := &wire.AppendRequest{Producer: "source", Sequence: 2, Payload: []byte("second")}
	if r, err := clients[leader].Append(t.Context(), second); err != nil || r.Offset != 2 {
		t.Fatalf("majority append: %+v %v", r, err)
	}
	waitProcess(t, func() bool {
		code, data := get(leader, "/metrics")
		return code == 200 && bytes.Contains(data, []byte("logmantle_event_high_water 2")) &&
			bytes.Contains(data, []byte(`logmantle_producer_dedup_total{outcome="duplicate"} 1`)) &&
			bytes.Contains(data, []byte(`logmantle_stream_operation_duration_seconds_count{operation="fetch"} 1`)) &&
			bytes.Contains(data, []byte("logmantle_storage_sync_duration_seconds_count")) &&
			!bytes.Contains(data, []byte("logmantle_peer_delivery_failures_total 0\n"))
	})
	partition([4]uint8{})
	waitProcess(t, func() bool { return readStatus(follower).Events == 2 })
	partition([4]uint8{0, 1, 2, 3})
	third := &wire.AppendRequest{Producer: "source", Sequence: 3, Payload: []byte("pending")}
	pending := make(chan error, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() { _, err := clients[leader].Append(ctx, third); pending <- err }()
	go func() { _, err := clients[leader].Fetch(ctx, &wire.FetchRequest{Offset: 1}); pending <- err }()
	waitProcess(t, func() bool { return readStatus(leader).Pending >= 2 })
	old := leader
	nodes[old].signal(t, syscall.SIGTERM)
	if nodes[old].err != nil {
		t.Fatalf("graceful exit: %v %s", nodes[old].err, nodes[old].output.String())
	}
	if !strings.Contains(nodes[old].output.String(), `"msg":"node_stopping"`) {
		t.Fatalf("missing structured shutdown evidence: %s", nodes[old].output.String())
	}
	nodes[old] = nil
	for range 2 {
		select {
		case err := <-pending:
			if err == nil {
				t.Fatal("operation succeeded without quorum")
			}
		case <-time.After(4 * time.Second):
			t.Fatal("pending RPC did not end")
		}
	}
	partition([4]uint8{})
	elect(old)
	if r, err := clients[leader].Append(t.Context(), second); err != nil || !r.Duplicate || r.Offset != 2 {
		t.Fatalf("retry after leader exit: %+v %v", r, err)
	}
	nodes[old] = startProcess(t, paths[old])
	waitProcess(t, func() bool { return readStatus(old).Events == 2 })
	out = cli(append([]string{"checkpoint", "read", "consumer"}, flags(leader)...)...)
	if !bytes.Contains(out, []byte(`"offset":"1"`)) {
		t.Fatalf("recovered checkpoint: %s", out)
	}
}
