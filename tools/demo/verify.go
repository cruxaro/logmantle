package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func (p *project) exec(ctx context.Context, id uint64, args ...string) (string, error) {
	return p.compose(ctx, append([]string{"exec", "-T", voter(id)}, args...)...)
}

func (p *project) snapshot(ctx context.Context, id uint64) (consensus.Status, error) {
	raw, err := p.exec(ctx, id, "wget", "-q", "-T", "1", "-O", "-", "http://127.0.0.1:7900/status")
	var state consensus.Status
	if err != nil {
		return state, err
	}
	return state, json.Unmarshal([]byte(raw), &state)
}

func wait(ctx context.Context, duration time.Duration, description string, test func(context.Context) bool) error {
	ctx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		probe, stop := context.WithTimeout(ctx, 4*time.Second)
		ok := test(probe)
		stop()
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
	return fmt.Errorf("waiting for %s: %w", description, ctx.Err())
}

func (p *project) waitLeader(ctx context.Context, exclude uint64) (uint64, error) {
	var leader uint64
	err := wait(ctx, 35*time.Second, "leader readiness with quorum", func(probe context.Context) bool {
		for id := uint64(1); id <= 3; id++ {
			if id == exclude {
				continue
			}
			state, err := p.snapshot(probe, id)
			if err != nil || !state.IsLeader {
				continue
			}
			if _, err = p.exec(probe, id, "wget", "-q", "-T", "1", "-O", "-", "http://127.0.0.1:7900/readyz"); err == nil {
				leader = id
				return true
			}
		}
		return false
	})
	return leader, err
}

func (p *project) convergence(ctx context.Context, count uint64) error {
	return wait(ctx, 35*time.Second, fmt.Sprintf("all voters to apply %d events", count), func(probe context.Context) bool {
		for id := uint64(1); id <= 3; id++ {
			state, err := p.snapshot(probe, id)
			if err != nil || state.Events != count || state.Applied < state.Commit {
				return false
			}
		}
		return true
	})
}

func exactAppend(ctx context.Context, client *streamclient.Client, seq uint64, value string, duplicate bool) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := client.Append(ctx, &wire.AppendRequest{Producer: "demo", Sequence: seq, Payload: []byte(value)})
	if err != nil {
		return streamclient.Outcome(err, true)
	}
	if out.Offset != seq || out.Duplicate != duplicate {
		return fmt.Errorf("append sequence %d receipt = %v", seq, out)
	}
	fmt.Printf("Verified append offset=%d duplicate=%t\n", out.Offset, out.Duplicate)
	return nil
}

func exactFetch(ctx context.Context, client *streamclient.Client, values []string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := client.Fetch(ctx, &wire.FetchRequest{Offset: 1})
	if err != nil {
		return err
	}
	if out.HighWater != uint64(len(values)) || out.NextOffset != uint64(len(values)+1) || len(out.Events) != len(values) {
		return fmt.Errorf("fetch returned high-water %d, next offset %d, and %d records, want %d records", out.HighWater, out.NextOffset, len(out.Events), len(values))
	}
	for i, e := range out.Events {
		if e.Offset != uint64(i+1) || !bytes.Equal(e.Payload, []byte(values[i])) {
			return fmt.Errorf("fetch mismatch at position %d", i+1)
		}
	}
	fmt.Printf("Verified ordered committed offsets 1..%d\n", out.HighWater)
	return nil
}

func checkpoint(ctx context.Context, client *streamclient.Client, commit bool) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var r *wire.CheckpointReply
	var err error
	if commit {
		r, err = client.CommitCheckpoint(ctx, &wire.CommitCheckpointRequest{Group: "demo-group", Offset: 2})
	} else {
		r, err = client.ReadCheckpoint(ctx, &wire.ReadCheckpointRequest{Group: "demo-group"})
	}
	if err != nil {
		return err
	}
	if r.Offset != 2 {
		return fmt.Errorf("checkpoint returned offset %d, want 2", r.Offset)
	}
	return nil
}

func (p *project) stopLeader(ctx context.Context, id uint64, abrupt bool) (uint64, error) {
	start := time.Now()
	args := []string{"stop", "--timeout", "6", voter(id)}
	expected := "0"
	if abrupt {
		args = []string{"kill", "--signal", "SIGKILL", voter(id)}
		expected = "137"
	}
	if _, err := p.compose(ctx, args...); err != nil {
		return 0, err
	}
	container, err := p.compose(ctx, "ps", "--all", "--quiet", voter(id))
	if err != nil {
		return 0, err
	}
	exitCode, err := command(ctx, 8*time.Second, nil, nil, "inspect", "--format", "{{.State.ExitCode}}", container)
	if err != nil {
		return 0, err
	}
	if exitCode != expected {
		return 0, fmt.Errorf("voter %d exit code %s, want %s", id, exitCode, expected)
	}
	next, err := p.waitLeader(ctx, id)
	if err == nil {
		fmt.Printf("Verified failover old=%d new=%d exit=%s command_to_readiness=%s\n", id, next, exitCode, time.Since(start).Round(time.Millisecond))
	}
	return next, err
}

func (p *project) verify(ctx context.Context) error {
	if err := p.verifyImage(ctx); err != nil {
		return err
	}
	clients := [4]*streamclient.Client{}
	files := demokit.TLSFiles(filepath.Join(p.dir, "client"), "stream")
	for id := uint64(1); id <= 3; id++ {
		client, err := streamclient.Dial(p.endpoint(id), cluster, id, files)
		if err != nil {
			return err
		}
		defer client.Close()
		clients[id] = client
	}
	leader, err := p.waitLeader(ctx, 0)
	if err != nil {
		return err
	}
	if err := p.convergence(ctx, 0); err != nil {
		return err
	}

	fmt.Printf("Three voters started. Authenticated leader voter %d\n", leader)
	if err := p.rejectUnauthorized(ctx, leader); err != nil {
		return err
	}
	if out, err := p.exec(ctx, leader, "logmantle", "node", "run", "--file", configuration); err == nil || !strings.Contains(out, "owned by a node process") {
		return fmt.Errorf("duplicate ownership was not rejected: %v", err)
	}
	fmt.Println("Verified duplicate process ownership rejection")

	values := []string{"initial-one", "initial-two", "initial-three"}
	for i, value := range values {
		if err := exactAppend(ctx, clients[leader], uint64(i+1), value, false); err != nil {
			return err
		}
	}
	if err := exactAppend(ctx, clients[leader], 3, values[2], true); err != nil {
		return err
	}
	if err := exactFetch(ctx, clients[leader], values); err != nil {
		return err
	}
	if err := checkpoint(ctx, clients[leader], true); err != nil {
		return err
	}

	original := leader
	leader, err = p.stopLeader(ctx, original, false)
	if err != nil {
		return err
	}
	if err := exactAppend(ctx, clients[leader], 3, values[2], true); err != nil {
		return err
	}
	values = append(values, "after-graceful-failover")
	if err := exactAppend(ctx, clients[leader], 4, values[3], false); err != nil {
		return err
	}
	if err := exactFetch(ctx, clients[leader], values); err != nil {
		return err
	}
	// Replace the stopped container while keeping its original named volumes.
	if _, err := p.compose(ctx, "rm", "--force", voter(original)); err != nil {
		return err
	}
	if err := p.up(ctx, voter(original)); err != nil {
		return err
	}
	if err := p.convergence(ctx, 4); err != nil {
		return err
	}
	fmt.Printf("Verified recreation and replication convergence on voter %d\n", original)

	abrupt := leader
	leader, err = p.stopLeader(ctx, abrupt, true)
	if err != nil {
		return err
	}
	if err := exactFetch(ctx, clients[leader], values); err != nil {
		return err
	}
	if err := checkpoint(ctx, clients[leader], false); err != nil {
		return err
	}
	if err := p.up(ctx, voter(abrupt)); err != nil {
		return err
	}
	if err := p.convergence(ctx, 4); err != nil {
		return err
	}

	followers := make([]string, 0, 2)
	for id := uint64(1); id <= 3; id++ {
		if id != leader {
			followers = append(followers, voter(id))
		}
	}
	if _, err := p.compose(ctx, append([]string{"stop", "--timeout", "6"}, followers...)...); err != nil {
		return err
	}
	if _, err := p.exec(ctx, leader, "wget", "-q", "-T", "1", "-O", "-", "http://127.0.0.1:7900/healthz"); err != nil {
		return err
	}
	values = append(values, "after-quorum-restoration")
	request := &wire.AppendRequest{Producer: "demo", Sequence: 5, Payload: []byte(values[4])}
	noQuorum, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	_, appendErr := clients[leader].Append(noQuorum, request)
	cancel()
	noQuorum, cancel = context.WithTimeout(ctx, 1500*time.Millisecond)
	_, fetchErr := clients[leader].Fetch(noQuorum, &wire.FetchRequest{Offset: 1})
	cancel()
	if !quorumFailure(appendErr) || !quorumFailure(fetchErr) {
		return fmt.Errorf("unexpected isolated voter outcomes, append=%v fetch=%v", appendErr, fetchErr)
	}
	fmt.Printf("Verified quorum loss rejected operations. Append=%v fetch=%v\n", streamclient.Outcome(appendErr, true), fetchErr)

	if err := p.up(ctx); err != nil {
		return err
	}
	leader, err = p.waitLeader(ctx, 0)
	if err != nil {
		return err
	}
	resume, cancel := context.WithTimeout(ctx, 3*time.Second)
	result, err := clients[leader].Append(resume, request)
	cancel()
	if err != nil {
		return streamclient.Outcome(err, true)
	}
	if result.Offset != 5 {
		return fmt.Errorf("retry after quorum restoration returned %v, want offset 5", result)
	}
	fmt.Printf("Verified quorum restored. Retry kept its identity and returned offset 5 duplicate=%t\n", result.Duplicate)
	if err := exactFetch(ctx, clients[leader], values); err != nil {
		return err
	}
	if err := checkpoint(ctx, clients[leader], false); err != nil {
		return err
	}
	if err := p.convergence(ctx, 5); err != nil {
		return err
	}
	fmt.Println("Verified retained checkpoint offset=2 and convergence on all voters")
	return nil
}

func quorumFailure(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.FailedPrecondition, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

func (p *project) verifyImage(ctx context.Context) error {
	image, err := command(ctx, 8*time.Second, nil, nil, "image", "inspect", "--format", "{{.Os}}/{{.Architecture}} user={{.Config.User}}", p.image())
	if err != nil {
		return err
	}
	if !strings.HasSuffix(image, " user=10001:10001") {
		return fmt.Errorf("unexpected runtime identity: %s", image)
	}
	fmt.Println("Verified image", image)
	version, err := command(ctx, 8*time.Second, nil, nil, "run", "--rm", "--network", "none", p.image(), "version")
	if err != nil || version != "logmantle v0.1.0-rc.1" {
		return fmt.Errorf("unexpected candidate image version %q: %v", version, err)
	}
	fmt.Println("Verified candidate executable version", version)
	if _, err := command(ctx, 8*time.Second, nil, nil, "run", "--rm", "--network", "none", "--read-only",
		"--entrypoint", "/bin/sh", p.image(), "-ec", `test "$(id -u)" = 10001`); err != nil {
		return err
	}
	// The audit reads the pristine root filesystem without credentials,
	// volumes or a running node process.
	if _, err := command(ctx, 12*time.Second, nil, nil, "run", "--rm", "--network", "none", "--read-only",
		"--user", "0:0", "--cap-drop", "ALL", "--entrypoint", "/bin/sh", p.image(), "-ec", `
files=$(find / -xdev -type f \( -name '*-key.pem' -o -name '*.key' -o -name node.toml -o -name '*.lm' \) -print)
test -z "$files"
material=$(find / -xdev -type f -exec grep -l -E '^-----BEGIN ([A-Z0-9]+ )*PRIVATE KEY-----' {} ';')
test -z "$material"
`); err != nil {
		return fmt.Errorf("candidate image credential audit: %w", err)
	}
	// Read the valid configuration from a volume while the image provides
	// no voter state at its configured data-directory path.
	out, err := command(ctx, 10*time.Second, nil, nil, "run", "--rm", "--network", "none", "--read-only",
		"--mount", "type=volume,src="+p.volume("tls", 1)+",dst=/run/logmantle,readonly",
		p.image(), "node", "run", "--file", configuration)
	if err == nil || !strings.Contains(out, "open data directory") {
		return fmt.Errorf("missing voter state rejection: %v", err)
	}
	fmt.Println("Verified image filesystem and missing voter startup rejection")
	return nil
}

func (p *project) rejectUnauthorized(ctx context.Context, id uint64) error {
	expected, err := secure.Load(demokit.TLSFiles(filepath.Join(p.dir, "client"), "stream"))
	if err != nil {
		return err
	}
	wrong, err := secure.Load(demokit.TLSFiles(filepath.Join(p.dir, voter(id)), "peer"))
	if err != nil {
		return err
	}
	wrong.Roots = expected.Roots
	tlsConfig := wrong.Client(secure.StreamServerName(cluster, id))
	client, err := grpc.NewClient("passthrough:///"+p.endpoint(id), grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer client.Close()
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err = wire.NewStreamClient(client).Fetch(probe, &wire.FetchRequest{Offset: 1})
	if status.Code(err) != codes.Unavailable {
		return fmt.Errorf("peer credential was not rejected at stream TLS: %v", err)
	}
	fmt.Println("Verified peer certificate rejected by the stream listener")
	return nil
}
