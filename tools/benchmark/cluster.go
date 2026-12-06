package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"github.com/pelletier/go-toml/v2"
)

const benchCluster = "benchmark"

type clusterResult struct {
	Payload     int      `json:"payload_bytes"`
	Concurrency int      `json:"concurrency"`
	Results     []result `json:"results"`
	PeakRSSKiB  uint64   `json:"peak_aggregate_rss_kib"`
	RSSSamples  int      `json:"rss_samples"`
	FailoverMS  float64  `json:"sigkill_to_readiness_ms"`
}

type child struct {
	cmd  *exec.Cmd
	done chan struct{}
	log  *os.File
	err  error
}

func startChild(binary, path, logPath string) (*child, error) {
	log, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(binary, "node", "run", "--file", path)
	cmd.Stdout, cmd.Stderr = log, log
	p := &child{cmd: cmd, log: log, done: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		log.Close()
		return nil, err
	}
	go func() { p.err = cmd.Wait(); log.Close(); close(p.done) }()
	return p, nil
}

func (p *child) stop(signal os.Signal) error {
	select {
	case <-p.done:
		return nil
	default:
	}
	if err := p.cmd.Process.Signal(signal); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-p.done:
		if signal == syscall.SIGTERM {
			return p.err
		}
		return nil
	case <-time.After(5 * time.Second):
		p.cmd.Process.Kill()
		<-p.done
		return errors.New("voter process exceeded shutdown deadline")
	}
}

func addresses() ([9]string, error) {
	var result [9]string
	var listeners []net.Listener
	defer func() {
		for _, l := range listeners {
			l.Close()
		}
	}()
	for i := range result {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return result, err
		}
		listeners = append(listeners, l)
		result[i] = l.Addr().String()
	}
	return result, nil
}

func startCluster(ctx context.Context, binary, dir string, addresses [9]string) (workers [4]*child, err error) {
	defer func() {
		if err != nil {
			for _, worker := range workers {
				if worker != nil {
					worker.stop(syscall.SIGTERM)
				}
			}
		}
	}()
	pemFiles, err := demokit.NewCredentials(benchCluster)
	if err != nil {
		return workers, err
	}
	if err := pemFiles.Client.WriteDirectory(filepath.Join(dir, "client")); err != nil {
		return workers, err
	}
	var peers []config.Peer
	for id := uint64(1); id <= 3; id++ {
		peers = append(peers, config.Peer{ID: id, Address: addresses[id-1]})
	}
	for id := uint64(1); id <= 3; id++ {
		sub := filepath.Join(dir, strconv.FormatUint(id, 10))
		if err := pemFiles.Nodes[id].WriteDirectory(sub); err != nil {
			return workers, err
		}
		tls := demokit.TLSFiles(sub, "stream")
		cfg := config.Config{ClusterID: benchCluster, NodeID: id, Runtime: &config.Runtime{
			DataDir: filepath.Join(sub, "data"), PeerListen: addresses[id-1], ClientListen: addresses[id+2],
			OperatorListen: addresses[id+5], Peers: peers, PeerTLS: demokit.TLSFiles(sub, "peer"), ClientTLS: &tls,
		}}
		data, err := toml.Marshal(cfg)
		if err != nil {
			return workers, err
		}
		path := filepath.Join(sub, "node.toml")
		if err := os.WriteFile(path, data, 0600); err != nil {
			return workers, err
		}
		initCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		log, err := exec.CommandContext(initCtx, binary, "node", "init", "--file", path).CombinedOutput()
		cancel()
		if err != nil {
			return workers, fmt.Errorf("initialize voter %d: %w: %s", id, err, log)
		}
		worker, err := startChild(binary, path, filepath.Join(sub, "runtime.log"))
		if err != nil {
			return workers, err
		}
		workers[id] = worker
	}
	return workers, nil
}

func ready(ctx context.Context, addresses [9]string, exclude uint64) (uint64, error) {
	probe := &http.Client{Timeout: 400 * time.Millisecond}
	defer probe.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		for id := uint64(1); id <= 3; id++ {
			if id == exclude {
				continue
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addresses[id+5]+"/readyz", nil)
			if err != nil {
				return 0, err
			}
			res, err := probe.Do(req)
			if err == nil {
				io.Copy(io.Discard, io.LimitReader(res.Body, 1<<10))
				res.Body.Close()
				if res.StatusCode == 200 {
					return id, nil
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
	return 0, fmt.Errorf("wait for leader readiness: %w", ctx.Err())
}

func collectRSS(ctx context.Context, workers [4]*child) (chan struct{}, func() (uint64, int)) {
	var lock sync.Mutex
	var peak uint64
	var samples int
	var ids []string
	for _, w := range workers {
		if w != nil {
			ids = append(ids, strconv.Itoa(w.cmd.Process.Pid))
		}
	}
	measure := func() {
		probe, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		data, err := exec.CommandContext(probe, "ps", "-o", "rss=", "-p", strings.Join(ids, ",")).Output()
		if err != nil {
			return
		}
		var sum uint64
		fields := strings.Fields(string(data))
		if len(fields) != len(ids) {
			return
		}
		for _, field := range fields {
			value, err := strconv.ParseUint(field, 10, 64)
			if err != nil {
				return
			}
			sum += value
		}
		lock.Lock()
		peak = max(peak, sum)
		samples++
		lock.Unlock()
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	measure()
	go func() {
		defer close(done)
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-tick.C:
				measure()
			}
		}
	}()
	return stop, func() (uint64, int) {
		close(stop)
		<-done
		measure()
		return peak, samples
	}
}

func clusterTrial(ctx context.Context, binary, dir string, size, concurrency int) (r clusterResult, err error) {
	r = clusterResult{Payload: size, Concurrency: concurrency}
	ports, err := addresses()
	if err != nil {
		return r, err
	}
	nodes, err := startCluster(ctx, binary, dir, ports)
	if err != nil {
		return r, err
	}
	defer func() {
		for _, p := range nodes {
			if p != nil {
				err = errors.Join(err, p.stop(syscall.SIGTERM))
			}
		}
	}()
	leader, err := ready(ctx, ports, 0)
	if err != nil {
		return r, err
	}
	var clients []*streamclient.Client
	files := demokit.TLSFiles(filepath.Join(dir, "client"), "stream")
	for range concurrency {
		client, err := streamclient.Dial(ports[leader+2], benchCluster, leader, files)
		if err != nil {
			return r, err
		}
		defer client.Close()
		clients = append(clients, client)
	}
	_, finishSample := collectRSS(ctx, nodes)
	finished := false
	defer func() {
		if !finished {
			r.PeakRSSKiB, r.RSSSamples = finishSample()
		}
	}()
	payload := bytes.Repeat([]byte{0x6a}, size)
	call := func(worker, seq int, retry bool) error {
		inner, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		req := &wire.AppendRequest{Producer: fmt.Sprintf("producer-%d", worker), Sequence: uint64(seq), Payload: payload}
		reply, err := clients[worker].Append(inner, req)
		if err != nil {
			return streamclient.Outcome(err, true)
		}
		if reply.Duplicate != retry || reply.Offset == 0 {
			return fmt.Errorf("unexpected append receipt %+v", reply)
		}
		return nil
	}
	r.Results = append(r.Results, measure("append", size, concurrency, samples, func(w, s int) error { return call(w, s, false) }))
	if r.Results[0].ErrorCount != 0 {
		return r, errors.New("append workload failed")
	}
	r.Results = append(r.Results, measure("duplicate-retry", size, concurrency, samples, func(w, _ int) error { return call(w, samples/concurrency, true) }))
	r.Results = append(r.Results, measure("fetch-page-8", size, concurrency, samples, func(w, _ int) error {
		inner, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		reply, err := clients[w].Fetch(inner, &wire.FetchRequest{Offset: 1, MaxRecords: 8})
		if err != nil {
			return err
		}
		if reply.HighWater != samples || reply.NextOffset != 9 || len(reply.Events) != 8 {
			return errors.New("invalid fetched page")
		}
		for i, event := range reply.Events {
			if event.Offset != uint64(i+1) || !bytes.Equal(event.Payload, payload) {
				return errors.New("wrong fetched event")
			}
		}
		return nil
	}))
	r.Results = append(r.Results, measure("checkpoint-commit", size, concurrency, samples, func(w, s int) error {
		inner, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		reply, err := clients[w].CommitCheckpoint(inner, &wire.CommitCheckpointRequest{Group: fmt.Sprintf("group-%d", w), Offset: uint64(s)})
		if err != nil {
			return streamclient.Outcome(err, true)
		}
		if reply.Offset != uint64(s) {
			return errors.New("wrong checkpoint commit receipt")
		}
		return nil
	}))
	r.Results = append(r.Results, measure("checkpoint-read", size, concurrency, samples, func(w, _ int) error {
		inner, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		reply, err := clients[w].ReadCheckpoint(inner, &wire.ReadCheckpointRequest{Group: fmt.Sprintf("group-%d", w)})
		if err != nil {
			return err
		}
		if reply.Offset != uint64(samples/concurrency) {
			return errors.New("wrong checkpoint read receipt")
		}
		return nil
	}))
	r.PeakRSSKiB, r.RSSSamples = finishSample()
	finished = true
	if r.RSSSamples == 0 {
		return r, errors.New("no complete process RSS sample")
	}
	start := time.Now()
	if err := nodes[leader].cmd.Process.Kill(); err != nil {
		return r, err
	}
	next, err := ready(ctx, ports, leader)
	if err != nil {
		return r, err
	}
	r.FailoverMS = float64(time.Since(start)) / float64(time.Millisecond)
	client, err := streamclient.Dial(ports[next+2], benchCluster, next, files)
	if err != nil {
		return r, err
	}
	defer client.Close()
	inner, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	page, err := client.Fetch(inner, &wire.FetchRequest{Offset: samples, MaxRecords: 1})
	if err != nil {
		return r, err
	}
	if page.HighWater != samples || len(page.Events) != 1 || page.Events[0].Offset != samples {
		return r, errors.New("acknowledged prefix was not recoverable after failover")
	}
	return r, nil
}
