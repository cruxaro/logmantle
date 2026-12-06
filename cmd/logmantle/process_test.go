package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/pelletier/go-toml/v2"
)

func TestNodeProcess(t *testing.T) {
	if os.Getenv("LOGMANTLE_TEST_PROCESS") != "1" {
		return
	}
	discard := slices.Index(os.Args, "--")
	if discard == -1 {
		os.Exit(2)
	}
	os.Args = append([]string{os.Args[0]}, os.Args[discard+1:]...)
	main()
	os.Exit(0)
}

func processCommand(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(executable, append([]string{"-test.run=^TestNodeProcess$", "--"}, args...)...)
	cmd.Env = append(os.Environ(), "LOGMANTLE_TEST_PROCESS=1")
	return cmd
}

func writeNodeConfig(t *testing.T, cfg config.Config) string {
	t.Helper()
	data, err := toml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(t.TempDir(), "node.toml")
	if err := os.WriteFile(name, data, 0600); err != nil {
		t.Fatal(err)
	}
	return name
}

type nodeProcess struct {
	cmd    *exec.Cmd
	output bytes.Buffer
	done   chan struct{}
	err    error
}

func startProcess(t *testing.T, path string) *nodeProcess {
	t.Helper()
	p := &nodeProcess{cmd: processCommand(t, "node", "run", "--file", path), done: make(chan struct{})}
	p.cmd.Stdout, p.cmd.Stderr = &p.output, &p.output
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		select {
		case <-p.done:
			return
		default:
		}
		p.signal(t, syscall.SIGTERM)
		if p.err != nil {
			t.Errorf("node exit: %v %s", p.err, p.output.String())
		}
	})
	return p
}

func (p *nodeProcess) signal(t *testing.T, signal os.Signal) {
	t.Helper()
	if err := p.cmd.Process.Signal(signal); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	case <-time.After(5 * time.Second):
		p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("node failed to exit after %v", signal)
	}
}

func waitProcess(t *testing.T, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	interval := time.NewTicker(20 * time.Millisecond)
	defer interval.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatal("process cluster condition timed out")
		case <-interval.C:
		}
	}
}

func TestProcessElectionAndLockRecovery(t *testing.T) {
	cfgs, _ := testkit.Configs(t, "process-test")
	var paths [4]string
	var processes [4]*nodeProcess
	for id := 1; id <= 3; id++ {
		paths[id] = writeNodeConfig(t, cfgs[id])
		cmd := processCommand(t, "node", "init", "--file", paths[id])
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("init: %v %s", err, output)
		}
		processes[id] = startProcess(t, paths[id])
	}
	var leader uint64
	election := func(minCommit uint64) bool {
		var reports [4]storage.Report
		for id := 1; id <= 3; id++ {
			if processes[id] == nil {
				continue
			}
			select {
			case <-processes[id].done:
				t.Fatalf("node %d exited: %v %s", id, processes[id].err, processes[id].output.String())
			default:
			}
			var err error
			reports[id], err = storage.Inspect(cfgs[id].Runtime.DataDir, nil)
			if err != nil || reports[id].Commit < minCommit {
				return false
			}
		}
		for id := 1; id <= 3; id++ {
			r := reports[id]
			if r.Vote == 0 {
				continue
			}
			for peerID := id + 1; peerID <= 3; peerID++ {
				if r.Term == reports[peerID].Term && r.Vote == reports[peerID].Vote {
					leader = r.Vote
					return true
				}
			}
		}
		return false
	}
	waitProcess(t, func() bool { return election(4) })
	duplicate := processCommand(t, "node", "run", "--file", paths[leader])
	if output, err := duplicate.CombinedOutput(); err == nil || !strings.Contains(string(output), "already owned") {
		t.Fatalf("second process: %v %s", err, output)
	}
	old := leader
	processes[old].signal(t, syscall.SIGKILL)
	processes[old] = nil
	waitProcess(t, func() bool { return election(5) })
	if old == leader {
		t.Fatal("dead process remained leader")
	}
	processes[old] = startProcess(t, paths[old])
	waitProcess(t, func() bool { return election(5) })
}
