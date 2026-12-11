package recovery

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

type group struct {
	nodes [4]*consensus.Node
	queue []consensus.Packet
}

func (g *group) Send(p consensus.Packet) error { g.queue = append(g.queue, p); return nil }
func (g *group) pump(t *testing.T) {
	t.Helper()
	for i := 0; i < 5000; i++ {
		for _, n := range g.nodes[1:] {
			if err := n.Drain(); err != nil {
				t.Fatal(err)
			}
		}
		if len(g.queue) == 0 {
			return
		}
		p := g.queue[0]
		g.queue = g.queue[1:]
		if err := g.nodes[p.Message.To].Step(p); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("Raft delivery did not quiesce")
}
func openGroup(t *testing.T, root, cluster string, existing bool) (*group, []string) {
	t.Helper()
	g := new(group)
	var dirs []string
	for id := 1; id <= 3; id++ {
		dir := filepath.Join(root, fmt.Sprintf("node-%d", id))
		n, err := consensus.Open(dir, consensus.Options{RequireExisting: existing, Identity: config.Config{ClusterID: cluster, NodeID: uint64(id)}, Transport: g})
		if err != nil {
			t.Fatal(err)
		}
		g.nodes[id] = n
		dirs = append(dirs, dir)
	}
	if err := g.nodes[1].Campaign(); err != nil {
		t.Fatal(err)
	}
	g.pump(t)
	return g, dirs
}
func (g *group) result(t *testing.T, ticket consensus.Ticket, err error) consensus.Result {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	g.pump(t)
	select {
	case r := <-ticket.Done:
		if r.Err != nil {
			t.Fatal(r.Err)
		}
		return r
	default:
		t.Fatal("missing result")
		return consensus.Result{}
	}
}
func TestMigrateAndElect(t *testing.T) {
	old, dirs := openGroup(t, t.TempDir(), "orders", false)
	payload := []byte{0, 255, 9}
	a, err := old.nodes[1].Produce("buyer", "orders", 1, payload, 100)
	initial := old.result(t, a, err)
	c, err := old.nodes[1].CommitCheckpoint("buyer", "readers", initial.Offset, 100)
	old.result(t, c, err)
	for _, n := range old.nodes[1:] {
		n.Stop()
	}
	out := t.TempDir()
	image := filepath.Join(out, "snapshot")
	lock, err := nodehost.LockDirectory(dirs[1])
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Backup(image, dirs); !errors.Is(err, nodehost.ErrOwned) {
		t.Fatal(err)
	}
	lock.Close()
	if _, err = Backup(filepath.Join(dirs[0], "snapshot"), dirs); err == nil {
		t.Fatal("backup inside source")
	}
	if _, err = Backup(image, []string{dirs[0], dirs[1], dirs[0]}); err == nil {
		t.Fatal("repeated voter")
	}
	r, err := Backup(image, dirs)
	if err != nil {
		t.Fatal(err)
	}
	if r.HighWater != 1 || r.Commit < 5 {
		t.Fatal(r)
	}
	if _, err = Backup(image, dirs); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	check, err := Verify(image)
	if err != nil || check != r {
		t.Fatal(check, err)
	}
	dest := filepath.Join(out, "restored")
	for _, bad := range []struct{ id, sha string }{{"orders", r.SHA256}, {"new", "other"}} {
		if _, err = Restore(image, dest, bad.id, bad.sha); err == nil {
			t.Fatal("unsafe restore")
		}
		if _, err = os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("published bad restore")
		}
	}
	if _, err = Restore(image, dest, "recovered", r.SHA256); err != nil {
		t.Fatal(err)
	}
	if _, err = Restore(image, dest, "recovered", r.SHA256); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	newer, _ := openGroup(t, dest, "recovered", true)
	leader := newer.nodes[1]
	ticket, err := leader.ReadCheckpoint("buyer", "readers", 100)
	if off := newer.result(t, ticket, err).Offset; off != 1 {
		t.Fatalf("checkpoint %d", off)
	}
	ticket, err = leader.Produce("buyer", "orders", 1, payload, 100)
	if r := newer.result(t, ticket, err); !r.Duplicate || r.Offset != 1 {
		t.Fatal(r)
	}
	ticket, err = leader.Produce("buyer", "orders", 2, []byte("next"), 100)
	if r := newer.result(t, ticket, err); r.Duplicate || r.Offset != 2 {
		t.Fatal(r)
	}
	ticket, err = leader.Fetch(1, 2, 1024, 100)
	page := newer.result(t, ticket, err).Page
	if len(page.Events) != 2 || !bytes.Equal(page.Events[0].Payload, payload) {
		t.Fatal(page)
	}
	for _, dir := range dirs {
		report, err := storage.Inspect(dir, nil)
		if err != nil || report.Commit != r.Commit || report.ClusterID != r.Source {
			t.Fatal(report, err)
		}
	}
}
func TestRejectUnresolvedOrDivergentVoter(t *testing.T) {
	g, dirs := openGroup(t, t.TempDir(), "old", false)
	for _, n := range g.nodes[1:] {
		n.Stop()
	}
	disk, err := storage.OpenExisting(dirs[1], storage.Options{Identity: config.Config{ClusterID: "old", NodeID: 2}})
	if err != nil {
		t.Fatal(err)
	}
	h := disk.HardState()
	extra := raftpb.Entry{Index: h.Commit + 1, Term: h.Term}
	if err = disk.Save([]raftpb.Entry{extra}, raftpb.HardState{}); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		out := filepath.Join(t.TempDir(), "image")
		if _, err := Backup(out, dirs); err == nil {
			t.Fatal("unsafe snapshot")
		}
	}
	check()
	h.Commit++
	if err = disk.Save(nil, h); err != nil {
		t.Fatal(err)
	}
	check()
}
func TestRefuseSpecialAndCorruptImages(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"fifo", "symlink", "corrupt"} {
		path := filepath.Join(dir, name)
		var err error
		switch name {
		case "fifo":
			err = unix.Mkfifo(path, 0600)
		case "symlink":
			err = os.Symlink("corrupt", path)
		case "corrupt":
			err = os.WriteFile(path, []byte("LMS1"), 0600)
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err = Verify(path); err == nil {
			t.Fatal(name)
		}
	}
}

// The second voter fails after the first one has been durably created.
// A partial staging tree is never published or used as a resume point.
type failSecond struct{ storage.OSFS }

func (failSecond) Mkdir(path string, mode os.FileMode) error {
	if filepath.Base(path) == "node-2" {
		return errors.New("injected interruption")
	}
	return os.Mkdir(path, mode)
}
func TestInterruptedInstall(t *testing.T) {
	_, dirs := openGroup(t, t.TempDir(), "source", false)
	root := t.TempDir()
	dest, image := filepath.Join(root, "published"), filepath.Join(root, "original")
	r, err := Backup(image, dirs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = restore(image, dest, "next", r.SHA256, failSecond{}); err == nil {
		t.Fatal("missing install error")
	}
	stages, err := filepath.Glob(filepath.Join(root, ".logmantle-restore-*"))
	if err != nil || len(stages) != 1 {
		t.Fatal(stages, err)
	}
	if _, err = os.Stat(filepath.Join(stages[0], "node-1", "manifest.lm")); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	check, err := Verify(image)
	if err != nil || check != r {
		t.Fatal(check, err)
	}
	if _, err = Restore(image, dest, "next", r.SHA256); err != nil {
		t.Fatal(err)
	}
}

func TestRejectInvalidCommittedCommandWithValidChecksums(t *testing.T) {
	_, dirs := openGroup(t, t.TempDir(), "old", false)
	_, entries, err := storage.InspectLog(dirs[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	mutations := map[string]func([]raftpb.Entry){
		"reordered":        func(e []raftpb.Entry) { e[0], e[1] = e[1], e[0] },
		"old-identity":     func(e []raftpb.Entry) { e[0].Data = nil },
		"term-zero":        func(e []raftpb.Entry) { e[3].Term = 0 },
		"unreachable-term": func(e []raftpb.Entry) { e[3].Term = ^uint64(0) - 2 },
		"bad-command":      func(e []raftpb.Entry) { e[3].Data = []byte{0, 1, 4} },
		"membership":       func(e []raftpb.Entry) { e[3].Type = raftpb.EntryConfChange },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			log := append([]raftpb.Entry(nil), entries...)
			mutate(log)
			data, err := storage.EncodeImage("old", log)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = validate(data); err == nil {
				t.Fatal("accepted checksum-valid invalid history")
			}
		})
	}
}
func TestConcurrentRestorePublishesOnce(t *testing.T) {
	_, dirs := openGroup(t, t.TempDir(), "old", false)
	root := t.TempDir()
	img, dest := filepath.Join(root, "image"), filepath.Join(root, "cluster")
	r, err := Backup(img, dirs)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	for range 2 {
		go func() { _, err := Restore(img, dest, "new", r.SHA256); done <- err }()
	}
	var wins, exists int
	for range 2 {
		err := <-done
		if err == nil {
			wins++
		} else if errors.Is(err, os.ErrExist) {
			exists++
		} else {
			t.Fatal(err)
		}
	}
	if wins != 1 || exists != 1 {
		t.Fatal(wins, exists)
	}
}
