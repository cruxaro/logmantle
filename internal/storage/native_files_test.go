package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

func TestNativeRecoveryRejectsIndirectOrBlockingFiles(t *testing.T) {
	opts := Options{Identity: identity}
	store, dir := openTest(t, opts)
	if err := store.Save([]raftpb.Entry{entry(1, 1, "durable")}, raftpb.HardState{Commit: 1, Term: 1}); err != nil {
		t.Fatal(err)
	}
	segment := filepath.Join(dir, store.m.segments[0].name())
	original := filepath.Join(t.TempDir(), "original")
	if err := os.Rename(segment, original); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(original, segment); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenExisting(dir, opts); err == nil {
		t.Fatal("accepted a symlinked segment")
	}
	if err := os.Remove(segment); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(segment, 0600); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := Inspect(dir, nil)
		result <- err
	}()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("accepted a FIFO segment")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("storage inspection blocked on a FIFO")
	}
}

func TestNativeStorageAllowsTrustedParentSymlink(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "parent")
	if err := os.Symlink(t.TempDir(), parent); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(parent, "node"), Options{Identity: identity}); err != nil {
		t.Fatal(err)
	}
}
