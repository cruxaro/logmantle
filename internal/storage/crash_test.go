package storage_test

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3/raftpb"
)

func TestCrashPublication(t *testing.T) {
	for _, test := range []struct {
		name       string
		fault      faultfs.Fault
		newDurable bool
	}{
		{"segment create", faultfs.Fault{Operation: faultfs.Create, Prefix: "seg-"}, false},
		{"interrupted write", faultfs.Fault{Operation: faultfs.Write, Prefix: "seg-"}, false},
		{"partial write", faultfs.Fault{Operation: faultfs.Write, Prefix: "seg-", Partial: 23}, false},
		{"segment sync", faultfs.Fault{Operation: faultfs.FileSync, Prefix: "seg-"}, false},
		{"segment directory sync", faultfs.Fault{Operation: faultfs.DirectorySync, Prefix: "node"}, false},
		{"manifest creation", faultfs.Fault{Operation: faultfs.Create, Prefix: "manifest.tmp"}, false},
		{"manifest partial write", faultfs.Fault{Operation: faultfs.Write, Prefix: "manifest.tmp", Partial: 90}, false},
		{"manifest sync", faultfs.Fault{Operation: faultfs.FileSync, Prefix: "manifest.tmp"}, false},
		{"manifest rename", faultfs.Fault{Operation: faultfs.Rename, Prefix: "manifest.tmp"}, false},
		{"manifest directory sync", faultfs.Fault{Operation: faultfs.DirectorySync, Prefix: "node", Skip: 1}, false},
		{"obsolete file removal", faultfs.Fault{Operation: faultfs.Remove, Prefix: "seg-"}, true},
		{"obsolete directory sync", faultfs.Fault{Operation: faultfs.DirectorySync, Prefix: "node", Skip: 2}, true},
	} {
		for _, replace := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/replace=%t", test.name, replace), func(t *testing.T) {
				disk := faultfs.New()
				opts := storage.Options{FS: disk, Identity: config.Config{ClusterID: "fault-test", NodeID: 1}}
				node, err := storage.Open("/node", opts)
				if err != nil {
					t.Fatal(err)
				}
				hard := raftpb.HardState{Term: 1, Vote: 1, Commit: 1}
				old := []raftpb.Entry{{Index: 1, Term: 1, Data: []byte("acknowledged")}}
				if replace {
					old = append(old, raftpb.Entry{Index: 2, Term: 1, Data: []byte("uncommitted")})
				}
				if err := node.Save(old, hard); err != nil {
					t.Fatal(err)
				}
				disk.Arm(test.fault)
				next := raftpb.HardState{Term: 2, Vote: 1, Commit: 2}
				err = node.Save([]raftpb.Entry{{Index: 2, Term: 2, Data: []byte("replacement")}}, next)
				if !errors.Is(err, storage.ErrFailed) || !errors.Is(err, faultfs.ErrInjected) || disk.Armed() {
					t.Fatalf("save: %v, fault armed: %v", err, disk.Armed())
				}
				if err := node.Save(nil, hard); !errors.Is(err, storage.ErrFailed) {
					t.Fatalf("failed store reused: %v", err)
				}
				disk.PowerLoss()
				for range 2 {
					node, err := storage.Open("/node", opts)
					if err != nil {
						t.Fatal(err)
					}
					want, state := old, hard
					if test.newDurable {
						want = []raftpb.Entry{old[0], {Index: 2, Term: 2, Data: []byte("replacement")}}
						state = next
					}
					last, _ := node.LastIndex()
					got, err := node.Entries(1, last+1, math.MaxUint64)
					if err != nil || len(got) != len(want) || node.HardState() != state {
						t.Fatalf("recovered entries %v, state %v: %v", got, node.HardState(), err)
					}
					for i, e := range got {
						if string(e.Data) != string(want[i].Data) || e.Term != want[i].Term {
							t.Fatalf("recovered wrong entry: %+v", e)
						}
					}
					disk.PowerLoss()
				}
			})
		}
	}
}

func TestProcessCrashAfterManifestRename(t *testing.T) {
	disk := faultfs.New()
	opts := storage.Options{FS: disk, Identity: config.Config{ClusterID: "fault-test", NodeID: 1}}
	node, err := storage.Open("/node", opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Save([]raftpb.Entry{{Index: 1, Term: 1}}, raftpb.HardState{Term: 1, Commit: 1}); err != nil {
		t.Fatal(err)
	}
	disk.Arm(faultfs.Fault{Operation: faultfs.DirectorySync, Prefix: "node", Skip: 1})
	if err := node.Save([]raftpb.Entry{{Index: 2, Term: 1}}, raftpb.HardState{Term: 1, Commit: 2}); !errors.Is(err, faultfs.ErrInjected) {
		t.Fatalf("save: %v", err)
	}
	reopened, err := storage.Open("/node", opts)
	if err != nil || reopened.HardState().Commit != 2 {
		t.Fatalf("process restart: %v, %v", reopened, err)
	}
	disk.PowerLoss()
	reopened, err = storage.Open("/node", opts)
	if err != nil || reopened.HardState().Commit != 2 {
		t.Fatalf("power loss after process restart: %v, %v", reopened, err)
	}
}

func TestTailTruncationFailure(t *testing.T) {
	for _, op := range []faultfs.Operation{faultfs.Truncate, faultfs.FileSync} {
		t.Run(string(op), func(t *testing.T) {
			disk := faultfs.New()
			opts := storage.Options{FS: disk, Identity: config.Config{ClusterID: "fault-test", NodeID: 1}}
			s, err := storage.Open("/node", opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Save([]raftpb.Entry{{Index: 1, Term: 1}}, raftpb.HardState{Term: 1, Commit: 1}); err != nil {
				t.Fatal(err)
			}
			name := path.Join("/node", "seg-00000000000000000002-00000000000000000001.lm")
			f, err := disk.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write([]byte("LMR")); err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(f.Sync(), f.Close()); err != nil {
				t.Fatal(err)
			}
			disk.Arm(faultfs.Fault{Operation: op, Prefix: "seg-"})
			if _, err := storage.Open("/node", opts); !errors.Is(err, faultfs.ErrInjected) {
				t.Fatalf("open: %v", err)
			}
			disk.PowerLoss()
			if r, err := storage.Inspect("/node", disk); err != nil || r.Commit != 1 || r.IncompleteTailBytes != 3 {
				t.Fatalf("inspect = %+v, %v", r, err)
			}
			if _, err := storage.Open("/node", opts); err != nil {
				t.Fatal(err)
			}
			if r, err := storage.Inspect("/node", disk); err != nil || r.IncompleteTailBytes != 0 {
				t.Fatalf("inspect after reopen = %+v, %v", r, err)
			}
		})
	}
}
