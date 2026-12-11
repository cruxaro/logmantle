package nodehost

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDirectoryLockAndStorageResolveSamePath(t *testing.T) {
	dir := t.TempDir()
	for _, sub := range []string{"node", "other/node", "other/child"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0700); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(filepath.Join(dir, "other/child"), link); err != nil {
		t.Fatal(err)
	}
	if lock, err := LockDirectory(link + "/../node"); err == nil {
		lock.Close()
		t.Fatal("locked a different directory from the normalized storage path")
	}
	lock, err := LockDirectory(dir + "/./node/")
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if _, err := LockDirectory(filepath.Join(dir, "node")); !errors.Is(err, ErrOwned) {
		t.Fatalf("expected guard against duplicate ownership, got %v", err)
	}
}
