package nodehost

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

var ErrOwned = errors.New("data directory is already owned by a node process")

// LockDirectory holds the lock on the directory inode and creates no recovery
// artifacts. The OS releases the lock if the process exits.
func LockDirectory(dir string) (*os.File, error) {
	// Storage joins filenames onto the cleaned directory. Traversing ".."
	// through a symlink can identify a different directory at the OS boundary.
	clean := filepath.Clean(dir)
	fd, err := unix.Open(clean, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open data directory: %w", err)
	}
	f := os.NewFile(uintptr(fd), clean)
	if clean != dir {
		requested, err := os.Stat(dir)
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("resolve data directory: %w", err)
		}
		actual, err := f.Stat()
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("stat data directory: %w", err)
		}
		if !os.SameFile(requested, actual) {
			f.Close()
			return nil, errors.New("data directory resolves differently after path normalization")
		}
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, ErrOwned
		}
		return nil, fmt.Errorf("lock data directory: %w", err)
	}
	return f, nil
}
