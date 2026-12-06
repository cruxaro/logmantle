package nodehost

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

var ErrOwned = errors.New("data directory is already owned by a node process")

// LockDirectory holds the lock on the directory inode and creates no recovery
// artifacts. The OS releases the lock if the process exits.
func LockDirectory(dir string) (*os.File, error) {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open data directory: %w", err)
	}
	f := os.NewFile(uintptr(fd), dir)
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, ErrOwned
		}
		return nil, fmt.Errorf("lock data directory: %w", err)
	}
	return f, nil
}
