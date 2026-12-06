package testkit

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
)

// Partition routes the test cluster through six loopback links. Update copies
// each group's membership and cuts active connections across the new boundary.
func Partition(t testing.TB, cfgs [4]config.Config) func([4]uint8) {
	t.Helper()
	var links [4][4]*link
	for from := 1; from <= 3; from++ {
		for i, p := range cfgs[from].Runtime.Peers {
			if p.ID == uint64(from) {
				continue
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			l := &link{listener: listener, target: p.Address, active: map[net.Conn]net.Conn{}}
			cfgs[from].Runtime.Peers[i].Address = listener.Addr().String()
			links[from][p.ID] = l
			l.work.Go(l.accept)
			t.Cleanup(func() { l.listener.Close(); l.block(true); l.work.Wait() })
		}
	}
	return func(groups [4]uint8) {
		for from := 1; from <= 3; from++ {
			for to := 1; to <= 3; to++ {
				if l := links[from][to]; l != nil {
					l.block(groups[from] != groups[to])
				}
			}
		}
	}
}

type link struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	blocked  bool
	active   map[net.Conn]net.Conn
	work     sync.WaitGroup
}

func (l *link) block(blocked bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.blocked = blocked
	if blocked {
		for a, b := range l.active {
			a.Close()
			b.Close()
		}
	}
}

func (l *link) accept() {
	for {
		a, err := l.listener.Accept()
		if err != nil {
			return
		}
		l.mu.Lock()
		if l.blocked {
			l.mu.Unlock()
			a.Close()
			continue
		}
		b, err := net.DialTimeout("tcp", l.target, 100*time.Millisecond)
		if err != nil {
			l.mu.Unlock()
			a.Close()
			continue
		}
		l.active[a] = b
		l.mu.Unlock()
		l.work.Go(func() {
			defer func() {
				a.Close()
				b.Close()
				l.mu.Lock()
				delete(l.active, a)
				l.mu.Unlock()
			}()
			copied := make(chan struct{})
			go func() { io.Copy(a, b); a.Close(); b.Close(); close(copied) }()
			io.Copy(b, a)
			a.Close()
			b.Close()
			<-copied
		})
	}
}
