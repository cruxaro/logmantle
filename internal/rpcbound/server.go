// Package rpcbound applies connection, handshake and stream limits to RPC listeners.
package rpcbound

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
)

type listener struct {
	net.Listener
	slots  chan struct{}
	closed chan struct{}
	once   sync.Once
}

func Limit(l net.Listener, connections int) net.Listener {
	return &listener{Listener: l, slots: make(chan struct{}, connections), closed: make(chan struct{})}
}

func (l *listener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.closed:
		return nil, net.ErrClosed
	}
	conn, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &limitedConn{Conn: conn, release: func() { <-l.slots }}, nil
}

func (l *listener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

type limitedConn struct {
	net.Conn
	release func()
	once    sync.Once
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

func Server(tlsConfig *tls.Config, receive, send int, streams uint32) *grpc.Server {
	return grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)),
		grpc.ConnectionTimeout(2*time.Second), grpc.MaxConcurrentStreams(streams),
		grpc.MaxRecvMsgSize(receive), grpc.MaxSendMsgSize(send), grpc.MaxHeaderListSize(8<<10),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 30 * time.Second, MaxConnectionAge: 5 * time.Minute, MaxConnectionAgeGrace: 2 * time.Second}))
}

func TLSState(ctx context.Context) (tls.ConnectionState, bool) {
	remote, ok := peer.FromContext(ctx)
	if !ok {
		return tls.ConnectionState{}, false
	}
	info, ok := remote.AuthInfo.(credentials.TLSInfo)
	return info.State, ok && len(info.State.VerifiedChains) != 0 && len(info.State.PeerCertificates) != 0
}
