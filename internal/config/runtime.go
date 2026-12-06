package config

import (
	"errors"
	"fmt"
	"net/netip"
	"time"
)

// Runtime configures the process without changing its persisted identity.
type Runtime struct {
	OperatorListen    string    `toml:"operator_listen"`
	ClientListen      string    `toml:"client_listen"`
	ClientTLS         *TLSFiles `toml:"client_tls"`
	ClientConnections int       `toml:"client_connections"`
	DataDir           string    `toml:"data_dir"`
	PeerListen        string    `toml:"peer_listen"`
	PeerTLS           TLSFiles  `toml:"peer_tls"`
	Peers             []Peer    `toml:"peers"`
	TickMS            int       `toml:"tick_ms"`
	PeerTimeoutMS     int       `toml:"peer_timeout_ms"`
	Queue             int       `toml:"peer_queue"`
	Connections       int       `toml:"peer_connections"`
}

type Peer struct {
	ID      uint64 `toml:"id"`
	Address string `toml:"address"`
}

type TLSFiles struct {
	CA   string `toml:"ca"`
	Cert string `toml:"cert"`
	Key  string `toml:"key"`
}

func (t TLSFiles) Validate() error {
	if t.CA == "" || t.Cert == "" || t.Key == "" {
		return errors.New("TLS requires CA, certificate and key paths")
	}
	return nil
}

func (c Config) Identity() Config {
	return Config{ClusterID: c.ClusterID, NodeID: c.NodeID}
}

func (c Config) Node() (Runtime, error) {
	if err := c.Identity().Validate(); err != nil {
		return Runtime{}, err
	}
	if c.Runtime == nil {
		return Runtime{}, errors.New("node commands require [runtime] configuration")
	}
	r := *c.Runtime
	r.Peers = append([]Peer(nil), r.Peers...)
	if r.OperatorListen == "" {
		r.OperatorListen = fmt.Sprintf("127.0.0.1:%d", 7900+c.NodeID)
	}
	op, err := netip.ParseAddrPort(r.OperatorListen)
	if err != nil || !validAddress(r.OperatorListen, true) || !op.Addr().IsLoopback() ||
		r.OperatorListen == r.PeerListen || r.OperatorListen == r.ClientListen {
		return Runtime{}, errors.New("operator listener must be a separate loopback IP:port")
	}
	if r.TickMS == 0 {
		r.TickMS = 100
	}
	if r.PeerTimeoutMS == 0 {
		r.PeerTimeoutMS = 500
	}
	if r.Queue == 0 {
		r.Queue = 16
	}
	if r.Connections == 0 {
		r.Connections = 8
	}
	if r.DataDir == "" || !validAddress(r.PeerListen, true) {
		return Runtime{}, errors.New("runtime requires a data directory and peer listener IP:port")
	}
	if err := r.PeerTLS.Validate(); err != nil {
		return Runtime{}, fmt.Errorf("peer TLS: %w", err)
	}
	if r.TickMS < 20 || r.TickMS > 1000 || r.PeerTimeoutMS < 50 || r.PeerTimeoutMS > 3000 ||
		r.Queue < 1 || r.Queue > 64 || r.Connections < 2 || r.Connections > 16 {
		return Runtime{}, errors.New("runtime timing, queue or connection limit outside supported range")
	}
	if r.ClientListen != "" || r.ClientTLS != nil || r.ClientConnections != 0 {
		if !validAddress(r.ClientListen, true) || r.ClientListen == r.PeerListen || r.ClientTLS == nil {
			return Runtime{}, errors.New("client service requires a separate listener and TLS paths")
		}
		if err := r.ClientTLS.Validate(); err != nil {
			return Runtime{}, fmt.Errorf("client TLS: %w", err)
		}
		if r.ClientConnections == 0 {
			r.ClientConnections = 8
		}
		if r.ClientConnections < 1 || r.ClientConnections > 16 {
			return Runtime{}, errors.New("client connection limit must be between 1 and 16")
		}
	}
	if len(r.Peers) != 3 {
		return Runtime{}, errors.New("runtime requires exactly three peers")
	}
	var ids [4]bool
	addresses := make(map[netip.AddrPort]bool, 3)
	for _, p := range r.Peers {
		ap, _ := netip.ParseAddrPort(p.Address)
		if p.ID < 1 || p.ID > 3 || ids[p.ID] || !validAddress(p.Address, false) || addresses[ap] {
			return Runtime{}, errors.New("runtime peers must have distinct voter IDs and routable IP:port addresses")
		}
		ids[p.ID], addresses[ap] = true, true
	}
	return r, nil
}

func validAddress(s string, listener bool) bool {
	ap, err := netip.ParseAddrPort(s)
	return err == nil && ap.Port() != 0 && ap.Addr().Zone() == "" && !ap.Addr().Is4In6() &&
		!ap.Addr().IsMulticast() && (listener || !ap.Addr().IsUnspecified())
}

func (r Runtime) Tick() time.Duration { return time.Duration(r.TickMS) * time.Millisecond }
func (r Runtime) PeerTimeout() time.Duration {
	return time.Duration(r.PeerTimeoutMS) * time.Millisecond
}
