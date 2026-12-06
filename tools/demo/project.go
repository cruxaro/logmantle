package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/pelletier/go-toml/v2"
)

const cluster = "logmantle-demo"

var projectPattern = regexp.MustCompile(`^logmantle-demo-[0-9a-f]{16}$`)

type project struct {
	Name     string
	Subnet   string
	BasePort int
	dir      string
	network  netip.Prefix
}

func (p *project) validate() error {
	prefix, err := netip.ParsePrefix(p.Subnet)
	if err != nil || !prefix.Addr().Is4() || !prefix.Addr().IsPrivate() || prefix.Bits() != 24 || prefix != prefix.Masked() {
		return errors.New("choose an unused private IPv4 /24 network with a zero host part")
	}
	if p.BasePort < 1024 || p.BasePort > 65532 || !projectPattern.MatchString(p.Name) {
		return errors.New("invalid demonstration project or base port")
	}
	p.network = prefix
	return nil
}

func provision(dir, subnet string, base int) (*project, error) {
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	p := &project{Name: cluster + "-" + hex.EncodeToString(id[:]), Subnet: subnet, BasePort: base, dir: dir}
	if err := p.validate(); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return nil, fmt.Errorf("create a fresh credentials directory: %w", err)
	}
	issued, err := demokit.NewCredentials(cluster)
	if err != nil {
		return nil, err
	}
	peers := make([]config.Peer, 0, 3)
	for id := uint64(1); id <= 3; id++ {
		address := netip.AddrPortFrom(p.ip(id), 7800).String()
		peers = append(peers, config.Peer{ID: id, Address: address})
	}
	for id := uint64(1); id <= 3; id++ {
		const creds = "/run/logmantle"
		stream := demokit.TLSFiles(creds, "stream")
		cfg := config.Config{ClusterID: cluster, NodeID: id, Runtime: &config.Runtime{
			DataDir: "/var/lib/logmantle/voter", PeerListen: "0.0.0.0:7800", ClientListen: "0.0.0.0:7850",
			OperatorListen: "127.0.0.1:7900", Peers: peers, PeerTLS: demokit.TLSFiles(creds, "peer"), ClientTLS: &stream,
			TickMS: 100, PeerTimeoutMS: 300, Queue: 16, Connections: 8, ClientConnections: 8,
		}}
		if _, err := cfg.Node(); err != nil {
			return nil, err
		}
		data, err := toml.Marshal(cfg)
		if err != nil {
			return nil, err
		}
		issued.Nodes[id]["node.toml"] = data
		if err := issued.Nodes[id].WriteDirectory(filepath.Join(dir, voter(id))); err != nil {
			return nil, err
		}
	}
	if err := issued.Client.WriteDirectory(filepath.Join(dir, "client")); err != nil {
		return nil, err
	}
	data, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, "project.json"), data, 0600); err != nil {
		return nil, err
	}
	return p, nil
}

func loadProject(dir string) (*project, error) {
	data, err := os.ReadFile(filepath.Join(dir, "project.json"))
	if err != nil {
		return nil, err
	}
	p := &project{dir: dir}
	if err := json.Unmarshal(data, p); err != nil {
		return nil, err
	}
	return p, p.validate()
}

func (p *project) ip(id uint64) netip.Addr {
	address := p.network.Addr().As4()
	address[3] = byte(10 + id)
	return netip.AddrFrom4(address)
}

func (p *project) endpoint(id uint64) string {
	return fmt.Sprintf("127.0.0.1:%d", p.BasePort+int(id))
}

func voter(id uint64) string { return fmt.Sprintf("node%d", id) }
