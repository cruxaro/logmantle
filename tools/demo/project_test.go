package main

import (
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/secure"
)

func TestProvisionedIdentitiesAndPermissions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	project, err := provision(dir, "172.30.247.0/24", 17850)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provision(dir, "172.30.248.0/24", 17850); err == nil {
		t.Fatal("existing credentials were replaced")
	}
	loaded, err := loadProject(dir)
	if err != nil || loaded.Name != project.Name {
		t.Fatalf("project round trip: %v", err)
	}
	for id := uint64(1); id <= 3; id++ {
		folder := filepath.Join(dir, voter(id))
		cfg, err := config.Load(filepath.Join(folder, "node.toml"))
		if err != nil || cfg.NodeID != id {
			t.Fatalf("voter config: %v", err)
		}
		peer, err := secure.Load(demokit.TLSFiles(folder, "peer"))
		if err != nil {
			t.Fatal(err)
		}
		stream, err := secure.Load(demokit.TLSFiles(folder, "stream"))
		if err != nil {
			t.Fatal(err)
		}
		if !peer.Disjoint(stream) {
			t.Fatal("trust roots overlap")
		}
		for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth} {
			if err := peer.VerifyLocal(secure.PeerName(cluster, id), usage); err != nil {
				t.Fatal(err)
			}
		}
		if err := stream.VerifyLocal(secure.StreamServerName(cluster, id), x509.ExtKeyUsageServerAuth); err != nil {
			t.Fatal(err)
		}
		if entries, err := os.ReadDir(folder); err != nil || len(entries) != 7 {
			t.Fatalf("unexpected voter material: %v %v", entries, err)
		}
		if info, err := os.Stat(filepath.Join(folder, "peer-key.pem")); err != nil || info.Mode().Perm() != 0600 {
			t.Fatalf("key permissions: %v %v", info, err)
		}
	}
	client, err := secure.Load(demokit.TLSFiles(filepath.Join(dir, "client"), "stream"))
	if err != nil {
		t.Fatal(err)
	}
	actor, ok := secure.StreamPrincipal(client.Certificate.Leaf, cluster)
	if !ok || actor != "demo" {
		t.Fatal("client principal mismatch")
	}
}
