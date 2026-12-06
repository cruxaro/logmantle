// Package testkit creates ephemeral credentials and loopback configurations for tests.
package testkit

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/secure"
)

type Authority struct {
	key  *ecdsa.PrivateKey
	cert *x509.Certificate
	path string
}

func NewAuthority(t testing.TB, name string) Authority {
	t.Helper()
	key := privateKey(t)
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial(t), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
	}
	data, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(data)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name+".pem")
	writePEM(t, path, "CERTIFICATE", data)
	return Authority{key: key, cert: cert, path: path}
}

func (a Authority) Issue(t testing.TB, tmpl x509.Certificate) config.TLSFiles {
	t.Helper()
	key := privateKey(t)
	tmpl.SerialNumber = serial(t)
	tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	data, err := x509.CreateCertificate(rand.Reader, &tmpl, a.cert, &key.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}
	keyData, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	files := config.TLSFiles{CA: a.path, Cert: filepath.Join(dir, "leaf.pem"), Key: filepath.Join(dir, "key.pem")}
	writePEM(t, files.Cert, "CERTIFICATE", data)
	writePEM(t, files.Key, "PRIVATE KEY", keyData)
	return files
}

func PeerCertificate(cluster string, id uint64) x509.Certificate {
	now := time.Now()
	return x509.Certificate{
		DNSNames:    []string{secure.PeerName(cluster, id)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		NotBefore:   now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
	}
}

func privateKey(t testing.TB) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func serial(t testing.TB) *big.Int {
	t.Helper()
	value, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	return value.Add(value, big.NewInt(1))
}

func writePEM(t testing.TB, path, kind string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
		t.Fatal(err)
	}
}

func Addresses(t testing.TB, count int) []string {
	t.Helper()
	var addresses []string
	var sockets []net.Listener
	defer func() {
		for _, socket := range sockets {
			socket.Close()
		}
	}()
	for range count {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		sockets = append(sockets, l)
		addresses = append(addresses, l.Addr().String())
	}
	return addresses
}

func Configs(t testing.TB, cluster string) ([4]config.Config, Authority) {
	t.Helper()
	addresses := Addresses(t, 6)
	ca := NewAuthority(t, "peer-ca")
	var out [4]config.Config
	var peers []config.Peer
	for id := uint64(1); id <= 3; id++ {
		peers = append(peers, config.Peer{ID: id, Address: addresses[id-1]})
	}
	dir := t.TempDir()
	for id := uint64(1); id <= 3; id++ {
		out[id] = config.Config{ClusterID: cluster, NodeID: id, Runtime: &config.Runtime{
			DataDir: filepath.Join(dir, fmt.Sprint(id)), PeerListen: addresses[id-1], OperatorListen: addresses[id+2], Peers: append([]config.Peer(nil), peers...),
			PeerTLS: ca.Issue(t, PeerCertificate(cluster, id)), TickMS: 30, PeerTimeoutMS: 150, Queue: 8, Connections: 8,
		}}
	}
	return out, ca
}

func StreamConfigs(t testing.TB, cluster string) ([4]config.Config, config.TLSFiles, config.TLSFiles) {
	t.Helper()
	cfgs, _ := Configs(t, cluster)
	ca := NewAuthority(t, "stream-ca")
	addresses := Addresses(t, 3)
	now := time.Now()
	for id := uint64(1); id <= 3; id++ {
		cfgs[id].Runtime.ClientListen = addresses[id-1]
		files := ca.Issue(t, x509.Certificate{DNSNames: []string{secure.StreamServerName(cluster, id)},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)})
		cfgs[id].Runtime.ClientTLS = &files
	}
	client := func(actor string) config.TLSFiles {
		return ca.Issue(t, x509.Certificate{DNSNames: []string{secure.StreamClientName(cluster, actor)},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)})
	}
	return cfgs, client("operator"), client("reader")
}
