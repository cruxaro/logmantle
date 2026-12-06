// Package secure binds TLS certificate identities to Logmantle trust domains.
package secure

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/orivstelq/logmantle/internal/config"
)

const materialLimit = 256 << 10

type Material struct {
	Certificate   tls.Certificate
	Roots         *x509.CertPool
	authorityKeys map[[32]byte]bool
}

func namespace(cluster string) string {
	hash := sha256.Sum256([]byte(cluster))
	id := hex.EncodeToString(hash[:])
	return id[:32] + "." + id[32:] + ".logmantle.invalid"
}

func PeerName(cluster string, id uint64) string {
	return fmt.Sprintf("node-%d.peer.%s", id, namespace(cluster))
}

func readMaterial(path string, private bool) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("TLS material must be a readable regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		return nil, errors.New("TLS material must be a regular file")
	}
	if private && st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("TLS private key permissions must be owner-only")
	}
	data, err := io.ReadAll(io.LimitReader(f, materialLimit+1))
	if len(data) > materialLimit {
		return nil, errors.New("TLS material exceeds size limit")
	}
	return data, err
}

func Load(files config.TLSFiles) (Material, error) {
	var m Material
	ca, err := readMaterial(files.CA, false)
	if err != nil {
		return m, fmt.Errorf("read TLS roots: %w", err)
	}
	m.Roots = x509.NewCertPool()
	m.authorityKeys = map[[32]byte]bool{}
	for ca = bytes.TrimSpace(ca); len(ca) != 0; ca = bytes.TrimSpace(ca) {
		block, rest := pem.Decode(ca)
		if block == nil || block.Type != "CERTIFICATE" {
			return m, errors.New("invalid TLS authority bundle")
		}
		root, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !root.IsCA || len(m.authorityKeys) >= 16 {
			return m, errors.New("invalid TLS certificate authority")
		}
		m.authorityKeys[sha256.Sum256(root.RawSubjectPublicKeyInfo)] = true
		m.Roots.AddCert(root)
		ca = rest
	}
	if len(m.authorityKeys) == 0 {
		return m, errors.New("empty TLS authority bundle")
	}
	cert, err := readMaterial(files.Cert, false)
	if err != nil {
		return m, fmt.Errorf("read TLS certificate: %w", err)
	}
	key, err := readMaterial(files.Key, true)
	if err != nil {
		return m, fmt.Errorf("read TLS private key: %w", err)
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return m, fmt.Errorf("load TLS key pair: %w", err)
	}
	if pair.Leaf == nil {
		pair.Leaf, err = x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			return m, err
		}
	}
	m.Certificate = pair
	return m, nil
}

func (m Material) VerifyLocal(name string, purpose x509.ExtKeyUsage) error {
	if m.Certificate.Leaf.IsCA || !hasUsage(m.Certificate.Leaf, purpose) {
		return errors.New("TLS leaf lacks the required explicit usage")
	}
	intermediates := x509.NewCertPool()
	for _, raw := range m.Certificate.Certificate[1:] {
		cert, err := x509.ParseCertificate(raw)
		if err != nil {
			return err
		}
		intermediates.AddCert(cert)
	}
	_, err := m.Certificate.Leaf.Verify(x509.VerifyOptions{
		DNSName: name, Roots: m.Roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{purpose},
	})
	return err
}

func hasUsage(c *x509.Certificate, purpose x509.ExtKeyUsage) bool {
	for _, usage := range c.ExtKeyUsage {
		if usage == purpose {
			return true
		}
	}
	return false
}

func DNSIdentity(c *x509.Certificate, name string, purpose x509.ExtKeyUsage) bool {
	return !c.IsCA && len(c.DNSNames) == 1 && c.DNSNames[0] == name && hasUsage(c, purpose)
}

func (m Material) Server() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{m.Certificate},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: m.Roots,
		SessionTicketsDisabled: true,
	}
}

func (m Material) Client(name string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{m.Certificate},
		RootCAs: m.Roots, ServerName: name,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 || !DNSIdentity(state.PeerCertificates[0], name, x509.ExtKeyUsageServerAuth) {
				return errors.New("unexpected TLS recipient identity")
			}
			return nil
		},
	}
}

func StreamServerName(cluster string, id uint64) string {
	return fmt.Sprintf("node-%d.stream.%s", id, namespace(cluster))
}

func StreamClientName(cluster, actor string) string {
	return "client-" + actor + ".stream." + namespace(cluster)
}

func StreamPrincipal(cert *x509.Certificate, cluster string) (string, bool) {
	if cert.IsCA || len(cert.DNSNames) != 1 || !hasUsage(cert, x509.ExtKeyUsageClientAuth) {
		return "", false
	}
	name, ok := strings.CutSuffix(cert.DNSNames[0], ".stream."+namespace(cluster))
	if !ok {
		return "", false
	}
	actor, ok := strings.CutPrefix(name, "client-")
	return actor, ok
}

func (m Material) Disjoint(other Material) bool {
	for k := range m.authorityKeys {
		if other.authorityKeys[k] {
			return false
		}
	}
	return true
}
