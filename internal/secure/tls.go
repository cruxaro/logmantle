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
	"golang.org/x/sys/unix"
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
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("TLS material must be a readable regular file")
	}
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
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

// pem.Decode can skip malformed blocks and tls.X509KeyPair ignores a private
// key embedded in the public certificate file. Require every byte outside
// certificate blocks to be whitespace, including the start of the bundle.
func certificates(data []byte) ([]*x509.Certificate, error) {
	var chain []*x509.Certificate
	for data = bytes.TrimSpace(data); len(data) != 0; data = bytes.TrimSpace(data) {
		if len(chain) == 16 || !bytes.HasPrefix(data, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, errors.New("expected a chain of at most 16 PEM certificates")
		}
		block, rest := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 ||
			bytes.Count(data[:len(data)-len(rest)], []byte("-----BEGIN ")) != 1 {
			return nil, errors.New("invalid PEM certificate block")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse TLS certificate: %w", err)
		}
		chain = append(chain, cert)
		data = rest
	}
	if len(chain) == 0 {
		return nil, errors.New("empty TLS certificate bundle")
	}
	return chain, nil
}

func Load(files config.TLSFiles) (Material, error) {
	var m Material
	ca, err := readMaterial(files.CA, false)
	if err != nil {
		return m, fmt.Errorf("read TLS roots: %w", err)
	}
	roots, err := certificates(ca)
	if err != nil {
		return m, fmt.Errorf("invalid TLS authority bundle: %w", err)
	}
	m.Roots = x509.NewCertPool()
	m.authorityKeys = map[[32]byte]bool{}
	for _, root := range roots {
		if !root.IsCA {
			return m, errors.New("invalid TLS certificate authority")
		}
		m.authorityKeys[sha256.Sum256(root.RawSubjectPublicKeyInfo)] = true
		m.Roots.AddCert(root)
	}
	cert, err := readMaterial(files.Cert, false)
	if err != nil {
		return m, fmt.Errorf("read TLS certificate: %w", err)
	}
	chain, err := certificates(cert)
	if err != nil {
		return m, fmt.Errorf("invalid TLS certificate chain: %w", err)
	}
	key, err := readMaterial(files.Key, true)
	if err != nil {
		return m, fmt.Errorf("read TLS private key: %w", err)
	}
	// Restrict the key input too. X509KeyPair otherwise skips unrelated
	// PEM blocks and can include their arbitrary type names in diagnostics.
	key = bytes.TrimSpace(key)
	block, rest := pem.Decode(key)
	if block == nil || len(rest) != 0 || len(block.Headers) != 0 ||
		(block.Type != "PRIVATE KEY" && block.Type != "RSA PRIVATE KEY" && block.Type != "EC PRIVATE KEY") ||
		!bytes.HasPrefix(key, []byte("-----BEGIN "+block.Type+"-----")) ||
		bytes.Count(key, []byte("-----BEGIN ")) != 1 {
		return m, errors.New("expected a single unencrypted PEM private key")
	}
	pair, err := tls.X509KeyPair(bytes.TrimSpace(cert), key)
	if err != nil {
		return m, fmt.Errorf("load TLS key pair: %w", err)
	}
	if len(pair.Certificate) != len(chain) {
		return m, errors.New("inconsistent TLS certificate chain")
	}
	pair.Leaf = chain[0]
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
