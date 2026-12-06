// Package demokit issues ephemeral certificates for local demonstrations and measurements.
package demokit

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/secure"
)

type Files map[string][]byte

type Credentials struct {
	Nodes  [4]Files
	Client Files
}

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func NewCredentials(cluster string) (Credentials, error) {
	var out Credentials
	now := time.Now()
	peer, err := newAuthority("Logmantle demonstration peer CA", now)
	if err != nil {
		return out, err
	}
	stream, err := newAuthority("Logmantle demonstration stream CA", now)
	if err != nil {
		return out, err
	}
	for id := uint64(1); id <= 3; id++ {
		files := make(Files)
		err = peer.issue(files, "peer", secure.PeerName(cluster, id), now, x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth)
		if err != nil {
			return out, err
		}
		err = stream.issue(files, "stream", secure.StreamServerName(cluster, id), now, x509.ExtKeyUsageServerAuth)
		if err != nil {
			return out, err
		}
		out.Nodes[id] = files
	}
	out.Client = make(Files)
	err = stream.issue(out.Client, "stream", secure.StreamClientName(cluster, "demo"), now, x509.ExtKeyUsageClientAuth)
	return out, err
}

func newAuthority(label string, now time.Time) (authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return authority{}, err
	}
	number, err := serial()
	if err != nil {
		return authority{}, err
	}
	template := &x509.Certificate{
		SerialNumber: number, Subject: pkix.Name{CommonName: label},
		NotBefore: now.Add(-5 * time.Minute), NotAfter: now.Add(7 * 24 * time.Hour),
		BasicConstraintsValid: true, IsCA: true, MaxPathLenZero: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return authority{}, err
	}
	cert, err := x509.ParseCertificate(der)
	return authority{cert, key}, err
}

func (a authority) issue(files Files, prefix, name string, now time.Time, usage ...x509.ExtKeyUsage) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	number, err := serial()
	if err != nil {
		return err
	}
	template := &x509.Certificate{
		SerialNumber: number, DNSNames: []string{name},
		NotBefore: now.Add(-5 * time.Minute), NotAfter: a.cert.NotAfter,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usage,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	if err != nil {
		return err
	}
	encoded, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	files[prefix+"-ca.pem"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw})
	files[prefix+".pem"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	files[prefix+"-key.pem"] = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encoded})
	return nil
}

func serial() (*big.Int, error) {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, err
	}
	return n.Add(n, big.NewInt(1)), nil
}

// WriteDirectory makes a fresh private directory. Existing credentials cannot
// be overwritten, including when an earlier provisioning attempt was partial.
func (files Files) WriteDirectory(dir string) error {
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for name, data := range files {
		path := filepath.Join(dir, name)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, writeErr := f.Write(data)
		closeErr := f.Close()
		if writeErr != nil {
			return fmt.Errorf("write %s: %w", name, writeErr)
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func TLSFiles(dir, prefix string) config.TLSFiles {
	return config.TLSFiles{
		CA: filepath.Join(dir, prefix+"-ca.pem"), Cert: filepath.Join(dir, prefix+".pem"),
		Key: filepath.Join(dir, prefix+"-key.pem"),
	}
}
