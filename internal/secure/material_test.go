package secure_test

import (
	"bytes"
	"os"
	"testing"

	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/testkit"
)

func TestCertificateFilesContainOnlyCertificates(t *testing.T) {
	files := testkit.NewAuthority(t, "issuer").Issue(t, testkit.PeerCertificate("test", 1))
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	cert, key, ca := read(files.Cert), read(files.Key), read(files.CA)
	for _, path := range []string{files.Cert, files.CA} {
		original := read(path)
		for _, bad := range [][]byte{
			bytes.Join([][]byte{original, key}, nil),
			bytes.Join([][]byte{key, original}, nil),
			append([]byte("-----BEGIN CERTIFICATE-----\nbroken\n"), original...),
			append([]byte("unexpected\n"), original...),
		} {
			write(path, bad)
			if _, err := secure.Load(files); err == nil {
				t.Fatal("accepted unsafe public PEM material")
			}
		}
		write(path, original)
	}
	write(files.Cert, bytes.Join([][]byte{cert, ca}, []byte("\n")))
	if _, err := secure.Load(files); err != nil {
		t.Fatal(err)
	}
	write(files.Key, bytes.Join([][]byte{cert, key}, nil))
	if _, err := secure.Load(files); err == nil {
		t.Fatal("accepted a key file with unrelated PEM blocks")
	}
	write(files.Key, key)
	if err := os.Symlink(files.Key, files.Key+".link"); err != nil {
		t.Fatal(err)
	}
	files.Key += ".link"
	if _, err := secure.Load(files); err == nil {
		t.Fatal("accepted a private key symlink")
	}
}
