// Release archives use the deterministic tar and gzip framing emitted by archive.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
)

func TestReleaseArchiveFraming(t *testing.T) {
	target := target{"linux", "amd64"}
	const doc = "Plain text release instructions.\n"
	path := filepath.Join(t.TempDir(), "USAGE.md")
	if err := os.WriteFile(path, []byte(doc), 0600); err != nil {
		t.Fatal(err)
	}
	expected := []archiveMember{{"USAGE.md", path, 0644}}
	var raw bytes.Buffer
	w := tar.NewWriter(&raw)
	if err := w.WriteHeader(&tar.Header{Name: target.name() + "/USAGE.md", Typeflag: tar.TypeReg, Mode: 0644, Size: int64(len(doc))}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte(doc)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	compress := func(data []byte) []byte {
		t.Helper()
		var buf bytes.Buffer
		w := gzip.NewWriter(&buf)
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	data := raw.Bytes()
	good := compress(data)
	dir := t.TempDir()
	if err := extract(good, dir, target, expected); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "USAGE.md")); err != nil || string(got) != doc {
		t.Fatalf("extracted document %q: %v", got, err)
	}
	badPadding := bytes.Clone(data)
	badPadding[512+len(doc)] = 1
	badCRC := bytes.Clone(good)
	badCRC[len(badCRC)-8] ^= 1
	badLength := bytes.Clone(good)
	badLength[len(badLength)-4] ^= 1
	changedDoc := bytes.Clone(data)
	changedDoc[512] ^= 1
	for name, encoded := range map[string][]byte{
		"modified-document":      compress(changedDoc),
		"missing-terminator":     compress(data[:len(data)-1024]),
		"short-terminator":       compress(data[:len(data)-512]),
		"nonzero-file-padding":   compress(badPadding),
		"trailing-tar-content":   compress(append(bytes.Clone(data), 'x')),
		"trailing-physical-byte": append(bytes.Clone(good), 0),
		"second-gzip-stream":     append(bytes.Clone(good), compress(nil)...),
		"truncated-gzip-footer":  good[:len(good)-1],
		"wrong-gzip-checksum":    badCRC,
		"wrong-gzip-length":      badLength,
	} {
		t.Run(name, func(t *testing.T) {
			if err := extract(encoded, t.TempDir(), target, expected); err == nil {
				t.Fatal("archive verification succeeded")
			}
		})
	}
}
