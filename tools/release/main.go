// Command release builds and checks deterministic release archives.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	version    = "v0.2.0"
	toolchain  = "go1.27.5"
	maxArchive = 40 << 20
	maxBinary  = 32 << 20
)

type target struct{ os, arch string }

func parseTarget(value string) (target, error) {
	switch value {
	case "darwin/arm64":
		return target{"darwin", "arm64"}, nil
	case "linux/amd64":
		return target{"linux", "amd64"}, nil
	default:
		return target{}, fmt.Errorf("release does not include target %q", value)
	}
}

func (t target) name() string { return "logmantle-" + version + "-" + t.os + "-" + t.arch }
func (t target) native() bool { return t.os == runtime.GOOS && t.arch == runtime.GOARCH }

type archiveMember struct {
	name, source string
	mode         int64
}

var members = []archiveMember{
	{"logmantle", "", 0755}, // The executable source comes from the pinned build.
	{"LICENSE", "LICENSE", 0644},
	{"THIRD_PARTY_NOTICES.txt", "THIRD_PARTY_NOTICES.txt", 0644},
	{"CONFIGURATION.md", "docs/CONFIGURATION.md", 0644},
	{"node1.toml", "examples/node1.toml", 0644},
	{"node2.toml", "examples/node2.toml", 0644},
	{"node3.toml", "examples/node3.toml", 0644},
	{"RECOVERY.md", "docs/RECOVERY.md", 0644},
	{"USAGE.md", "docs/RELEASE-USAGE.md", 0644},
	{"logmantle.toml", "logmantle.toml", 0644},
}

func limitedFile(path string, limit int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s exceeds size limit", filepath.Base(path))
	}
	return data, nil
}

func build(ctx context.Context, out string, t target) error {
	versionCmd := exec.CommandContext(ctx, "go", "version")
	versionCmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	have, err := versionCmd.Output()
	if err != nil || !strings.HasPrefix(string(have), "go version "+toolchain+" ") {
		return fmt.Errorf("release build requires %s", toolchain)
	}
	if err := os.MkdirAll(out, 0755); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "logmantle-release-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	binary := filepath.Join(dir, "logmantle")
	cmd := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false",
		"-ldflags", "-s -w -buildid= -X main.version="+version, "-o", binary, "./cmd/logmantle")
	cmd.Env = append(os.Environ(), "GOOS="+t.os, "GOARCH="+t.arch, "CGO_ENABLED=0", "GOTOOLCHAIN=local", "GOAMD64=v1", "GOARM64=v8.0", "GOFLAGS=", "GOEXPERIMENT=")
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("build %s: %w: %s", t.name(), err, output)
	}
	tmp, err := os.CreateTemp(out, ".release-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	hash := sha256.New()
	err = archive(io.MultiWriter(tmp, hash), t, binary)
	err = errors.Join(err, tmp.Close())
	if err != nil {
		return err
	}
	name := t.name() + ".tar.gz"
	path := filepath.Join(out, name)
	if err := os.Chmod(tmp.Name(), 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	sum := fmt.Sprintf("%x  %s\n", hash.Sum(nil), name)
	if err := os.WriteFile(path+".sha256", []byte(sum), 0644); err != nil {
		return err
	}
	return verify(ctx, path, t)
}

func archive(output io.Writer, t target, binary string) (err error) {
	compressed := gzip.NewWriter(output)
	content := tar.NewWriter(compressed)
	defer func() { err = errors.Join(err, content.Close(), compressed.Close()) }()
	for _, member := range members {
		source := member.source
		if source == "" {
			source = binary
		}
		data, err := limitedFile(source, maxBinary)
		if err != nil {
			return err
		}
		header := &tar.Header{Name: t.name() + "/" + member.name, Typeflag: tar.TypeReg, Mode: member.mode, Size: int64(len(data)), ModTime: time.Unix(0, 0)}
		if err := content.WriteHeader(header); err != nil {
			return err
		}
		if _, err := content.Write(data); err != nil {
			return err
		}
	}
	return nil
}

func verify(ctx context.Context, path string, t target) error {
	data, err := limitedFile(path, maxArchive)
	if err != nil {
		return err
	}
	expected := fmt.Sprintf("%x  %s\n", sha256.Sum256(data), filepath.Base(path))
	sum, err := limitedFile(path+".sha256", 512)
	if err != nil {
		return err
	}
	if string(sum) != expected {
		return errors.New("archive SHA-256 mismatch")
	}
	dir, err := os.MkdirTemp("", "logmantle-extract-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := extract(data, dir, t, members); err != nil {
		return err
	}
	if t.native() {
		binary := filepath.Join(dir, "logmantle")
		for _, step := range []struct {
			args     []string
			expected string
		}{
			{[]string{"version"}, "logmantle " + version + "\n"},
			{[]string{"config", "validate", "--file", filepath.Join(dir, "logmantle.toml")}, "configuration valid\n"},
			{[]string{"sim", "--scenario", "healthy", "--seed", "42"}, ""},
		} {
			stepCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			output, err := exec.CommandContext(stepCtx, binary, step.args...).CombinedOutput()
			cancel()
			if err != nil || step.expected != "" && string(output) != step.expected {
				return fmt.Errorf("extracted executable %v: %v: %s", step.args, err, output)
			}
		}
	}
	fmt.Printf("%s size=%d native_execution=%t SHA-256 %s", filepath.Base(path), len(data), t.native(), expected)
	return nil
}

func extract(data []byte, dir string, t target, expected []archiveMember) error {
	source := bytes.NewReader(data)
	compressed, err := gzip.NewReader(source)
	if err != nil {
		return err
	}
	defer compressed.Close()
	compressed.Multistream(false)
	payload := &io.LimitedReader{R: compressed, N: maxArchive}
	content := tar.NewReader(payload)
	for _, member := range expected {
		h, err := content.Next()
		if err != nil {
			return err
		}
		if h.Name != t.name()+"/"+member.name || h.Typeflag != tar.TypeReg || h.Mode != member.mode || h.Size <= 0 || h.Size > maxBinary {
			return fmt.Errorf("unexpected archive member at %s", member.name)
		}
		raw, err := io.ReadAll(content)
		if err != nil {
			return err
		}
		if member.name == "logmantle" {
			if err := verifyBinary(raw, t); err != nil {
				return err
			}
		} else {
			want, err := limitedFile(member.source, maxBinary)
			if err != nil {
				return err
			}
			if !bytes.Equal(raw, want) {
				return fmt.Errorf("archive member %s differs from committed input", member.name)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, member.name), raw, os.FileMode(member.mode)); err != nil {
			return err
		}
	}
	// The release writer pads the final file to a 512-byte block and writes
	// two zero blocks. tar.Reader permits physical EOF in place of either
	// terminator block, so check the exact writer format here.
	const block = 512
	consumed := maxArchive - payload.N
	padding := (block - consumed%block) % block
	footer := make([]byte, padding+2*block)
	if _, err := io.ReadFull(payload, footer); err != nil {
		return fmt.Errorf("read tar footer: %w", err)
	}
	if len(bytes.Trim(footer, "\x00")) != 0 {
		return errors.New("invalid release tar footer")
	}
	// Reading through gzip EOF checks its checksum and length. With
	// multistream disabled, source then starts at any additional bytes.
	var extra [1]byte
	if _, err := io.ReadFull(compressed, extra[:]); err == nil {
		return errors.New("unexpected data after tar footer")
	} else if !errors.Is(err, io.EOF) {
		return fmt.Errorf("read gzip footer: %w", err)
	}
	if source.Len() != 0 {
		return errors.New("unexpected data after gzip stream")
	}
	return nil
}

func verifyBinary(data []byte, t target) error {
	info, err := buildinfo.Read(bytes.NewReader(data))
	if err != nil {
		return err
	}
	if info.GoVersion != toolchain || info.Path != "github.com/orivstelq/logmantle/cmd/logmantle" {
		return fmt.Errorf("unexpected executable build info: %s %s", info.GoVersion, info.Path)
	}
	settings := map[string]string{}
	for _, setting := range info.Settings {
		settings[setting.Key] = setting.Value
	}
	for key, want := range map[string]string{"GOOS": t.os, "GOARCH": t.arch, "CGO_ENABLED": "0", "-trimpath": "true"} {
		if settings[key] != want {
			return fmt.Errorf("unexpected %s build setting %q", key, settings[key])
		}
	}
	if (t.arch == "amd64" && settings["GOAMD64"] != "v1") || (t.arch == "arm64" && settings["GOARM64"] != "v8.0") {
		return errors.New("executable architecture baseline does not match the release target")
	}
	workspace, err := os.Getwd()
	if err != nil {
		return err
	}
	if bytes.Contains(data, []byte(workspace)) {
		return errors.New("executable embeds the build workspace path")
	}
	return nil
}

func run() error {
	out := flag.String("out", "dist", "artifact output or verification directory")
	platform := flag.String("target", runtime.GOOS+"/"+runtime.GOARCH, "target OS and architecture")
	flag.Parse()
	if flag.NArg() != 1 {
		return errors.New("choose build or verify")
	}
	t, err := parseTarget(*platform)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	switch flag.Arg(0) {
	case "build":
		return build(ctx, *out, t)
	case "verify":
		return verify(ctx, filepath.Join(*out, t.name()+".tar.gz"), t)
	default:
		return errors.New("choose build or verify")
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
