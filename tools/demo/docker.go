package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const configuration = "/run/logmantle/node.toml"

func command(ctx context.Context, limit time.Duration, env []string, input io.Reader, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdin = input
	output, err := cmd.CombinedOutput()
	value := strings.TrimSpace(string(output))
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		// Command output can include build diagnostics. Certificate bytes are
		// streamed only to a disconnected one-off container via stdin.
		return value, fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, value)
	}
	return value, nil
}

func (p *project) compose(ctx context.Context, args ...string) (string, error) {
	env := []string{"DEMO_PROJECT=" + p.Name, "DEMO_SUBNET=" + p.Subnet}
	for id := uint64(1); id <= 3; id++ {
		key := strconv.FormatUint(id, 10)
		env = append(env, "DEMO_IP"+key+"="+p.ip(id).String(), "DEMO_PORT"+key+"="+strconv.Itoa(p.BasePort+int(id)))
	}
	base := []string{"compose", "--project-name", p.Name, "--file", "deploy/compose.yml"}
	return command(ctx, 35*time.Second, env, nil, append(base, args...)...)
}

func localEngine(ctx context.Context) error {
	host := os.Getenv("DOCKER_HOST")
	if host == "" || os.Getenv("DOCKER_CONTEXT") != "" {
		value, err := command(ctx, 5*time.Second, nil, nil, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
		if err != nil {
			return err
		}
		host = value
	}
	if !strings.HasPrefix(host, "unix:///") {
		return errors.New("the demonstration requires a local Docker Unix socket")
	}
	name, err := command(ctx, 8*time.Second, nil, nil, "info", "--format", "{{.OSType}}/{{.Architecture}}")
	if err != nil {
		return err
	}
	if !strings.HasPrefix(name, "linux/") {
		return fmt.Errorf("expected a Linux Docker engine, got %q", name)
	}
	fmt.Println("Docker engine", name)
	return nil
}

func (p *project) subnetAvailable(ctx context.Context) error {
	list, err := command(ctx, 8*time.Second, nil, nil, "network", "ls", "--quiet")
	if err != nil {
		return err
	}
	ids := strings.Fields(list)
	if len(ids) == 0 {
		return nil
	}
	raw, err := command(ctx, 10*time.Second, nil, nil, append([]string{"network", "inspect"}, ids...)...)
	if err != nil {
		return err
	}
	var networks []struct {
		Name string
		IPAM struct{ Config []struct{ Subnet string } }
	}
	if err := json.Unmarshal([]byte(raw), &networks); err != nil {
		return err
	}
	for _, n := range networks {
		for _, c := range n.IPAM.Config {
			other, err := netip.ParsePrefix(c.Subnet)
			if err == nil && p.network.Overlaps(other) {
				return fmt.Errorf("demonstration subnet %s overlaps Docker network %s (%s). Use a fresh state directory and another -subnet", p.network, n.Name, other)
			}
		}
	}
	return nil
}

func (p *project) image() string { return p.Name + ":local" }
func (p *project) volume(kind string, id uint64) string {
	return fmt.Sprintf("%s_%s%d", p.Name, kind, id)
}
func (p *project) archives(id uint64) ([]byte, error) {
	var output bytes.Buffer
	writer := tar.NewWriter(&output)
	for _, name := range []string{"node.toml", "peer-ca.pem", "peer.pem", "peer-key.pem", "stream-ca.pem", "stream.pem", "stream-key.pem"} {
		data, err := os.ReadFile(filepath.Join(p.dir, voter(id), name))
		if err != nil {
			return nil, err
		}
		if err := writer.WriteHeader(&tar.Header{Name: name, Mode: 0400, Size: int64(len(data))}); err != nil {
			return nil, err
		}
		if _, err := writer.Write(data); err != nil {
			return nil, err
		}
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

func (p *project) initialize(ctx context.Context) error {
	if err := p.subnetAvailable(ctx); err != nil {
		return err
	}
	volumes, err := p.ownedVolumes(ctx)
	if err != nil {
		return err
	}
	if len(volumes) != 0 {
		return errors.New("first-run initialization requires a project without existing volumes. Recover or reset the demonstration explicitly")
	}
	label := "io.logmantle.demo=" + p.Name
	if _, err := command(ctx, 5*time.Minute, nil, nil, "build", "--label", label, "--tag", p.image(), "."); err != nil {
		return err
	}
	if _, err := p.compose(ctx, "create", "--no-build"); err != nil {
		return fmt.Errorf("create project on %s, check for subnet overlaps and occupied client ports: %w", p.Subnet, err)
	}
	for id := uint64(1); id <= 3; id++ {
		data, err := p.archives(id)
		if err != nil {
			return err
		}
		mounts := p.mounts(id, false)
		args := []string{"run", "--rm", "--interactive", "--network", "none", "--read-only", "--user", "0:0",
			"--cap-drop", "ALL", "--cap-add", "CHOWN", "--cap-add", "DAC_OVERRIDE", "--cap-add", "FOWNER", "--security-opt", "no-new-privileges",
			"--entrypoint", "/bin/sh"}
		args = append(args, mounts...)
		args = append(args, p.image(), "-ec", `
test ! -e /var/lib/logmantle/voter
test -z "$(ls -A /run/logmantle)"
umask 077
cd /run/logmantle
tar -xf -
chmod 0400 ./*
chown 10001:10001 ./*
chmod 0500 /run/logmantle
chown 10001:10001 /run/logmantle
chmod 0700 /var/lib/logmantle
chown 10001:10001 /var/lib/logmantle
`)
		if _, err := command(ctx, 25*time.Second, nil, bytes.NewReader(data), args...); err != nil {
			return fmt.Errorf("stage voter %d: %w", id, err)
		}
		args = []string{"run", "--rm", "--network", "none", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges"}
		args = append(args, p.mounts(id, true)...)
		args = append(args, p.image(), "node", "init", "--file", configuration)
		if _, err := command(ctx, 25*time.Second, nil, nil, args...); err != nil {
			return fmt.Errorf("initialize voter %d: %w", id, err)
		}
		fmt.Printf("Initialized %s in its own volume\n", voter(id))
	}
	return os.WriteFile(filepath.Join(p.dir, "initialized"), []byte(p.Name+"\n"), 0600)
}

func (p *project) mounts(id uint64, readOnly bool) []string {
	creds := "type=volume,src=" + p.volume("tls", id) + ",dst=/run/logmantle"
	if readOnly {
		creds += ",readonly"
	}
	return []string{"--mount", "type=volume,src=" + p.volume("data", id) + ",dst=/var/lib/logmantle", "--mount", creds}
}

// Verify labels even on partially created projects before touching resources.
func (p *project) ownedVolumes(ctx context.Context) ([]string, error) {
	list, err := command(ctx, 8*time.Second, nil, nil, "volume", "ls", "--format", "{{.Name}}")
	if err != nil {
		return nil, err
	}
	var names []string
	for _, name := range strings.Fields(list) {
		if strings.HasPrefix(name, p.Name+"_") {
			label, err := command(ctx, 8*time.Second, nil, nil, "volume", "inspect", "--format", `{{index .Labels "io.logmantle.demo"}}`, name)
			if err != nil {
				return nil, err
			}
			if label != p.Name {
				return nil, fmt.Errorf("refusing to use volume %s without demonstration ownership", name)
			}
			names = append(names, name)
		}
	}
	return names, nil
}

func (p *project) verifyOwnership(ctx context.Context) error {
	if _, err := p.ownedVolumes(ctx); err != nil {
		return err
	}
	for _, resource := range []string{"container", "network"} {
		args := []string{resource, "ls", "--quiet", "--filter", "label=com.docker.compose.project=" + p.Name}
		if resource == "container" {
			args = append(args, "--all")
		}
		raw, err := command(ctx, 8*time.Second, nil, nil, args...)
		if err != nil {
			return err
		}
		field := ".Labels"
		if resource == "container" {
			field = ".Config.Labels"
		}
		for _, id := range strings.Fields(raw) {
			label, err := command(ctx, 8*time.Second, nil, nil, resource, "inspect", "--format", `{{index `+field+` "io.logmantle.demo"}}`, id)
			if err != nil {
				return err
			}
			if label != p.Name {
				return fmt.Errorf("refusing to use %s %s without demonstration ownership", resource, id)
			}
		}
	}
	return nil
}

func (p *project) up(ctx context.Context, nodes ...string) error {
	if _, err := os.Stat(filepath.Join(p.dir, "initialized")); err != nil {
		return fmt.Errorf("explicit initialization is required: %w", err)
	}
	volumes, err := p.ownedVolumes(ctx)
	if err != nil {
		return err
	}
	found := make(map[string]bool, len(volumes))
	for _, name := range volumes {
		found[name] = true
	}
	for id := uint64(1); id <= 3; id++ {
		if !found[p.volume("data", id)] || !found[p.volume("tls", id)] {
			return fmt.Errorf("voter %d has a missing volume. Startup aborted", id)
		}
	}
	_, err = p.compose(ctx, append([]string{"up", "--detach", "--no-build", "--no-recreate", "--wait", "--wait-timeout", "25"}, nodes...)...)
	return err
}

func (p *project) down(ctx context.Context, destroy bool) error {
	if err := p.verifyOwnership(ctx); err != nil {
		return err
	}
	args := []string{"down", "--timeout", "6"}
	if destroy {
		args = append(args, "--volumes")
	}
	_, err := p.compose(ctx, args...)
	if err != nil || !destroy {
		return err
	}
	remaining, err := p.ownedVolumes(ctx)
	if err != nil {
		return err
	}
	if len(remaining) != 0 {
		return fmt.Errorf("remaining demonstration volumes: %v", remaining)
	}
	fmt.Printf("Removed the containers, network and volumes for %s\n", p.Name)
	// Retain host credentials and the uniquely named local image for inspection.
	err = os.Remove(filepath.Join(p.dir, "initialized"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
