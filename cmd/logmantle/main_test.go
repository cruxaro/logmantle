package main

import (
	"bytes"
	"path/filepath"

	"github.com/orivstelq/logmantle/internal/config"
	"testing"

	"github.com/orivstelq/logmantle/internal/storage"
)

func TestCommand(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want string
		fail bool
	}{
		{"version", []string{"version"}, "logmantle v0.1.0-dev\n", false},
		{"validate", []string{"config", "validate", "--file", "../../logmantle.toml"}, "configuration valid\n", false},
		{"missing", []string{"config", "validate", "--file", filepath.Join(t.TempDir(), "missing")}, "", true},
		{"unexpected argument", []string{"version", "extra"}, "", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cmd := command()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetArgs(test.args)
			if err := cmd.Execute(); (err != nil) != test.fail || out.String() != test.want {
				t.Fatalf("output = %q, error = %v", out.String(), err)
			}
		})
	}
}

func TestInspectCommand(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	if _, err := storage.Open(dir, storage.Options{Identity: config.Config{ClusterID: "test", NodeID: 1}}); err != nil {
		t.Fatal(err)
	}
	cmd := command()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"storage", "inspect", dir})
	if err := cmd.Execute(); err != nil || out.String() != "cluster=test node=1 segments=0 last_index=0 commit=0 incomplete_tail_bytes=0\n" {
		t.Fatalf("inspect output = %q, error = %v", out.String(), err)
	}
}
