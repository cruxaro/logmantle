package main

import (
	"bytes"
	"path/filepath"
	"testing"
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
