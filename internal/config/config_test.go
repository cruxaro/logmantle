package config

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/orivstelq/logmantle/internal/limits"
)

func TestDecode(t *testing.T) {
	base := "cluster_id = 'test-1'\nnode_id = 1\n"
	atLimit := base + "#" + strings.Repeat("x", limits.ConfigBytes-len(base)-1)
	tests := []struct {
		name, input string
		valid       bool
	}{
		{"valid", base, true},
		{"max bytes", atLimit, true},
		{"oversized", atLimit + "x", false},
		{"unknown", base + "unknown = 1", false},
		{"nested unknown", base + "[unknown]\nx = 1", false},
		{"duplicate", base + "node_id = 2", false},
		{"bad syntax", base + "[", false},
		{"missing cluster", "node_id = 1", false},
		{"missing node", "cluster_id = 'x'", false},
		{"invalid ID", "cluster_id = 'x'\nnode_id = 4", false},
		{"negative ID", "cluster_id = 'x'\nnode_id = -1", false},
		{"invalid cluster", "cluster_id = 'X'\nnode_id = 1", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := Decode(strings.NewReader(test.input))
			if (err == nil) != test.valid || test.valid && (cfg.ClusterID != "test-1" || cfg.NodeID != 1) {
				t.Fatalf("Decode = %#v, %v", cfg, err)
			}
		})
	}
}

func TestDecodeReadError(t *testing.T) {
	_, err := Decode(errorReader{})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v", err)
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
