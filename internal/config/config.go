// Package config validates configuration shared by Logmantle nodes.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/pelletier/go-toml/v2"
)

type Config struct {
	ClusterID string   `toml:"cluster_id"`
	NodeID    uint64   `toml:"node_id"`
	Runtime   *Runtime `toml:"runtime"`
}

func ValidClusterID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func (c Config) Validate() error {
	if !ValidClusterID(c.ClusterID) {
		return errors.New("cluster_id must contain 1 to 64 lowercase ASCII letters, digits, or hyphens")
	}
	if c.NodeID < 1 || c.NodeID > 3 {
		return errors.New("node_id must be 1, 2, or 3")
	}
	return nil
}

func Decode(r io.Reader) (Config, error) {
	var c Config
	data, err := io.ReadAll(io.LimitReader(r, limits.ConfigBytes+1))
	if err != nil {
		return c, fmt.Errorf("read configuration: %w", err)
	}
	if len(data) > limits.ConfigBytes {
		return c, fmt.Errorf("configuration exceeds %d bytes", limits.ConfigBytes)
	}
	if err := toml.NewDecoder(bytes.NewReader(data)).DisallowUnknownFields().Decode(&c); err != nil {
		return c, fmt.Errorf("decode TOML: %w", err)
	}
	if err := c.Validate(); err != nil {
		return c, err
	}
	if c.Runtime != nil {
		_, err := c.Node()
		return c, err
	}
	return c, nil
}

func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open configuration: %w", err)
	}
	defer f.Close()
	return Decode(f)
}
