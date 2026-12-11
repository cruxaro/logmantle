package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/spf13/cobra"
)

func nodeStatusCommand(path *string) *cobra.Command {
	return &cobra.Command{
		Use: "status", Short: "Read a node's loopback operational status", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(*path)
			if err != nil {
				return err
			}
			r, err := cfg.Node()
			if err != nil {
				return err
			}
			transport := &http.Transport{DisableKeepAlives: true}
			client := &http.Client{Transport: transport, Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			req, err := http.NewRequestWithContext(cmd.Context(), http.MethodGet, "http://"+r.OperatorListen+"/status", nil)
			if err != nil {
				return err
			}
			response, err := client.Do(req)
			if err != nil {
				return err
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				return fmt.Errorf("node status returned HTTP %d", response.StatusCode)
			}
			const limit = 16 << 10
			data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
			if err != nil {
				return err
			}
			if len(data) > limit {
				return errors.New("operator status response exceeds size limit")
			}
			// A different process can own this unauthenticated loopback port.
			// Never copy its response bytes or diagnostics to the terminal.
			// Decode the array as a slice first. JSON silently discards
			// excess elements when unmarshalling into a fixed Go array.
			var responseStatus struct {
				consensus.Status
				Followers []consensus.FollowerProgress
			}
			if err := json.Unmarshal(data, &responseStatus); err != nil {
				return errors.New("invalid operator status for the configured voter")
			}
			status := responseStatus.Status
			if status.ID != cfg.NodeID ||
				status.Term == 0 || status.Leader > 3 || status.IsLeader && status.Leader != status.ID ||
				status.Applied < 3 || status.Applied > status.Commit || status.Commit > status.Last ||
				status.Last > limits.Entries || status.Events > status.Applied-3 ||
				status.Pending < 0 || status.Pending > limits.Operations ||
				status.StorageBytes < 1 || status.StorageBytes > limits.StorageBytes ||
				status.StorageSegments < 1 || status.StorageSegments > limits.Segments ||
				status.Stopped && status.IsLeader || !setFollowerProgress(&status, responseStatus.Followers) {
				return errors.New("invalid operator status for the configured voter")
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(status)
		},
	}
}

func setFollowerProgress(status *consensus.Status, followers []consensus.FollowerProgress) bool {
	// Older voters omit progress. An explicit zero pair likewise carries
	// no replication evidence.
	if followers == nil {
		return true
	}
	if len(followers) != len(status.Followers) {
		return false
	}
	pair := [2]consensus.FollowerProgress(followers)
	if pair == ([2]consensus.FollowerProgress{}) {
		return true
	}
	if !status.IsLeader {
		return false
	}
	for i, follower := range pair {
		id := uint64(i + 1)
		if id >= status.ID {
			id++
		}
		if follower.ID != id || follower.Match > status.Last || follower.Lag != status.Last-follower.Match {
			return false
		}
	}
	status.Followers = pair
	return true
}
