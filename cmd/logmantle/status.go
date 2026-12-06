package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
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
			_, err = cmd.OutOrStdout().Write(data)
			return err
		},
	}
}
