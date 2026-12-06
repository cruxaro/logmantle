package main

import (
	"fmt"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/spf13/cobra"
)

func nodeCommand() *cobra.Command {
	root := &cobra.Command{Use: "node", Short: "Initialize and run a Logmantle node"}
	var path string
	root.PersistentFlags().StringVar(&path, "file", "logmantle.toml", "node configuration path")
	root.AddCommand(&cobra.Command{
		Use: "init", Short: "Initialize a new voter in an empty data directory", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(path)
			if err != nil {
				return err
			}
			if err := nodehost.Initialize(cfg); err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), "node initialized")
			return err
		},
	}, &cobra.Command{
		Use: "run", Short: "Run an initialized node", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(path)
			if err != nil {
				return err
			}
			node, err := nodehost.Start(cmd.Context(), cfg)
			if err != nil {
				return err
			}
			return node.Wait()
		},
	})
	return root
}
