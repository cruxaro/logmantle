package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/spf13/cobra"
)

// Source builds use this release version by default.
var version = "v0.2.0"

func command() *cobra.Command {
	root := &cobra.Command{Use: "logmantle", Short: "Logmantle streaming engine", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(&cobra.Command{
		Use: "version", Short: "Print the build version", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintln(cmd.OutOrStdout(), "logmantle "+version)
			return err
		},
	})
	group := &cobra.Command{Use: "config", Short: "Work with node configuration"}
	var path string
	validate := &cobra.Command{
		Use: "validate", Short: "Validate a TOML configuration", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if _, err := config.Load(path); err != nil {
				return err
			}
			_, err := fmt.Fprintln(cmd.OutOrStdout(), "configuration valid")
			return err
		},
	}
	validate.Flags().StringVar(&path, "file", "logmantle.toml", "configuration path")
	group.AddCommand(validate)
	root.AddCommand(group)
	store := &cobra.Command{Use: "storage", Short: "Work with a node's durable log"}
	recoveryCommands(store)
	store.AddCommand(&cobra.Command{
		Use: "inspect <directory>", Short: "Check a stopped node's storage without modifying it", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			owner, err := nodehost.LockDirectory(args[0])
			if err != nil {
				return err
			}
			defer owner.Close()
			r, err := storage.Inspect(args[0], nil)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(),
				"cluster=%s node=%d segments=%d last_index=%d commit=%d incomplete_tail_bytes=%d\n",
				r.ClusterID, r.NodeID, r.Segments, r.LastIndex, r.Commit, r.IncompleteTailBytes)
			return err
		},
	})
	root.AddCommand(store, simulationCommand(), nodeCommand(), appendCommandCLI(), fetchCommandCLI(), checkpointCommandCLI())
	return root
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := command().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
