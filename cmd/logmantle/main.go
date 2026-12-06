package main

import (
	"fmt"
	"os"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/spf13/cobra"
)

// Development builds retain this label until a release is cut.
const version = "v0.1.0-dev"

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
	return root
}

func main() {
	if err := command().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
