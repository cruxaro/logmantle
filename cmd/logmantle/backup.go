package main

import (
	"encoding/json"
	"github.com/orivstelq/logmantle/internal/recovery"
	"github.com/spf13/cobra"
)

func recoveryCommands(store *cobra.Command) {
	run := func(op func([]string) (recovery.Report, error)) func(*cobra.Command, []string) error {
		return func(cmd *cobra.Command, args []string) error {
			r, err := op(args)
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(r)
		}
	}
	var cluster, digest string
	restore := &cobra.Command{Use: "restore <image> <new-directory>", Short: "Install a pinned backup as three new offline voters", Args: cobra.ExactArgs(2), RunE: run(func(a []string) (recovery.Report, error) { return recovery.Restore(a[0], a[1], cluster, digest) })}
	restore.Flags().StringVar(&cluster, "cluster", "", "fresh cluster ID")
	restore.Flags().StringVar(&digest, "sha256", "", "trusted lowercase SHA-256 from backup")
	for _, name := range []string{"cluster", "sha256"} {
		if err := restore.MarkFlagRequired(name); err != nil {
			panic(err)
		}
	}
	store.AddCommand(restore, &cobra.Command{Use: "backup <new-image> <voter-dir> <voter-dir> <voter-dir>", Short: "Snapshot three agreeing, stopped voters", Args: cobra.ExactArgs(4), RunE: run(func(a []string) (recovery.Report, error) { return recovery.Backup(a[0], a[1:]) })}, &cobra.Command{Use: "verify-backup <image>", Short: "Check snapshot integrity and replay its committed log", Args: cobra.ExactArgs(1), RunE: run(func(a []string) (recovery.Report, error) { return recovery.Verify(a[0]) })})
}
