package main

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/orivstelq/logmantle/internal/sim"
	"github.com/spf13/cobra"
)

func simulationCommand() *cobra.Command {
	var options sim.Options
	var machine bool
	command := &cobra.Command{
		Use: "sim", Short: "Run a deterministic Raft fault scenario", Args: cobra.NoArgs,
		Long: "Run a deterministic fault scenario. Available scenarios are " + strings.Join(sim.Names(), ", ") + " and all.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			names := []string{options.Scenario}
			all := options.Scenario == "all"
			if all {
				names = sim.Names()
			}
			reports := make([]sim.Report, 0, len(names))
			failures := 0
			for _, name := range names {
				run := options
				run.Scenario = name
				report, err := sim.Run(run)
				if err != nil {
					return err
				}
				if report.Failure != nil {
					failures++
				}
				reports = append(reports, report)
			}
			out := cmd.OutOrStdout()
			if machine {
				var value any = reports[0]
				if all {
					value = reports
				}
				if err := json.NewEncoder(out).Encode(value); err != nil {
					return err
				}
			} else {
				for _, report := range reports {
					if failure := report.Failure; failure != nil {
						if _, err := fmt.Fprintf(out, "FAIL %s seed=%d time=%d %s %s\nReproduce with %s\n",
							report.Scenario, report.Seed, failure.Time, failure.Invariant, failure.Detail, failure.Reproduce); err != nil {
							return err
						}
					} else if _, err := fmt.Fprintf(out, "PASS %s seed=%d steps=%d operations=%d checker=%s\n",
						report.Scenario, report.Seed, report.Steps, len(report.History), report.Checker); err != nil {
						return err
					}
				}
			}
			if failures != 0 {
				return fmt.Errorf("%d simulation scenario(s) did not pass", failures)
			}
			return nil
		},
	}
	command.Flags().StringVar(&options.Scenario, "scenario", "healthy", "named scenario or all")
	command.Flags().Uint64Var(&options.Seed, "seed", 1, "deterministic schedule seed")
	command.Flags().IntVar(&options.MaxSteps, "max-steps", sim.DefaultSteps, "maximum scheduled transitions")
	command.Flags().BoolVar(&machine, "json", false, "emit a JSON report with trace and operation history")
	return command
}
