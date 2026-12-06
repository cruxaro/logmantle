package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/orivstelq/logmantle/internal/sim"
)

func TestSimulationCommand(t *testing.T) {
	for _, test := range []struct {
		name  string
		args  []string
		fail  bool
		check func(*testing.T, string)
	}{
		{"human", []string{"--scenario", "healthy", "--seed", "42"}, false, func(t *testing.T, out string) {
			if !strings.Contains(out, "PASS healthy seed=42") {
				t.Fatalf("output = %q", out)
			}
		}},
		{"json", []string{"--scenario", "concurrent-history", "--seed", "42", "--json"}, false, func(t *testing.T, out string) {
			var report sim.Report
			if err := json.Unmarshal([]byte(out), &report); err != nil || report.Seed != 42 || len(report.History) != 10 || report.Checker != "ok" {
				t.Fatalf("invalid JSON report: %+v, %v", report.Failure, err)
			}
		}},
		{"bounded-failure", []string{"--scenario", "healthy", "--seed", "42", "--max-steps", "4", "--json"}, true, func(t *testing.T, out string) {
			var report sim.Report
			if err := json.Unmarshal([]byte(out), &report); err != nil || report.Failure == nil || !strings.Contains(report.Failure.Reproduce, "--seed 42 --max-steps 4") {
				t.Fatalf("invalid JSON failure: %+v, %v", report.Failure, err)
			}
		}},
		{"unknown-scenario", []string{"--scenario", "unknown"}, true, func(t *testing.T, out string) {
			if out != "" {
				t.Fatalf("unexpected output %q", out)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cmd := command()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetArgs(append([]string{"sim"}, test.args...))
			if err := cmd.Execute(); (err != nil) != test.fail {
				t.Fatalf("error = %v, expected failure = %t", err, test.fail)
			}
			test.check(t, out.String())
		})
	}
}
