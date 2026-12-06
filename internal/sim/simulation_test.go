package sim

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
)

var regressionSeeds = []uint64{0, 1, 42, 0x6c6f676d616e746c}

func mustRun(t *testing.T, options Options) Report {
	t.Helper()
	report, err := Run(options)
	if err != nil {
		t.Fatal(err)
	}
	if report.Failure != nil || report.Checker != "ok" {
		t.Fatalf("scenario %s seed %d checker=%s failure=%+v, reproduce with %s",
			report.Scenario, report.Seed, report.Checker, report.Failure, report.Reproduce())
	}
	return report
}

func TestRegressionScenarios(t *testing.T) {
	if len(Names()) != 18 {
		t.Fatalf("got %d scenarios, want 18", len(Names()))
	}
	for _, name := range Names() {
		for _, seed := range regressionSeeds {
			t.Run(fmt.Sprintf("%s/seed-%d", name, seed), func(t *testing.T) {
				mustRun(t, Options{Scenario: name, Seed: seed, MaxSteps: DefaultSteps})
			})
		}
	}
}

func TestNormalizedReplay(t *testing.T) {
	for _, name := range Names() {
		t.Run(name, func(t *testing.T) {
			options := Options{Scenario: name, Seed: 42, MaxSteps: DefaultSteps}
			left, right := mustRun(t, options), mustRun(t, options)
			if !reflect.DeepEqual(left, right) {
				for i := 0; i < min(len(left.Trace), len(right.Trace)); i++ {
					if left.Trace[i] != right.Trace[i] {
						t.Fatalf("trace differs at event %d, left=%+v right=%+v", i, left.Trace[i], right.Trace[i])
					}
				}
				t.Fatalf("normalized report differs for %s", left.Reproduce())
			}
		})
	}
}

func TestGeneratedSeeds(t *testing.T) {
	const generatedSeedCount = 64
	random := rand.New(rand.NewPCG(20261206, 37001))
	names := Names()
	for i := range generatedSeedCount {
		seed := random.Uint64()
		name := names[i%len(names)]
		t.Run(fmt.Sprintf("%s/seed-%d", name, seed), func(t *testing.T) {
			mustRun(t, Options{Scenario: name, Seed: seed, MaxSteps: DefaultSteps})
		})
	}
}

func TestBoundedFailureReport(t *testing.T) {
	options := Options{Scenario: "healthy", Seed: 42, MaxSteps: 4}
	report, err := Run(options)
	if err != nil || report.Steps != 4 || report.Failure == nil || report.Failure.Invariant != "INV-09" {
		t.Fatalf("missing bounded failure: %+v, %v", report.Failure, err)
	}
	result, err := json.Marshal(report)
	if err != nil || !strings.Contains(string(result), `"scenario":"healthy"`) || !strings.Contains(report.Reproduce(), "--seed 42 --max-steps 4") {
		t.Fatalf("invalid reproduction report: %s, %v", result, err)
	}
	replay, err := Run(options)
	if err != nil || !reflect.DeepEqual(report, replay) {
		t.Fatalf("failure did not reproduce: %+v, %v", replay.Failure, err)
	}
	for _, bad := range []Options{
		{Scenario: "missing", MaxSteps: 1},
		{Scenario: "healthy", MaxSteps: 0},
		{Scenario: "healthy", MaxSteps: MaxSteps + 1},
	} {
		if _, err := Run(bad); err == nil {
			t.Fatalf("accepted invalid options %+v", bad)
		}
	}
}
