# Logmantle

Logmantle is a Go engine for one replicated event log. It integrates a durable segmented Raft log with static three-node consensus, restart replay, ordered internal appends and quorum-confirmed reads. The development CLI validates TOML configuration, inspects stopped-node storage and runs deterministic fault scenarios. The replicated engine is available through an internal host interface.

```sh
make smoke
bin/logmantle config validate --file logmantle.toml
bin/logmantle storage inspect <directory>
bin/logmantle sim --scenario healthy --seed 42
bin/logmantle sim --scenario conflicting-suffix --seed 42 --max-steps 4000 --json
bin/logmantle sim --scenario all --seed 42
make verify fuzz coverage simulation
```

Use `bin/logmantle sim --help` for the scenario list. The JSON report includes operation history, a normalized trace and a reproduction command on failure. Simulation exits nonzero for invariant violations or inconclusive history checking.

Go 1.27.4 is the development baseline. See [SPEC.md](SPEC.md) for guarantee boundaries, [PLANS.md](PLANS.md) for milestone gates, [INVARIANTS.md](INVARIANTS.md) for the test mapping and [PROGRESS.md](PROGRESS.md) for verification evidence.

Licensed under Apache-2.0.
