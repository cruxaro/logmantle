# Logmantle

Logmantle is a Go project for a replicated event log. The development CLI reports its version, validates TOML configuration and inspects stopped-node storage. The engine integrates a durable segmented Raft log with static three-node consensus, restart replay, ordered internal appends and ReadIndex-backed reads. Consensus runs through an internal host interface.

```sh
make smoke
bin/logmantle config validate --file logmantle.toml
bin/logmantle storage inspect <directory>
make verify
make fuzz
```

Go 1.27.4 is the development baseline. See [SPEC.md](SPEC.md) for storage semantics, [PLANS.md](PLANS.md) for milestone gates and [PROGRESS.md](PROGRESS.md) for verification evidence.

Licensed under Apache-2.0.
