# Logmantle

Logmantle is a Go project for a replicated event log. The development CLI reports its version, validates TOML configuration and inspects stopped-node storage. The log implementation persists Raft entries and HardState, rotates segments and validates recovery boundaries.

```sh
make smoke
bin/logmantle config validate --file logmantle.toml
bin/logmantle storage inspect <directory>
make verify
make fuzz
```

Go 1.27.4 is the development baseline. See [SPEC.md](SPEC.md) for storage semantics, [PLANS.md](PLANS.md) for milestone gates and [PROGRESS.md](PROGRESS.md) for verification evidence.

Licensed under Apache-2.0.
