# Logmantle

Logmantle is a Go project for a replicated event log. The development CLI currently reports its version and validates a node's TOML configuration.

```sh
make smoke
bin/logmantle config validate --file logmantle.toml
make verify
```

Go 1.27.4 is the development baseline. See [SPEC.md](SPEC.md) for scope and limits, [PLANS.md](PLANS.md) for milestone gates and [PROGRESS.md](PROGRESS.md) for verification evidence.

Licensed under Apache-2.0.
