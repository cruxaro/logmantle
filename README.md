# Logmantle

Logmantle is a Go engine for one replicated event log. It integrates a durable segmented Raft log with static three-node consensus, restart replay, ordered internal appends and quorum-confirmed reads. The development CLI validates TOML configuration, inspects stopped-node storage and runs deterministic fault scenarios. Three initialized node processes can replicate through an authenticated gRPC peer transport.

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

Run `bin/logmantle node init --file examples/node1.toml` once for a new voter, then `bin/logmantle node run --file examples/node1.toml`. Create the parent data directory before initialization. Use a distinct configuration, data directory and peer certificate for each node ID. Use the peer DNS SAN and TLS usages specified in SPEC.md. Store private keys outside version control. Normal startup requires the original published voter state.

Go 1.27.4 is the development baseline. See [SPEC.md](SPEC.md) for guarantee boundaries, [PLANS.md](PLANS.md) for milestone gates, [INVARIANTS.md](INVARIANTS.md) for the test mapping and [PROGRESS.md](PROGRESS.md) for verification evidence.

Licensed under Apache-2.0.

## Client operations

Configure a stream listener with `runtime.client_listen` and a separate `runtime.client_tls` authority, certificate and key. Client commands take `--target IP:port --cluster ID --node VOTER --ca FILE --cert FILE --key FILE`. Append reads the binary payload from a file or standard input when given a dash. Fetch outputs protobuf JSON with base64 payloads.

```text
logmantle append <producer> <sequence> <file|->
logmantle fetch <offset> --max-records 64 --max-bytes 262144
logmantle checkpoint commit <group> <offset>
logmantle checkpoint read <group>
```
