# Logmantle v0.1.0

Logmantle v0.1.0 is the initial experimental engineering release. It runs one event partition on a static three-voter Raft group. Separate mutual TLS trust roots protect the peer and stream gRPC services.

- Append acknowledgements follow quorum durability, commitment and application. Fetch and checkpoint reads use a quorum-confirmed ReadIndex and wait for application through its index.
- Producers can retry the latest successful sequence with its original payload. Replicated checkpoints track consumer progress. Authentication scopes producer and checkpoint identities to a principal. Authenticated clients share access to the single stream.
- The executable provides explicit voter initialization, storage inspection, loopback status and Prometheus metrics, and deterministic fault simulation. The Compose demonstration exercises authenticated replication, leader failover and quorum restoration.
- The persistent format retains the original canonical append records and versioned stream mutations. Restart existing voters with their original directories and identities.

## Limits

Each voter is limited to 32 MiB of live log storage, 32,768 Raft entries and 512 segments. Log framing, retries, rejected commands, checkpoints and Raft bookkeeping consume capacity. There is no retention, compaction, snapshotting or dynamic membership. The service stops or rejects new mutations when it cannot safely proceed. A lost mutation response can leave its outcome unknown. [Full limits and supported operations](https://github.com/orivstelq/logmantle/blob/v0.1.0/README.md)

## Downloads

Native verification covers Darwin arm64 and Linux amd64. Each archive contains the v0.1.0 executable, an identity-only TOML configuration, usage instructions and the Apache-2.0 license. Verify the matching SHA-256 sidecar before extraction. Source and Compose builds at the release tag also report v0.1.0. [Operator guide](https://github.com/orivstelq/logmantle/blob/v0.1.0/docs/OPERATIONS.md) · [Compose demonstration](https://github.com/orivstelq/logmantle/blob/v0.1.0/docs/COMPOSE.md)
