# Operator guide

## Provision and start

Decide the cluster identifier, voter IDs, literal IP endpoints and storage paths before initialization. Use distinct peer and stream authorities. See the [configuration reference](CONFIGURATION.md) for required certificate identities. Each voter must use a directory on a local filesystem with reliable synchronization and locking.

Initialize each new voter once with `logmantle node init --file node.toml`. Start a previously initialized voter with `logmantle node run --file node.toml`. Startup fails when a required manifest or segment is missing, identity differs, or another process owns the directory. Changing addresses or certificate paths requires a restart. Membership remains fixed.

## Inspect and operate

Use `logmantle node status --file node.toml` to inspect lifecycle state, term, known leader, durable commit, applied index, event high-water mark and capacity. On the leader, Followers gives each follower ID, acknowledged match index and lag in Raft entries relative to the durable last index. The Prometheus gauge logmantle_raft_replication_lag_entries uses a fixed voter label. These counts include bookkeeping and uncommitted entries. A follower can be healthy while refusing leader operations. Readiness performs a bounded quorum read. Use `/metrics` on the loopback operator endpoint for operation latency and admission, peer queue and delivery, storage synchronization and capacity metrics.

Pass `--target`, `--cluster`, `--node`, `--ca`, `--cert` and `--key` to the client. Use the reported voter hint after a not-leader response. Use the original principal, producer, sequence and payload when retrying a mutation whose result is uncertain. A transport timeout may follow durable commitment. Checkpoints store acknowledged consumer progress in the log.

## Stop and recover

Send SIGTERM or SIGINT and allow the process to stop. A four-second outer deadline bounds shutdown. An admitted mutation without a receipt may have committed. Restart with the original configuration identity and directory. Use `logmantle storage inspect <directory>` on stopped storage. A missing or corrupt referenced record requires investigation. The executable does not repair corruption or bootstrap replacement voters.

The [Compose guide](COMPOSE.md) covers the disposable demonstration. Keep demonstration certificates and data separate from operational material.

## Verify release artifacts

Use the release tag for the source checkout. Match the archive to its source revision and inspect the reported version. Verify each downloaded archive against its SHA-256 sidecar before extracting it. Run the version, configuration validation and healthy simulation checks in the archive's usage guide.

The [verification workflow](../.github/workflows/verify.yml) runs native Linux tests, the Compose demonstration and the Linux amd64 archive verification. From the same source revision, run `make release-audit release-build release-verify TARGET=darwin/arm64` on native Darwin arm64. Set `TARGET=linux/amd64` on native Linux amd64. Set `DIST` to a separate directory when rebuilding an archive for byte comparison.

See the [release notes](RELEASE-NOTES.md) for the experimental scope and supported archive targets.

For controlled migration, read [offline backup and restore](RECOVERY.md). The [candidate notes](RELEASE-NOTES.md) include the rolling restart order.
