# Operator guide

## Provision and start

Decide the cluster identifier, voter IDs, literal IP endpoints and storage paths before initialization. Use distinct peer and stream authorities. See the [configuration reference](CONFIGURATION.md) for required certificate identities. Each voter must use a directory on a local filesystem with reliable synchronization and locking.

Initialize each new voter once with `logmantle node init --file node.toml`. Start a previously initialized voter with `logmantle node run --file node.toml`. Startup fails when a required manifest or segment is missing, identity differs, or another process owns the directory. Changing addresses or certificate paths requires a restart. Membership remains fixed.

## Inspect and operate

Use `logmantle node status --file node.toml` to inspect lifecycle state, term, known leader, durable commit, applied index, event high-water mark and capacity. A follower can be healthy while refusing leader operations. Readiness performs a bounded quorum read. Use `/metrics` on the loopback operator endpoint for operation latency and admission, peer queue and delivery, storage synchronization and capacity metrics.

Pass `--target`, `--cluster`, `--node`, `--ca`, `--cert` and `--key` to the client. Use the reported voter hint after a not-leader response. Use the original principal, producer, sequence and payload when retrying a mutation whose result is uncertain. A transport timeout may follow durable commitment. Checkpoints store acknowledged consumer progress in the log.

## Stop and recover

Send SIGTERM or SIGINT and allow the process to stop. A four-second outer deadline bounds shutdown. An admitted mutation without a receipt may have committed. Restart with the original configuration identity and directory. Use `logmantle storage inspect <directory>` on stopped storage. A missing or corrupt referenced record requires investigation. The executable does not repair corruption or bootstrap replacement voters.

The [Compose guide](COMPOSE.md) covers the disposable demonstration. Keep demonstration certificates and data separate from operational material.

## Prepare artifacts for publication review

The private [verification workflow](../.github/workflows/verify.yml) can run against the selected branch or commit. Require passing native Linux, Compose and candidate jobs. Download the Linux amd64 archive and its SHA-256 sidecar from the candidate job. On native Darwin arm64, run `make release-audit release-candidate release-verify TARGET=darwin/arm64` from the same source revision. Use a separate output directory when independently rebuilding an archive for byte comparison.

Check both archives against the verification record and review the [draft release notes](RELEASE-NOTES.md). The candidate workflow retains artifacts in private CI. After publication authorization, confirm the owner-approved version and commit, then repeat artifact verification for that exact source and version before transferring the verified archives, checksum sidecars and final notes to the approved release.
