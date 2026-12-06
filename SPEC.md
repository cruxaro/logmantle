# Logmantle v0.1.0 specification

Logmantle targets a static three-node Raft group for one event partition. The development CLI reports v0.1.0-dev. Cluster identifiers contain 1 to 64 lowercase ASCII letters, digits or hyphens. Each node has a stable ID in the set {1, 2, 3}. A storage directory belongs to exactly one node and cluster.

M0 provides the Cobra CLI, strict TOML validation, platform and resource baselines, and package ownership. The storage package owns durability, the consensus package owns RawNode and application state, and the simulator owns node scheduling and deterministic faults. The host drives time with discrete ticks. An outbound Raft message is released through the host's delivery interface only after the persistence prerequisites are met.

## Planned behavior

The segmented Raft log is authoritative. Raft entry types, terms, indexes and protobuf payloads survive restart. Failed storage operations stop the affected node. A successful append follows quorum durability, commit and ordered application. User event offsets start at one and are independent of Raft entry indexes. Linearizable reads require ReadIndex and application through the resulting barrier.

The later public API includes producer deduplication with documented limits and replicated consumer checkpoints. Peer transport will use gRPC with mutual TLS. Prometheus metrics and a Docker Compose demonstration will accompany release verification. Snapshots, compaction, retention, dynamic membership, multiple partitions, Kafka compatibility, exactly-once claims, distributed transactions, automatic corruption repair, Kubernetes, hosted infrastructure and dashboards are outside v0.1.0 scope.

## Storage format policy

Version 1 uses explicit magic, byte ordering, checked length and CRC32C framing. Readers MUST reject unsupported versions, malformed complete records and inconsistent durable metadata. Format changes that alter interpretation require a new version and an explicit migration or rejection policy. A derived index MUST be reconstructible from the authoritative records.

## Platforms and limits

Development verification targets the installed Go 1.27.4 toolchain on Darwin arm64. GitHub Actions targets Linux amd64 and must pass before Linux support is claimed. Other OS and architecture combinations are unverified.

| Ceiling | Value | Rationale |
| --- | --- | --- |
| Configuration | 16 KiB | Accommodates a static node identity while bounding decoder input |
| Entry payload | 64 KiB | Bounds per-record and proposal memory |
| Segment | 1 MiB | Limits rewrite and scan work at segment boundaries |
| Live storage | 32 MiB, 512 segments, 32,768 entries | Bounds replay, disk consumption and in-memory indexing in the absence of compaction |
| Outstanding client operations per node | 128 | Bounds queued proposals and read contexts |
| Encoded peer message | 256 KiB | Allows bounded batching with room for framing |
| Simulator messages in flight | 1,024 | Bounds modeled duplication and delay |
| Simulator transitions per run | 20,000 | Bounds verification work |

The M0 parser enforces the configuration limit. Remaining limits apply when the corresponding owner becomes executable.
