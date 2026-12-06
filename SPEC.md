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

## Segmented log version 1

Record integers are unsigned big endian. The 32-byte header contains four-byte magic LMR1, a 16-bit version, 16-bit Raft entry type, 32-bit payload length, 32-bit CRC32C, 64-bit Raft index and 64-bit Raft term. Payload bytes follow the header and preserve the Raft entry data exactly. CRC32C covers every header byte except the checksum field, followed by the payload. Empty payloads are valid. Terms and indexes are nonzero, indexes are consecutive and terms are nondecreasing.

The CRC32C-framed LMM1 manifest records node and cluster identity, generation, segment limit, HardState, and ordered segment references. Each reference identifies the first and last index, file generation and published bytes. Files use their generation and first index as their unique name. The in-memory index is rebuilt from checked records. It tracks record size, position and term per Raft index.

A transaction reuses untouched segments and copies the affected prefix into new-generation files. Each new file is synchronized and their directory entries are synchronized before the node writes and synchronizes a replacement manifest. Atomic rename and directory synchronization publish the new state. Obsolete files may be removed only after publication is durable. A process reopening an interrupted publication synchronizes the recovered namespace before removing obsolete files. A full suffix replacement can temporarily use up to another 32 MiB of segment space. Normal appends may rewrite up to one segment. These costs bound implementation complexity until a later format revision.

The manifest extent is authoritative. Reopen MUST fail for missing or short referenced files, out-of-order entries, corrupt complete records, invalid metadata and an unrecoverable commit boundary. Reopen may trim bytes after the published active extent only when they form an incomplete prefix of the immediately following record. Sealed segments cannot have trailing bytes. The inspect command checks a stopped node read-only and reports any eligible incomplete tail. Storage initialization requires an existing parent directory and exclusive process ownership. Synchronization uses the operating system file and directory Sync primitives. Hardware persistence beyond the OS contract remains outside verification.
