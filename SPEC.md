# Logmantle v0.1.0 specification

Logmantle targets a static three-node Raft group for one event partition. The v0.1.0 source, archive and image builds report v0.1.0 at the release revision. Cluster identifiers contain 1 to 64 lowercase ASCII letters, digits or hyphens. Each node has a stable ID in the set {1, 2, 3}. A storage directory belongs to exactly one node and cluster.

M0 provides the Cobra CLI, strict TOML validation, platform and resource baselines, and package ownership. The storage package owns durability, the consensus package owns RawNode and application state, and the simulator owns node scheduling and deterministic faults. The host drives time with discrete ticks. An outbound Raft message is released through the host's delivery interface only after the persistence prerequisites are met.

## Planned behavior

The segmented Raft log is authoritative. Raft entry types, terms, indexes and protobuf payloads survive restart. Failed storage operations stop the affected node. A successful append follows quorum durability, commit and ordered application. User event offsets start at one and are independent of Raft entry indexes. Linearizable reads require ReadIndex and application through the resulting barrier.

The public API includes bounded producer deduplication and replicated consumer checkpoints. Peer transport uses gRPC with mutual TLS. The executable exposes Prometheus metrics. The Docker Compose demonstration exercises the existing runtime on one machine. Snapshots, compaction, retention, dynamic membership, multiple partitions, Kafka compatibility, exactly-once claims, distributed transactions, automatic corruption repair, Kubernetes, hosted infrastructure and dashboards are outside v0.1.0 scope.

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

These bounds apply at the configuration, storage, consensus, transport and simulation boundaries.

## Segmented log version 1

Record integers are unsigned big endian. The 32-byte header contains four-byte magic LMR1, a 16-bit version, 16-bit Raft entry type, 32-bit payload length, 32-bit CRC32C, 64-bit Raft index and 64-bit Raft term. Payload bytes follow the header and preserve the Raft entry data exactly. CRC32C covers every header byte except the checksum field, followed by the payload. Empty payloads are valid. Terms and indexes are nonzero, indexes are consecutive and terms are nondecreasing.

The CRC32C-framed LMM1 manifest records node and cluster identity, generation, segment limit, HardState, and ordered segment references. Each reference identifies the first and last index, file generation and published bytes. Files use their generation and first index as their unique name. The in-memory index is rebuilt from checked records. It tracks record size, position and term per Raft index.

A transaction reuses untouched segments and copies the affected prefix into new-generation files. Each new file is synchronized and their directory entries are synchronized before the node writes and synchronizes a replacement manifest. Atomic rename and directory synchronization publish the new state. Obsolete files may be removed only after publication is durable. A process reopening an interrupted publication synchronizes the recovered namespace before removing obsolete files. A full suffix replacement can temporarily use up to another 32 MiB of segment space. Normal appends may rewrite up to one segment. These costs bound implementation complexity until a later format revision.

The manifest extent is authoritative. Reopen MUST fail for missing or short referenced files, out-of-order entries, corrupt complete records, invalid metadata and an unrecoverable commit boundary. Reopen may trim bytes after the published active extent only when they form an incomplete prefix of the immediately following record. Sealed segments cannot have trailing bytes. The inspect command checks a stopped node read-only and reports any eligible incomplete tail. Storage initialization requires an existing parent directory and exclusive process ownership. Synchronization uses the operating system file and directory Sync primitives. Hardware persistence beyond the OS contract remains outside verification.

## RawNode and internal operations

Each node bootstraps exactly three voters using term-one configuration entries at indexes 1 through 3. The bootstrap entries include the cluster identity. Reopen validates all entries, requires a complete committed bootstrap prefix and reconstructs the fixed voter set and the applied state. Uncommitted entries remain available for Raft reconciliation. They do not participate in replay of application state. The bounded in-memory Raft storage view derives from the authoritative disk log.

The owning host serializes inputs, timer ticks and Ready handling. Each batch persists entries and HardState synchronously, publishes the memory view, queues peer messages, applies the committed prefix, resolves eligible operations and advances RawNode. An I/O failure or unexpected snapshot stops the node before further Ready processing. A host sending packets MUST preserve cluster identity and MUST NOT reenter a node during message release.

An append adds one event after its protobuf command is committed and applied. Its receipt includes its one-based event offset and Raft index. Raft configuration entries and empty normal entries do not consume offsets. Event payloads are bounded at 64 KiB minus 24 bytes of framing allowance. An internal read takes an event offset and returns its value or absence. The node admits reads on the leader after a durable commit in its current term, requests quorum-confirmed ReadIndex with a term and sequence context, then waits for local application through that index. No time lease authorizes a read. Each Raft inbox packet is bounded at 256 KiB and generated appends target 128 KiB per packet.

Admission failure yields a definite rejection. Cancellation, logical deadline expiration, leadership loss and node stop after admission can leave an unknown outcome. A cancellation or deadline does not retract a proposal or a read barrier. A cancelled operation occupies a slot until its Raft work resolves or the leader term ends. The 128-slot bound covers both application tracking and outstanding reads inside RawNode. Proposals are correlated within a leadership term only. Repeated legacy requests may append additional events. Public producer appends use the deduplication contract below.

## Deterministic simulator

The simulator hosts the actual storage and consensus packages. Each node has its own modeled filesystem. Process crash preserves visible effects and discards node state. Power loss reopens only synchronized file data and namespace mappings. The controlled scheduler orders actions by logical timestamp and insertion sequence. A PCG stream seeded by the CLI controls packet delay and concurrent client timing. Scenarios explicitly schedule drops, duplicates, partitions, campaigns, shutdowns, restarts and filesystem faults.

The simulator drives leader ticks normally and advances follower and candidate lease clocks without automatic elections using RawNode.TickQuiesced. It triggers real elections via RawNode.Campaign. This keeps randomized election timeouts in etcd Raft v3.6.0 from influencing the schedule. Automatic election timing is outside deterministic replay coverage. Vote and message handling, synchronous persistence and application still run through the pinned library and the normal consensus code.

The simulator checks durable prefix agreement, ordered application, replica evidence, read barrier correlation and queue bounds after each scheduled transition. Granted votes and replication acknowledgements are checked at outbound release. Normalized JSON includes the seed, transition limit, event trace, operations and final node state. Counterexamples include the invariant, logical time and reproduction command. Execution allows at most 20,000 transitions, 1,024 queued packets and eight trace records per allowed transition.

The Porcupine model is an ordered event sequence. A successful append extends it and returns the next offset. A successful read returns the value or absence at its requested offset. Rejected operations have no effect. Pending or ambiguous appends can take effect after the caller stops waiting or have no effect. Their verification intervals remain open through the history horizon. Incomplete or ambiguous reads have no side effects and contribute no observed result. Histories are limited to 24 operations and eight ambiguous appends. The checker has a one-second timeout. A bound or timeout yields an inconclusive result and a nonzero CLI status. Successful bounded checks do not establish correctness for arbitrary executions.

## Authenticated peer runtime

The executable accepts exactly three stable voter IDs with distinct numeric IP endpoints. The TOML runtime section carries endpoints, timing, queue and connection limits, data directory and TLS paths. The version 1 manifest continues to persist cluster ID and voter ID. Operational configuration may change between starts. The executable takes an advisory exclusive flock on the directory inode. Normal startup requires nonempty published storage. Explicit initialization creates the three bootstrap entries in an empty directory. A replaced or lost voter directory requires intervention outside the supported model.

Peer frames use protobuf and bounded unary gRPC over TLS 1.3. The cluster namespace is the lowercase hexadecimal SHA-256 of the cluster identifier split into two 32-character DNS labels. Voter N has the sole DNS SAN `node-N.peer.<first32>.<last32>.logmantle.invalid` and explicit client and server TLS usages. Use a dedicated peer CA. TLS verification requires a valid chain and both handlers and outbound connections bind identities to the expected voter. The envelope carries cluster, sender, destination and the pinned canonical Raft protobuf message. The peer service rejects invalid identities, frames, terms, commands and snapshot messages before RawNode.

Each destination has one serial outbound worker and a reused gRPC connection. A receiver acknowledges queue admission only. Nonblocking submission, at most 64 packets per queue, a timed unary call, bounded backoff, connection limits and gRPC stream limits bound delivery work. A dropped packet marks the peer unreachable. Raft repairs replication using its normal progress and heartbeat machinery. Internal protocol or persistence failures stop the owner. Node operations, network input and ticks share one owner goroutine. Real timers are monotonic with one pending tick from the standard ticker.

Mutation admission reserves 128 entry indexes, 16 segments and 64 KiB below the hard limits and accounts for outstanding proposals awaiting persistence. The reserve covers bounded bookkeeping. Repeated elections can consume it. If an internal entry reaches a hard limit, the node stops before releasing persistence-dependent messages. Existing storage and offset guarantees continue to apply.

## Public stream API

The optional client listener serves Append, Fetch, CommitCheckpoint and ReadCheckpoint over TLS 1.3. Its CA keys must be distinct from the peer CA keys. Stream servers use sole DNS SAN `node-N.stream.<cluster namespace>`, with explicit server TLS usage. Stream client certificates use sole DNS SAN `client-PRINCIPAL.stream.<cluster namespace>`, with explicit client TLS usage. The 1 to 48 character principal uses lowercase ASCII letters, digits or hyphens and cannot end in a hyphen. The client verifies the intended voter. Service registration and CA trust boundaries prevent ordinary client credentials from submitting Raft packets. All authenticated clients can append to and read the whole stream. Producer IDs and consumer groups are scoped by principal.

New commands use the bytes 00 01 followed by a canonical MutationV1 protobuf. Legacy canonical append entries remain readable under their original encoding and retain offsets. A new event requires a producer sequence of one on first use and the prior sequence plus one thereafter. An exact latest retry returns the original offset. A mismatched payload, older sequence or gap is rejected during committed application. Producers and groups each support at most 1,024 retained identities. IDs contain 1 to 64 lowercase ASCII letters, digits or hyphens. Neither table silently evicts state. Event payloads may be binary and are bounded at 65,280 bytes. Rejected, duplicate and checkpoint commands still consume Raft entries and storage until the log reaches its admission ceiling.

Fetch uses the same quorum barrier and one owner-applied view. Offset one starts the stream. The reply contains the applied high-water mark and next offset. At high-water plus one the page is empty. Larger offsets produce an out-of-range error. Pages allow up to 128 records and 256 KiB of encoded protobuf. A byte limit too small for the first record is an explicit resource exhaustion result. CommitCheckpoint stores the last successfully processed event offset. Absent checkpoints read as zero. Updates are monotonic, cannot exceed the applied event boundary and can be repeated at the same offset. Checkpoints do not imply exactly-once external effects.

The gRPC detail classification carries not_leader with the last known voter ID when available, invalid_request, resource_exhausted, quorum_unavailable, unknown_mutation and deterministic semantic rejection classifications. Client-side timeouts or response loss after possible admission are ambiguous. Retry the same producer identity, sequence and payload to use the one-entry deduplication window. The CLI makes a single bounded call to the specified voter and reports hints for operator-directed retries.

## Operator runtime

The operator listener accepts only an explicit loopback IP address. Its default is 127.0.0.1 on port 7900 plus the voter ID. It serves GET /status, /healthz, /readyz and /metrics. Health reports owner liveness. Readiness requires an enabled stream listener, local leadership, capacity for a maximum-size mutation and a fresh ReadIndex probe within 300 ms. Readiness is advisory and every stream operation still performs its own admission and consistency checks.

Operator connections are limited to eight, concurrent readiness probes to two and Prometheus scrapes to two. The HTTP server specifies header size, header read, full read, write and idle limits. Status and metrics read atomic owner snapshots and bounded transport counters. The metrics registry has fixed operation and outcome labels. It reports Raft term, leader, commit and application, high-water mark, pending operations, mutation admission, RPC latency and outcomes, delivery failures and queue depth, actual file and directory sync latency, storage utilization and fatal failures.

SIGINT and SIGTERM stop the owner. Admission closes, outstanding operations receive unknown outcomes where applicable, and the host stops peer workers and releases the data-directory lock after cleanup. Client RPCs and operator HTTP have one-second shutdown windows. The executable has a four-second outer shutdown deadline. A blocked kernel operation may force process exit and leave an ambiguous mutation outcome. Startup and fatal failures produce nonzero status. Logs report stable lifecycle and leadership events with bounded fields and rate-limited delivery state changes.

## Compose demonstration

The Compose project uses three static-IP voters on a dedicated bridge, with one independent data volume and one read-only runtime credential volume per voter. Applications use the published loopback stream ports. Operator listeners remain inside the container loopback boundary. Runtime containers run as UID and GID 10001 with capabilities dropped. The one-off volume provisioning step is separate from Logmantle initialization and normal startup. See docs/COMPOSE.md for commands and certificate lifetime.

## Offline migration and public client

An offline migration MUST obtain ownership of all three voter directories simultaneously. It MUST require distinct fixed voter IDs, the same source cluster, no incomplete or uncommitted tail, and identical committed entries. An LMS1 image stores the canonical committed prefix including configuration, term, index and original command bytes. Verify MUST check the envelope, count, record framing, checksum, contiguous indexes, term ordering and supported command schema before reporting event high-water. A valid backup is a point in time. Events accepted after backup are outside that point.

Restore MUST require a separately trusted digest, a different valid cluster ID and an absent destination under a trusted parent. Regenerate the three bootstrap contexts, retain subsequent commands, reset the vote, reconstruct and read back all three durable voter stores, then sync and exclusively publish the complete group. Installation is offline only. Fresh credentials and routing isolation are operator responsibilities.

The public Go client connects to one named voter, verifies stream TLS identity and requires deadlines. It MUST distinguish ambiguous mutations from known rejections. A leader hint can be stale. No client method advances a producer sequence or retries an ambiguous mutation on behalf of the caller. See docs/GO-CLIENT.md.
