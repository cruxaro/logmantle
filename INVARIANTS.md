# Correctness invariants

| ID | Requirement | Status and evidence |
| --- | --- | --- |
| INV-01 | Append success implies quorum durability, commitment and application. | Verified by TestBootstrapElectionReplicationAndRead, TestFollowerSyncFailureDoesNotReleaseReplicationAck and TestCommittedCrashBoundaries. |
| INV-02 | Committed entries cannot be overwritten. | Storage verified by TestStoreSuffixReplacement and TestCrashPublication. Raft verified by TestQuorumLossAndConflictingSuffix. |
| INV-03 | Only committed events may be returned. | Verified by TestQuorumLossAndConflictingSuffix and TestCommittedCrashBoundaries. |
| INV-04 | Logical offsets are monotonic and identify a single committed event. | Verified by TestBootstrapElectionReplicationAndRead and TestQuorumLossAndConflictingSuffix. |
| INV-05 | Recovery preserves acknowledged events within the documented failure model. | Storage verified by TestCrashPublication, TestProcessCrashAfterManifestRename and TestTailTruncationFailure. Raft verified by TestBootstrapElectionReplicationAndRead and TestCommittedCrashBoundaries. |
| INV-06 | Detected corruption cannot be accepted as committed data. | Storage verified by TestRecoveryRejectsCorruption and FuzzDecodeRecord. |
| INV-07 | A node without quorum cannot acknowledge a new write. | Verified by TestQuorumLossAndConflictingSuffix and TestFollowerSyncFailureDoesNotReleaseReplicationAck. |
| INV-08 | A linearizable read requires the quorum-confirmed read barrier and sufficient application. | Verified by TestReadBarrierCorrelationAndApplication, TestBootstrapElectionReplicationAndRead and TestQuorumLossAndConflictingSuffix. |
| INV-09 | Reject oversized inputs before unbounded allocation or queue growth. | Config covered by TestDecode/max_bytes and TestDecode/oversized. Storage covered by TestStoreBounds and TestRecoveryRejectsCorruption. Client bounds covered by TestOperationBoundsAndCancellation and TestAppendCommandBoundary. |
| INV-10 | Equivalent simulator inputs yield equivalent normalized results. | Verified by TestNormalizedReplay and TestBoundedFailureReport. |
| INV-11 | Observed operation histories admit a legal sequential ordering, with optional effects for ambiguous appends. | Verified by TestHistoryModel, TestHistoryBoundsAreInconclusive, TestRegressionScenarios and TestGeneratedSeeds. |
| INV-12 | Only the authenticated voter for the configured cluster can submit peer frames with that voter ID. | TestAuthenticatedPeerFramingAndBackpressure. |
| INV-13 | The executable acquires exclusive directory ownership and normal startup never bootstraps missing or empty storage. | TestMissingStorageAndDirectoryOwnership and TestProcessElectionAndLockRecovery. |
| INV-14 | Recoverable peer delivery failures cannot stop healthy consensus owners. | TestOutboundBackpressureIsRecoverable, TestNetworkReplicationLossAndRestoration and TestNetworkPartitions. |

The fault model excludes Byzantine consensus, malicious disk edits with recomputed checksums and undetected hardware failures. See THREAT_MODEL.md.

## Transition evidence

| IDs | Simulator check | Representative scenarios |
| --- | --- | --- |
| INV-01, INV-07 | Granted vote durability, append release ordering and a quorum of identical durable records at successful completion. | leader-before-quorum, leader-after-quorum, leader-before-response, majority-partition, follower-sync-failure, leader-sync-failure, quorum-restoration |
| INV-02, INV-05 | Previously observed durable commits cannot regress. Every newly observed committed prefix agrees with prior prefixes. | conflicting-suffix, partition-healing, repeated-crashes, torn-tail |
| INV-03, INV-04 | Applied events exactly match normal entries in the durable committed prefix and their one-based logical offsets. | healthy, minority-partition, reordered-messages, duplicate-messages, concurrent-history |
| INV-06 | Inspect fails with a corruption diagnostic and the corrupted node cannot reopen. | committed-corruption |
| INV-08 | Read receipts match a delivered heartbeat response for the request term and a sufficient applied index. | read-leadership-transition, concurrent-history |
| INV-09 | Scheduler transitions, queued packets, client slots and history limits are enforced. | TestBoundedFailureReport, TestHistoryBoundsAreInconclusive, TestOperationBoundsAndCancellation |

| Additional invariant | Verification |
| --- | --- |
| INV-15. Duplicate and rejected mutations and checkpoints do not allocate event offsets. Producer receipts and monotone checkpoints survive replay. | TestBaselineFixtureRecoveryAndCompatibleExtension, TestStreamCapacityAndPagination, TestNetworkStreamOperations and stream-mutations. |
| INV-16. Client principals are scoped by their authenticated certificate. Client credentials cannot submit peer frames. | TestNetworkClientTrustIsolation and TestNetworkStreamOperations. |
| INV-17. Mutations reserve bounded storage for Raft bookkeeping and fail explicitly before exceeding the admission ceiling. | TestLogCapacityPreservesBookkeeping and TestStoreBounds. |

The expanded Porcupine model covers producer retries, checkpoint transitions, bounded fetches and optional effects of ambiguous mutations. TestStreamHistoryRejectsImpossibleResults checks counterexamples for the added state transitions.

| Operator invariant | Verification |
| --- | --- |
| INV-18. Health, readiness and metrics use owner-safe observations. Readiness probes require a new quorum barrier. | TestProcessStreamLifecycleAndMetrics and the race suite. |
| INV-19. Process shutdown releases directory ownership and ends pending work without requiring network progress. | TestProcessStreamLifecycleAndMetrics, TestProcessElectionAndLockRecovery and TestNetworkShutdownWithSaturatedAdmission. |

The Compose acceptance command `make demo-verify` exercises INV-01 through INV-08 and INV-12 through INV-19 across authenticated inter-container replication, certificate rejection, process termination, original-volume recovery and quorum restoration. `TestProvisionedIdentitiesAndPermissions` verifies the generated voter configuration, certificate identities, usages, distinct authorities and key permissions.

## Candidate code review

| Invariants | Candidate review and evidence |
| --- | --- |
| INV-01, INV-02, INV-03, INV-04, INV-05, INV-06 | Store.Save rejects conflicting committed bytes and publishes the manifest before the Ready batch releases messages. Applied events originate from ordered durable committed entries. Storage crash, checksum, replacement and legacy recovery tests cover these transitions. |
| INV-07, INV-08, INV-11 | Append completion follows apply. ReadIndex uses term and sequence correlation and resolves only once the applied index reaches the recorded barrier. Quorum-loss process and Compose tests and Porcupine histories exercise these outcomes. |
| INV-09, INV-12, INV-14, INV-16, INV-17 | Message framing is size-bounded before decoding. Canonical frames and peer identity must pass before RawNode. Stream credentials use a separate authority. Mutation admission reserves storage and transport pressure cannot stop the owner. Peer fuzzing, credential rejection, capacity and queue tests cover these paths. |
| INV-10, INV-15 | Deterministic campaigns, replay inputs and bounded histories remain reproducible. Replicated producer retries and checkpoints are covered by stream-mutations, legacy recovery and Compose failover verification. |
| INV-13, INV-18, INV-19 | Startup locks the original directory and requires existing published state. Readiness checks quorum, while operator status uses the atomic owner snapshot. Shutdown bounds client and peer cleanup. Independent process tests cover shutdown with outstanding work and missing or duplicate ownership. |

A timeout after possible mutation admission leaves an ambiguous result. Deterministic campaigns and modeled power loss exercise the listed invariants within the declared failure model.

| Additional invariant | Boundary and executable evidence |
| --- | --- |
| A healthy node can apply a committed suffix larger than 128 batches without losing its original order. | TestElectionCommitsLongUnappliedSuffix restores 130 large prior-term entries, elects and checks all voters. TestLeaderRejectsImpossibleSuccessfulAppendResponse rejects a peer claiming an index beyond the leader log. |
| Backup cannot silently choose a lagging voter or erase unresolved entries. | TestMigrateAndElect and TestRejectUnresolvedOrDivergentVoter require simultaneous ownership, a common committed prefix, three distinct IDs and intact tails. |
| Restore exposes only a complete group and preserves receipt, checkpoint and event semantics across identities. | TestInterruptedInstall fails the second voter in the production restore path. TestConcurrentRestorePublishesOnce races two complete installations. TestMigrateAndElect elects, reads, retries and appends using the restored group. |
| Integrity and semantic validity are separate checks. | TestImageRejectMalformedFrames, FuzzDecodeImage and TestRejectInvalidCommittedCommandWithValidChecksums exercise structural damage, wrong lengths and correctly checksummed invalid commands. |
| No application-level resend follows a lost acknowledgement. | TestThreeVoterClientRecovery drops a committed response, exercises failover, and checks the original offset after an explicit identical retry. |
