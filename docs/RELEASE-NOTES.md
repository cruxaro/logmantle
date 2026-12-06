# Draft release notes for v0.1.0

The v0.1.0-rc.1 candidate supports one replicated event partition on a static three-voter Raft group. Peer and client gRPC listeners use separate mutual TLS trust roots. The stream provides quorum-backed append receipts, bounded linearizable fetch, latest-sequence producer retry handling and replicated consumer checkpoints. The executable provides explicit voter initialization, storage inspection, loopback status and Prometheus metrics, deterministic simulation and a verified Compose demonstration.

The persistent format retains the original canonical append records and the versioned stream mutations. Existing voters restart with their original directories and identities. The supported storage is finite. Producers and checkpoints retain bounded state without eviction. See the [scope and limits](../README.md) before selecting a workload.

The private verification workflow builds and verifies the Linux amd64 candidate. The native Darwin arm64 archive is built and verified with the same pinned Go toolchain and normalized archive format. Verification checks SHA-256, archive members, extracted executable version, configuration validation and a smoke simulation. See [progress](../PROGRESS.md) for exact checksums and CI evidence. Source builds continue to report v0.1.0-dev. Publication requires separate owner authorization.
