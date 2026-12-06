# Milestone roadmap

| Milestone | Dependencies | Deliverable and acceptance gate |
| --- | --- | --- |
| M0 Foundation | Toolchain and writable Git metadata | Build and execute the CLI. Validate valid TOML and reject invalid, unknown and oversized input. Check pinned dependencies, engineering documents, clean diff and full local verification. |
| M1 Segmented storage | M0 | Persist entries, identity and HardState. Inspect and recover the log under the documented crash model. Exercise fault paths, corruption, suffix replacement, indexing, limits, fuzzing and races. |
| M2 RawNode integration | M1 | Bootstrap and restart three stable voters. Test elections, quorum durability, replacement, ordered application, failure boundaries and ReadIndex with application barriers. Run storage and race regressions. |
| M3 Fault simulation | M2 | Execute all required scenarios, deterministic replay, fixed and generated seeds and transition checks. Verify Porcupine rejects illegal histories. Record coverage, fuzzing, races and counterexamples. |
| M4 Authenticated peer transport | M2, M3 | Add bounded gRPC messaging with mutual TLS and stable peer identity. Verify peer authentication, limits, reconnects and three-node failover. |
| M5 Public stream operations | M4 | Add append, fetch, producer deduplication and replicated consumer checkpoints. Verify ordering, failover, bounded deduplication and checkpoint recovery. |
| M6 Node operations and metrics | M5 | Add node lifecycle controls and Prometheus metrics. Verify startup, shutdown, failure reporting and documented operator workflows. |
| M7 Deployment demonstration | M6 | Provide a reproducible three-node Docker Compose demonstration. Verify restart, failure and quorum restoration with authenticated peers. |
| M8 Release verification | M7 | Repeat the complete acceptance suite, document support and limitations, and prepare v0.1.0 for independent release review. |

M0 through M3 are verified at the Batch 2 baseline. Batch 2 authorizes M4 through M6. The independent review authorizes M7 and M8 for the final engineering batch.
