# ADR 0007. Operator endpoints and finite shutdown

Status: accepted for M6

Expose node status and Prometheus metrics through a separate loopback-only HTTP listener. The status snapshot is published atomically by the owner. HTTP handlers and metrics collectors never touch RawNode. Health reports whether the owner is live. Readiness requires leadership, stream service and mutation space, then performs a bounded ReadIndex probe. Its result describes readiness at the probe and cannot authorize a future operation.

Observe storage synchronization duration around actual file and directory Sync calls. Collect queue depth through bounded channels and delivery counters through atomics. Metric labels enumerate operation and outcome constants. Logs include voter ID, term, role and bounded classifications and never include event contents, producer identities or TLS secrets.

The executable stops admission when the owner concludes, resolves pending operations with unknown outcomes, and closes listeners and workers before releasing the directory lock. Stream RPCs and HTTP get finite shutdown windows. If operating system I/O prevents orderly shutdown, the executable exits nonzero at the outer deadline. The durable storage protocol still governs restart.
