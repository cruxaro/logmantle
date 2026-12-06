# Changelog

## v0.1.0

Initial experimental engineering release.

- Static three-voter Raft replication with synchronous segmented log publication and recovery.
- Authenticated peer and stream gRPC services, ordered append and fetch, producer retries and consumer checkpoints.
- Explicit initialization, directory locking, storage inspection and bounded shutdown.
- Loopback operator endpoints and Prometheus metrics.
- Deterministic fault simulation, bounded linearizability checking and a Docker Compose demonstration.
