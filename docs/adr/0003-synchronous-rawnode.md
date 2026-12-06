# ADR 0003. Synchronous RawNode and static restart

Status: accepted for M2

Use etcd Raft v3.6.0 asynchronous storage writes disabled. RawNode emits outbound replication and voting messages with persistence prerequisites. The Ready owner always saves entries and HardState before releasing any message, including in batches where the library could permit a weaker ordering. RawNode advances only after application and result resolution.

Validate the term-one fixed bootstrap prefix on each restart and reconstruct its voter configuration as InitialState. Use MemoryStorage as a derived view to keep disk failures at the Ready boundary. A failed write leaves RawNode unadvanced and requires a new instance over recovered storage. Reject snapshots and later configuration changes.

ReadOnlySafe provides the quorum barrier. Admit reads only after a durable current-term commit because the pinned implementation retains early ReadIndex requests waiting for a current-term commit. Cancelled requests continue to consume bounded tracking slots until their Raft work resolves or its term ends.
