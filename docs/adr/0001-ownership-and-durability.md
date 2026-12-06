# ADR 0001. Storage and consensus ownership

Status: accepted for M0

Use a single authoritative segmented Raft log. An independent event WAL would require consistency between two independently durable streams. Reconstruct application state from the committed prefix. Keep deterministic scheduling and transport delivery outside RawNode ownership, so the simulator and future node host use the same consensus steps.

Use synchronous Ready handling. A follower's vote and replication responses depend on its durable view. Plan to use file synchronization before directory synchronization for new names, then publish metadata only after referenced entries are durable. If an I/O failure interrupts that sequence, stop the node and validate the durable view on reopen.
