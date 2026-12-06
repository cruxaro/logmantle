# ADR 0005. Authenticated peer host and process ownership

Status: accepted for M4

Each configured peer uses a single gRPC channel and one bounded outbound worker. A timed-out request, connection failure or saturation can drop a packet. The owner reports that peer unreachable to RawNode on a tick. In Raft v3.6.0 this resets replicate-mode progress to probing. Heartbeats and progress responses allow replication to resume. A packet admitted by gRPC only reached the receiver queue. Ready processing still publishes entries and HardState before releasing peer messages.

TLS 1.3 authenticates both ends using the configured peer CA. Each leaf has a single DNS SAN derived from the cluster identifier and voter ID. The TLS client verifies its intended voter. The listener verifies a member of the static voter set and the handler binds the frame sender to that authenticated voter. gRPC decoders and the Raft frame preflight have distinct size bounds.

The executable locks the data directory inode with nonblocking flock. It holds the file descriptor through recovery, serving and worker shutdown. No lock file participates in storage recovery. Explicit initialization requires an empty directory. Normal startup requires a published nonempty log and validates the original cluster and voter identity before accepting traffic. A lost data directory never becomes a replacement voter automatically.

Mutation admission leaves a reserve of 128 entries, 16 segments and 64 KiB below the respective hard bounds. Queued local proposals are counted before Ready publishes them. An unlimited series of elections can consume any finite reserve. At the hard limit storage rejects the write and the affected node stops before any dependent acknowledgement.
