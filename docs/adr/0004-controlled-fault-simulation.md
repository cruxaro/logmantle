# ADR 0004. Controlled Raft elections and durable observation

Status: accepted for M3

Use a logical event calendar ordered by timestamp and insertion sequence. Seed packet delays and client scheduling with PCG. Explicitly schedule campaigns and advance follower lease clocks through TickQuiesced in the pinned library. Automatic randomized follower elections are outside this deterministic coverage. Real leader ticks, votes, replication, Ready processing and application still run.

Run the storage implementation against a filesystem that models visible and durable file and directory state independently. Inspect durable copies at simulation transitions and at the release boundary for granted votes and replication acknowledgements. This avoids relying on RawNode indexes as evidence of disk durability.

Use a nondeterministic Porcupine specification for ambiguous appends. An admitted append can remain absent or take effect after the caller observes a timeout. Bound the history size and ambiguity before running the checker. A checker timeout is inconclusive.
